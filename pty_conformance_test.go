package dreamlake_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dreamlake-ai/dreamlake-go"
)

// The corpus is a byte copy of the one in dreamlake-cli. Do not edit it here.
const ptyCorpusSHA256 = "f87b3c6a660206324f75b63436b0af2f11bde7636b21a6d7bad8837b68537d0c"

type ptyError struct {
	Kind      string `json:"kind"`
	Field     string `json:"field"`
	Status    int    `json:"status"`
	Code      string `json:"code"`
	Retryable *bool  `json:"retryable"` // not exposed by this client
	RequestID string `json:"requestId"` // not exposed by this client
}

type ptyExpect struct {
	Request   json.RawMessage `json:"request"`
	BodyUTF8  *string         `json:"bodyUtf8"`
	SentBytes *struct {
		Hex   string `json:"hex"`
		Count int    `json:"count"`
	} `json:"sentBytes"`
	SameBodyAsCall *int                       `json:"sameBodyAsCall"`
	Returns        string                     `json:"returns"`
	Facts          map[string]json.RawMessage `json:"facts"`
	Absent         []string                   `json:"absent"`
	Decoded        *struct {
		PtyHex string `json:"ptyHex"`
	} `json:"decoded"`
	Error *ptyError `json:"error"`
}

type ptyHTTP struct {
	Status  int             `json:"status"`
	JSON    json.RawMessage `json:"json"`
	Text    *string         `json:"text"`
	Outcome string          `json:"outcome"`
}

type ptyCall struct {
	Operation string          `json:"operation"`
	Namespace string          `json:"namespace"`
	SandboxID string          `json:"sandboxId"`
	ProcessID string          `json:"processId"`
	Input     json.RawMessage `json:"input"`
	Query     json.RawMessage `json:"query"`
	HTTP      *ptyHTTP        `json:"http"`
	Expect    ptyExpect       `json:"expect"`
}

type ptyCase struct {
	Name  string    `json:"name"`
	Note  string    `json:"note"`
	Calls []ptyCall `json:"calls"`
}

type ptyCorpus struct {
	SchemaVersion int             `json:"schemaVersion"`
	Contract      string          `json:"contract"`
	Provenance    json.RawMessage `json:"provenance"`
	Extends       json.RawMessage `json:"extends"`
	Notes         []string        `json:"notes"`
	Client        struct {
		Remote         string `json:"remote"`
		Token          string `json:"token"`
		SecretSentinel string `json:"secretSentinel"`
	} `json:"client"`
	Routes []struct {
		Operation string `json:"operation"`
		Method    string `json:"method"`
		Path      string `json:"path"`
	} `json:"routes"`
	Cases []ptyCase `json:"cases"`
}

// ptyDifference is a case whose last call ends differently in this client than
// in the TypeScript client. Requests are never excused, and the Go outcome is
// asserted, so a change of behavior makes the entry fail.
type ptyDifference struct {
	why    string
	status int    // HTTPError to expect instead, unless 0
	code   string // its code
	// undecodable: JSON returns the reply unchanged, and Decode refuses it.
	undecodable bool
}

const (
	nestedNotRead = "the client reads a code only from a string-valued error, and exposes neither retryable nor requestId"
	strictSuccess = "a 2xx body must be a JSON object; anything else is an error, not a result"
)

var ptyDifferences = map[string]ptyDifference{
	"write-server-retryable-hint-is-not-followed":   {why: nestedNotRead, status: 503, code: "request_failed"},
	"resize-server-retryable-hint-is-not-followed":  {why: nestedNotRead, status: 503, code: "request_failed"},
	"malformed-write-empty-success-returns-nothing": {why: strictSuccess, status: 200, code: "invalid_response"},
	"malformed-write-html-success-returns-text":     {why: strictSuccess, status: 200, code: "invalid_response"},
	"malformed-write-truncated-json-returns-text":   {why: strictSuccess, status: 200, code: "invalid_response"},
	"malformed-write-html-502-has-the-generic-code": {why: "the generic code is named request_failed here", status: 502, code: "request_failed"},
	"malformed-get-terminal-is-returned":            {why: "the typed view refuses a string for a number", undecodable: true},
}

func readPTYCorpus(t *testing.T) ptyCorpus {
	t.Helper()
	data, err := os.ReadFile("testdata/sandbox-pty-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if got := sum(data); got != ptyCorpusSHA256 {
		t.Fatalf("corpus sha256 is %s", got)
	}
	var corpus ptyCorpus
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields() // a new kind of expectation must not pass unnoticed
	if err := decoder.Decode(&corpus); err != nil {
		t.Fatal(err)
	}
	if corpus.SchemaVersion != 1 || corpus.Contract != "sandbox-pty-v1" || len(corpus.Cases) != 111 || len(corpus.Routes) != 2 {
		t.Fatalf("unexpected corpus: version %d, %s, %d cases, %d routes",
			corpus.SchemaVersion, corpus.Contract, len(corpus.Cases), len(corpus.Routes))
	}
	return corpus
}

// expandBase64 replaces each {"$base64":{"hex","count"}}.
func expandBase64(t *testing.T, value any) any {
	t.Helper()
	switch value := value.(type) {
	case []any:
		for i := range value {
			value[i] = expandBase64(t, value[i])
		}
	case map[string]any:
		if recipe, ok := value["$base64"].(map[string]any); ok && len(value) == 1 {
			count, err := strconv.Atoi(string(recipe["count"].(json.Number)))
			if err != nil {
				t.Fatal(err)
			}
			return base64.StdEncoding.EncodeToString(repeatHex(t, recipe["hex"].(string), count))
		}
		for key := range value {
			value[key] = expandBase64(t, value[key])
		}
	}
	return value
}

func repeatHex(t *testing.T, text string, count int) []byte {
	t.Helper()
	data, err := hex.DecodeString(text)
	if err != nil || count < 1 || count > 16_387 {
		t.Fatalf("recipe %q x %d: %v", text, count, err)
	}
	return bytes.Repeat(data, count)
}

func invokePTY(t *testing.T, client *dreamlake.Client, call ptyCall) result {
	t.Helper()
	input := call.Input
	if input != nil {
		input = stringify(t, expandBase64(t, parse(t, input)))
	}
	processes := client.Sandboxes(call.Namespace).Processes(call.SandboxID)
	switch call.Operation {
	case "processes.writeTerminal":
		var in dreamlake.TerminalWriteInput
		if err := json.Unmarshal(input, &in); err != nil {
			return result{err: err, jsonRefuse: true}
		}
		return answered(processes.WriteTerminal(t.Context(), call.ProcessID, in, nil))
	case "processes.resizeTerminal":
		var in dreamlake.TerminalResizeInput
		if err := json.Unmarshal(input, &in); err != nil {
			return result{err: err, jsonRefuse: true}
		}
		return answered(processes.ResizeTerminal(t.Context(), call.ProcessID, in, nil))
	}
	return invoke(t, t.Context(), client, corpusCall{Operation: call.Operation, Namespace: call.Namespace,
		SandboxID: call.SandboxID, ProcessID: call.ProcessID, Input: input, Query: call.Query})
}

// ptyServer answers one request as the armed call says and records them all.
type ptyServer struct {
	*httptest.Server
	mu     sync.Mutex
	answer *ptyHTTP
	seen   []observed
}

func newPTYServer() *ptyServer {
	s := &ptyServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		path, query, _ := strings.Cut(r.RequestURI, "?")
		s.mu.Lock()
		answer := s.answer
		s.answer = nil // a second request gets no proper answer
		s.seen = append(s.seen, observed{r.Method, path, query, r.Header.Clone(), body})
		s.mu.Unlock()
		switch {
		case answer == nil:
			w.WriteHeader(http.StatusTeapot)
		case answer.Outcome != "":
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			if answer.Outcome == "lost_body" {
				io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"process\":")
			}
			conn.Close()
		case answer.Text != nil:
			w.WriteHeader(answer.Status)
			io.WriteString(w, *answer.Text)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(answer.Status)
			w.Write(answer.JSON)
		}
	}))
	return s
}

func (s *ptyServer) arm(answer *ptyHTTP) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answer, s.seen = answer, nil
}

func (s *ptyServer) requests() []observed {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seen)
}

// lookup follows a JSON pointer without escapes.
func lookup(value any, pointer string) (any, bool) {
	for _, key := range strings.Split(pointer, "/")[1:] {
		switch node := value.(type) {
		case map[string]any:
			next, ok := node[key]
			if !ok {
				return nil, false
			}
			value = next
		case []any:
			i, err := strconv.Atoi(key)
			if err != nil || i < 0 || i >= len(node) {
				return nil, false
			}
			value = node[i]
		default:
			return nil, false
		}
	}
	return value, true
}

// replayPTY runs one case and returns the first deviation from the corpus. It
// returns instead of failing so that TestPTYReplayDetectsChanges can check it.
func replayPTY(t *testing.T, corpus ptyCorpus, fixture ptyCase, differ *ptyDifference) (operations []string, _ error) {
	t.Helper()
	server := newPTYServer()
	defer server.Close()
	client, err := dreamlake.NewClient(dreamlake.Options{Origin: server.URL, Token: corpus.Client.Token, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var bodies [][]byte
	for i, call := range fixture.Calls {
		fail := func(format string, args ...any) error {
			return fmt.Errorf("call %d %s: %s", i, call.Operation, fmt.Sprintf(format, args...))
		}
		expect := call.Expect
		if (call.HTTP == nil) != (expect.Request == nil) {
			return nil, fail("malformed expectation")
		}
		if call.HTTP != nil && !slices.Contains([]string{"", "lost", "lost_body"}, call.HTTP.Outcome) {
			return nil, fail("unknown outcome %q", call.HTTP.Outcome)
		}
		server.arm(call.HTTP)
		got := invokePTY(t, client, call)
		time.Sleep(2 * time.Millisecond) // a stray resend or cancel would show here
		requests := server.requests()

		var sent []byte
		if expect.Request == nil {
			if len(requests) != 0 {
				return nil, fail("sent %d requests, want none", len(requests))
			}
		} else {
			if len(requests) != 1 {
				return nil, fail("sent %d requests, want one", len(requests))
			}
			request := requests[0]
			sent = request.body
			if want := expandBase64(t, parse(t, expect.Request)); !reflect.DeepEqual(parse(t, normalize(t, request, expect.Request)), want) {
				return nil, fail("the request differs")
			}
			wantType := ""
			if len(sent) > 0 {
				wantType = "application/json"
			}
			if request.header.Get("Authorization") != "Bearer "+corpus.Client.Token || request.header.Get("Accept") != "application/json" ||
				request.header.Get("Content-Type") != wantType || request.header.Get("Idempotency-Key") != "" {
				return nil, fail("headers")
			}
			operations = append(operations, call.Operation+" "+request.method+" "+request.path)
		}
		bodies = append(bodies, sent)
		if expect.BodyUTF8 != nil && string(sent) != *expect.BodyUTF8 {
			return nil, fail("body text %s", sent)
		}
		if expect.SameBodyAsCall != nil && !bytes.Equal(sent, bodies[*expect.SameBodyAsCall]) {
			return nil, fail("the body differs from call %d", *expect.SameBodyAsCall)
		}
		if expect.SentBytes != nil {
			var body struct{ DataBase64 string }
			if err := json.Unmarshal(sent, &body); err != nil {
				return nil, fail("%v", err)
			}
			data, err := base64.StdEncoding.DecodeString(body.DataBase64)
			if err != nil || !bytes.Equal(data, repeatHex(t, expect.SentBytes.Hex, expect.SentBytes.Count)) {
				return nil, fail("the sent bytes differ")
			}
		}

		// Outcome.
		var d ptyDifference
		if differ != nil && i == len(fixture.Calls)-1 {
			d = *differ
		}
		if d.status != 0 {
			var failed *dreamlake.HTTPError
			if !errors.As(got.err, &failed) || failed.Status != d.status || failed.Code != d.code {
				return nil, fail("got %v, want the listed difference (%d) %s", got.err, d.status, d.code)
			}
			continue
		}
		if expect.Error != nil {
			if got.err == nil {
				return nil, fail("got a result, want %s", expect.Error.Kind)
			}
			kind, status, code := classify(t, got.err)
			if kind != expect.Error.Kind || status != expect.Error.Status || code != expect.Error.Code {
				return nil, fail("got %s %d %s", kind, status, code)
			}
			if kind == "not_sent" && (expect.Error.Field == "" || !strings.Contains(got.err.Error(), expect.Error.Field)) {
				return nil, fail("%q must name %s", got.err, expect.Error.Field)
			}
			if expect.Error.Retryable != nil || expect.Error.RequestID != "" {
				return nil, fail("this client exposes neither retryable nor requestId")
			}
			if strings.Contains(fmt.Sprintf("%v %+v %#v", got.err, got.err, got.err), corpus.Client.SecretSentinel) {
				return nil, fail("the error repeats a secret")
			}
			continue
		}
		if expect.Returns != "" {
			return nil, fail("this client never returns %s", expect.Returns)
		}
		if d.undecodable {
			if !errors.Is(got.err, dreamlake.ErrUnexpectedShape) {
				return nil, fail("got %v, want the listed difference", got.err)
			}
		} else if got.err != nil {
			return nil, fail("%v", got.err)
		}
		if !bytes.Equal(got.raw, call.HTTP.JSON) {
			return nil, fail("the reply was changed")
		}
		value := parse(t, got.raw)
		for pointer, fact := range expect.Facts {
			if found, ok := lookup(value, pointer); !ok || !reflect.DeepEqual(found, parse(t, fact)) {
				return nil, fail("%s is %v", pointer, found)
			}
		}
		for _, pointer := range expect.Absent {
			if _, ok := lookup(value, pointer); ok {
				return nil, fail("%s is present", pointer)
			}
		}
		if !strings.HasPrefix(fixture.Name, "malformed-") {
			// The typed view must not lose or rename a documented field, except
			// that a null terminal and an absent one are both nil.
			view := parse(t, stringify(t, got.typed)).(map[string]any)
			if process := value.(map[string]any)["process"].(map[string]any); process["terminal"] == nil {
				delete(process, "terminal")
			}
			if logs, ok := got.typed.(dreamlake.LogsResult); ok && logs.Output.Status != "available" {
				view["output"] = map[string]any{"status": logs.Output.Status, "reason": logs.Output.Reason}
			} else if ok {
				delete(view["output"].(map[string]any), "reason")
			}
			if !reflect.DeepEqual(view, value) {
				return nil, fail("the typed view differs from the reply")
			}
		}
		if expect.Decoded != nil {
			if streamHex(t, got.typed.(dreamlake.LogsResult).Output, "pty") != expect.Decoded.PtyHex {
				return nil, fail("the pty stream differs")
			}
		}
	}
	return operations, nil
}

func TestPTYConformance(t *testing.T) {
	corpus := readPTYCorpus(t)
	replayed := map[string]bool{}
	answeredRoutes := map[string]bool{}
	for _, fixture := range corpus.Cases {
		if replayed[fixture.Name] || len(fixture.Calls) == 0 {
			t.Fatalf("%s: repeated or empty case", fixture.Name)
		}
		t.Run(fixture.Name, func(t *testing.T) {
			var differ *ptyDifference
			if d, ok := ptyDifferences[fixture.Name]; ok {
				differ = &d
				// A difference must be real: the corpus outcome itself must fail.
				if _, err := replayPTY(t, corpus, fixture, nil); err == nil {
					t.Fatal("this client now does what the corpus says: remove the listed difference")
				}
				t.Logf("differs from the TypeScript client: %s", d.why)
			}
			operations, err := replayPTY(t, corpus, fixture, differ)
			if err != nil {
				t.Fatal(err)
			}
			for _, operation := range operations {
				answeredRoutes[operation] = true
			}
			replayed[fixture.Name] = true
		})
	}
	if t.Failed() {
		return
	}
	if len(replayed) != len(corpus.Cases) {
		t.Fatalf("replayed %d of %d cases; run without a subtest filter", len(replayed), len(corpus.Cases))
	}
	for name := range ptyDifferences {
		if !replayed[name] {
			t.Errorf("the listed difference %s is not a case", name)
		}
	}
	for _, route := range corpus.Routes {
		path := strings.NewReplacer(":namespace", "lab", ":sandboxId", strings.Repeat("5a1c", 16), ":processId", strings.Repeat("b3d4", 16)).Replace(route.Path)
		if !answeredRoutes[route.Operation+" "+route.Method+" "+path] {
			t.Errorf("no case reached %s %s", route.Method, route.Path)
		}
	}
	t.Logf("%d cases replayed, %d with a listed difference in the outcome", len(replayed), len(ptyDifferences))
}

// Each kind of expectation must be able to fail.
func TestPTYReplayDetectsChanges(t *testing.T) {
	raw := func(text string) json.RawMessage { return json.RawMessage(text) }
	for _, test := range []struct {
		name   string
		change func(*ptyCase)
	}{
		{"start-terminal-80x24", func(c *ptyCase) {
			c.Calls[0].Expect.Request = bytes.Replace(c.Calls[0].Expect.Request, raw(`80`), raw(`81`), 1)
		}},
		{"start-terminal-omitted-is-the-legacy-pipe-request", func(c *ptyCase) { c.Calls[0].Expect.BodyUTF8 = new("{}") }},
		{"start-terminal-80x24", func(c *ptyCase) { c.Calls[0].Expect.Absent = []string{"/process/terminal"} }},
		{"write-nul-1-byte", func(c *ptyCase) { c.Calls[0].Expect.SentBytes.Hex = "01" }},
		{"write-nul-1-byte", func(c *ptyCase) { c.Calls[0].Expect.Facts["/operation/status"] = raw(`"done"`) }},
		{"write-nul-1-byte", func(c *ptyCase) { c.Calls[0].HTTP, c.Calls[0].Expect.Request = nil, nil }},
		{"write-explicit-replay-has-an-identical-body", func(c *ptyCase) {
			c.Calls[0].Input = bytes.Replace(c.Calls[0].Input, raw(`bHMK`), raw(`bHMN`), 1)
			c.Calls[0].Expect.Request = bytes.Replace(c.Calls[0].Expect.Request, raw(`bHMK`), raw(`bHMN`), 1)
		}},
		{"refuse-write-zero-bytes", func(c *ptyCase) { c.Calls[0].Expect.Error.Field = "generation" }},
		{"write-lost-reply-is-uncertain-and-sent-once", func(c *ptyCase) { c.Calls[0].Expect.Error.Kind = "not_sent" }},
		{"write-unavailable-is-not-retried", func(c *ptyCase) { c.Calls[0].Expect.Error.Code = "request_failed" }},
		{"logs-pty-bytes-split-across-chunks", func(c *ptyCase) { c.Calls[0].Expect.Decoded.PtyHex = "00" }},
	} {
		corpus := readPTYCorpus(t) // a fresh copy
		i := slices.IndexFunc(corpus.Cases, func(c ptyCase) bool { return c.Name == test.name })
		if i < 0 {
			t.Fatalf("no case %s", test.name)
		}
		before := stringify(t, corpus.Cases[i])
		test.change(&corpus.Cases[i])
		if bytes.Equal(before, stringify(t, corpus.Cases[i])) {
			t.Fatalf("%s: the change did nothing", test.name)
		}
		if _, err := replayPTY(t, corpus, corpus.Cases[i], nil); err == nil {
			t.Errorf("%s: a changed expectation passed", test.name)
		}
	}
}
