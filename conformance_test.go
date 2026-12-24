package dreamlake_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dreamlake-ai/dreamlake-go"
)

// The corpus is a byte copy of the one in dreamlake-cli. Do not edit it here.
const corpusSHA256 = "61ca0ba9b8161c93c8480d2f93c21f87e416cf0da55dd21106accef0af6e53aa"

type corpusCall struct {
	Operation string          `json:"operation"`
	Namespace string          `json:"namespace"`
	SandboxID string          `json:"sandboxId"`
	ProcessID string          `json:"processId"`
	Input     json.RawMessage `json:"input"`
	Query     json.RawMessage `json:"query"`
	Options   json.RawMessage `json:"options"`
	Abort     string          `json:"abort"`
	HTTP      *struct {
		Status  int             `json:"status"`
		JSON    json.RawMessage `json:"json"`
		Outcome string          `json:"outcome"`
	} `json:"http"`
	Expect struct {
		Request json.RawMessage            `json:"request"`
		Facts   map[string]json.RawMessage `json:"facts"`
		Decoded *struct {
			StdoutHex string `json:"stdoutHex"`
			StderrHex string `json:"stderrHex"`
		} `json:"decoded"`
		Error *struct {
			Kind   string `json:"kind"`
			Field  string `json:"field"`
			Status int    `json:"status"`
			Code   string `json:"code"`
		} `json:"error"`
	} `json:"expect"`
}

type corpusCase struct {
	Name  string       `json:"name"`
	Calls []corpusCall `json:"calls"`
}

type corpusFile struct {
	SchemaVersion int             `json:"schemaVersion"`
	Contract      string          `json:"contract"`
	Provenance    json.RawMessage `json:"provenance"`
	Unsupported   json.RawMessage `json:"unsupported"`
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
	Cases []corpusCase `json:"cases"`
}

func readCorpus(t *testing.T) corpusFile {
	t.Helper()
	data, err := os.ReadFile("testdata/sandbox-pipe-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if got := sum(data); got != corpusSHA256 {
		t.Fatalf("corpus sha256 is %s", got)
	}
	var corpus corpusFile
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields() // a misspelled expectation must not pass unnoticed
	if err := decoder.Decode(&corpus); err != nil {
		t.Fatal(err)
	}
	if corpus.SchemaVersion != 1 || corpus.Contract != "sandbox-pipe-v1" || len(corpus.Cases) != 99 || len(corpus.Routes) != 13 {
		t.Fatalf("unexpected corpus: version %d, %s, %d cases, %d routes",
			corpus.SchemaVersion, corpus.Contract, len(corpus.Cases), len(corpus.Routes))
	}
	return corpus
}

func sum(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

// parse keeps numbers as written.
func parse(t *testing.T, data []byte) any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	return value
}

// stringify writes compact JSON without HTML escapes, as JSON.stringify does
// for the strings that occur in the corpus.
func stringify(t *testing.T, value any) json.RawMessage {
	t.Helper()
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		t.Fatal(err)
	}
	return bytes.TrimSpace(out.Bytes())
}

func compact(t *testing.T, data []byte) json.RawMessage {
	t.Helper()
	var out bytes.Buffer
	if err := json.Compact(&out, data); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// expand replaces the $repeat, $items and $entries vectors.
func expand(t *testing.T, value any) any {
	t.Helper()
	switch value := value.(type) {
	case []any:
		out := make([]any, len(value))
		for i, item := range value {
			out[i] = expand(t, item)
		}
		return out
	case map[string]any:
		if len(value) == 1 {
			for key, vector := range value {
				if strings.HasPrefix(key, "$") {
					return expandVector(t, key, vector.(map[string]any))
				}
			}
		}
		out := map[string]any{}
		for key, item := range value {
			out[key] = expand(t, item)
		}
		return out
	}
	return value
}

func expandVector(t *testing.T, kind string, vector map[string]any) any {
	t.Helper()
	count, err := strconv.Atoi(string(vector["count"].(json.Number)))
	if err != nil || count < 0 || count > 8193 {
		t.Fatalf("vector count %v", vector["count"])
	}
	prefix, _ := vector["prefix"].(string)
	switch kind {
	case "$repeat":
		return prefix + strings.Repeat(vector["text"].(string), count)
	case "$items":
		out := make([]any, count)
		for i := range out {
			out[i] = vector["value"]
		}
		return out
	case "$entries":
		out := map[string]any{}
		for i := range count {
			out[prefix+strconv.Itoa(i)] = vector["value"]
		}
		return out
	}
	t.Fatalf("unknown vector %s", kind)
	return nil
}

// result is what one call returned, before it is compared.
type result struct {
	raw        json.RawMessage
	typed      any
	err        error
	jsonRefuse bool // refused while reading the input from JSON, so no method was called
}

func answered[T any](response *dreamlake.Response[T], err error) result {
	if err != nil {
		return result{err: err}
	}
	typed, err := response.Decode()
	return result{raw: response.JSON(), typed: typed, err: err}
}

// invoke is the only way in which corpus data selects an operation.
func invoke(t *testing.T, ctx context.Context, client *dreamlake.Client, call corpusCall) result {
	t.Helper()
	var refused error
	load := func(raw json.RawMessage, into any) {
		if raw == nil || refused != nil {
			return
		}
		refused = json.Unmarshal(stringify(t, expand(t, parse(t, raw))), into)
	}
	var options *dreamlake.RequestOptions
	load(call.Options, &options)
	boxes := client.Sandboxes(call.Namespace)
	processes := boxes.Processes(call.SandboxID)
	run := func(operation func() result) result {
		if refused != nil {
			return result{err: refused, jsonRefuse: true}
		}
		return operation()
	}
	switch call.Operation {
	case "sandboxReference":
		var in dreamlake.SandboxReference
		load(call.Input, &in)
		return run(func() result { return result{raw: stringify(t, in), err: in.Validate()} })
	case "processReference":
		var in dreamlake.ProcessReference
		load(call.Input, &in)
		return run(func() result { return result{raw: stringify(t, in), err: in.Validate()} })
	case "capabilities":
		return run(func() result { return answered(boxes.Capabilities(ctx, options)) })
	case "create":
		var in dreamlake.CreateInput
		load(call.Input, &in)
		return run(func() result { return answered(boxes.Create(ctx, in, options)) })
	case "get":
		return run(func() result { return answered(boxes.Get(ctx, call.SandboxID, options)) })
	case "list":
		var query dreamlake.ListQuery
		load(call.Query, &query)
		return run(func() result { return answered(boxes.List(ctx, query, options)) })
	case "stop":
		return run(func() result { return answered(boxes.Stop(ctx, call.SandboxID, options)) })
	case "delete":
		return run(func() result { return answered(boxes.Delete(ctx, call.SandboxID, options)) })
	case "processes.start":
		var in dreamlake.StartInput
		load(call.Input, &in)
		return run(func() result { return answered(processes.Start(ctx, in, options)) })
	case "processes.get":
		return run(func() result { return answered(processes.Get(ctx, call.ProcessID, options)) })
	case "processes.list":
		return run(func() result { return answered(processes.List(ctx, options)) })
	case "processes.connect":
		return run(func() result { return answered(processes.Connect(ctx, call.ProcessID, options)) })
	case "processes.logs":
		var query dreamlake.LogsQuery
		load(call.Query, &query)
		return run(func() result { return answered(processes.Logs(ctx, call.ProcessID, query, options)) })
	case "processes.wait":
		var query dreamlake.WaitQuery
		load(call.Query, &query)
		return run(func() result { return answered(processes.Wait(ctx, call.ProcessID, query, options)) })
	case "processes.cancel":
		return run(func() result { return answered(processes.Cancel(ctx, call.ProcessID, options)) })
	}
	t.Fatalf("unknown operation %s", call.Operation)
	return result{}
}

type observed struct {
	method, path, rawQuery string
	header                 http.Header
	body                   []byte
}

// fixtureServer answers on localhost as the current corpus call says.
type fixtureServer struct {
	*httptest.Server
	mu      sync.Mutex
	current *corpusCall
	abort   context.CancelFunc
	seen    []observed
}

func newFixtureServer(t *testing.T) *fixtureServer {
	f := &fixtureServer{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		path, query, _ := strings.Cut(r.RequestURI, "?")
		f.mu.Lock()
		call, abort := f.current, f.abort
		f.current = nil // a second dispatch in the same call gets no answer
		f.seen = append(f.seen, observed{r.Method, path, query, r.Header.Clone(), body})
		f.mu.Unlock()
		switch {
		case call == nil || call.HTTP == nil:
			w.WriteHeader(http.StatusTeapot)
		case call.HTTP.Outcome == "lost":
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				conn.Close()
			}
		case call.HTTP.Outcome == "hang":
			if abort != nil {
				abort()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
				t.Error("the request was never ended")
			}
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(call.HTTP.Status)
			w.Write(call.HTTP.JSON)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fixtureServer) arm(call *corpusCall, abort context.CancelFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.current, f.abort, f.seen = call, abort, nil
}

func (f *fixtureServer) requests() []observed {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.current = nil
	return f.seen
}

type member struct {
	key   string
	value json.RawMessage
}

// ordered is an object in a fixed member order, for hashes comparable with
// those of the TypeScript replay.
func ordered(t *testing.T, members ...member) json.RawMessage {
	out := []byte{'{'}
	for i, m := range members {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(append(append(out, stringify(t, m.key)...), ':'), m.value...)
	}
	return append(out, '}')
}

// normalize renders an observed request in wire order. The one exception is an
// env built from an $entries vector: this client sorts env names, so K10 comes
// before K2, and the vector's own order is restored.
func normalize(t *testing.T, got observed, expected json.RawMessage) json.RawMessage {
	t.Helper()
	var query []member
	if got.rawQuery != "" {
		for pair := range strings.SplitSeq(got.rawQuery, "&") {
			key, value, _ := strings.Cut(pair, "=")
			decoded, err := url.QueryUnescape(value)
			if err != nil {
				t.Fatal(err)
			}
			query = append(query, member{key, stringify(t, decoded)})
		}
	}
	body := json.RawMessage("null")
	if len(got.body) > 0 {
		body = got.body
		var want struct {
			Body struct {
				Env struct {
					Entries *struct {
						Prefix string `json:"prefix"`
						Count  int    `json:"count"`
					} `json:"$entries"`
				} `json:"env"`
			} `json:"body"`
		}
		if json.Unmarshal(expected, &want) == nil && want.Body.Env.Entries != nil {
			var sent struct {
				Env json.RawMessage `json:"env"`
			}
			var values map[string]json.RawMessage
			if json.Unmarshal(body, &sent) != nil || json.Unmarshal(sent.Env, &values) != nil {
				t.Fatal("env was not sent as an object")
			}
			var members []member
			for i := range want.Body.Env.Entries.Count {
				key := want.Body.Env.Entries.Prefix + strconv.Itoa(i)
				members = append(members, member{key, values[key]})
			}
			body = bytes.Replace(body, sent.Env, ordered(t, members...), 1)
		}
	}
	return ordered(t, member{"method", stringify(t, got.method)}, member{"path", stringify(t, got.path)},
		member{"query", ordered(t, query...)}, member{"body", body})
}

func classify(t *testing.T, err error) (kind string, status int, code string) {
	t.Helper()
	var refused *dreamlake.NotSentError
	var failed *dreamlake.HTTPError
	var unknown *dreamlake.OutcomeUnknownError
	switch {
	case errors.As(err, &refused):
		return "not_sent", 0, ""
	case errors.As(err, &failed):
		return "http", failed.Status, failed.Code
	case errors.As(err, &unknown) && errors.Is(err, context.Canceled):
		return "aborted", 0, ""
	case errors.As(err, &unknown) && errors.Is(err, context.DeadlineExceeded):
		return "timeout", 0, ""
	case errors.As(err, &unknown):
		return "transport", 0, ""
	}
	t.Fatalf("unclassified error %T", err)
	return "", 0, ""
}

func at(t *testing.T, value any, pointer string) any {
	t.Helper()
	for _, key := range strings.Split(pointer, "/")[1:] {
		found := false
		switch node := value.(type) {
		case map[string]any:
			value, found = node[key]
		case []any:
			if i, err := strconv.Atoi(key); err == nil && i < len(node) {
				value, found = node[i], true
			}
		}
		if !found {
			t.Fatalf("result has no %s", pointer)
		}
	}
	return value
}

func streamHex(t *testing.T, output dreamlake.LogOutput, stream string) string {
	t.Helper()
	var joined []byte
	for _, chunk := range output.Chunks {
		if chunk.Stream == stream {
			data, err := base64.StdEncoding.DecodeString(chunk.Data)
			if err != nil {
				t.Fatal(err)
			}
			joined = append(joined, data...)
		}
	}
	return hex.EncodeToString(joined)
}

type evidence struct {
	Case     string `json:"case"`
	Calls    int    `json:"calls"`
	Requests int    `json:"requests"`
	SHA256   string `json:"sha256"`
}

func replay(t *testing.T, corpus corpusFile, fixture corpusCase) (evidence, bool) {
	server := newFixtureServer(t)
	client, err := dreamlake.NewClient(dreamlake.Options{Origin: server.URL, Token: corpus.Client.Token, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var steps []json.RawMessage
	total, atJSON := 0, false
	for i, call := range fixture.Calls {
		where := fmt.Sprintf("call %d %s", i, call.Operation)
		expect := call.Expect
		if (expect.Facts == nil) == (expect.Error == nil) || (call.HTTP == nil) != (expect.Request == nil) {
			t.Fatalf("%s: malformed expectation", where)
		}
		ctx, cancel := context.WithCancel(t.Context())
		var abort context.CancelFunc
		if call.Abort != "" {
			if call.Abort != "after_dispatch" {
				t.Fatalf("%s: unknown abort", where)
			}
			abort = cancel
		}
		server.arm(&call, abort)
		got := invoke(t, ctx, client, call)
		cancel()
		if fixture.Calls[i].Expect.Error != nil {
			time.Sleep(2 * time.Millisecond) // a stray follow-up request would show here
		}
		requests := server.requests()
		total += len(requests)
		atJSON = atJSON || got.jsonRefuse

		var normalized []json.RawMessage
		if expect.Request == nil {
			if len(requests) != 0 {
				t.Fatalf("%s: sent %d requests, want none", where, len(requests))
			}
		} else {
			if len(requests) != 1 {
				t.Fatalf("%s: sent %d requests, want one", where, len(requests))
			}
			sent := requests[0]
			rendered := normalize(t, sent, expect.Request)
			if want := expand(t, parse(t, expect.Request)); !reflect.DeepEqual(parse(t, rendered), want) {
				t.Fatalf("%s: the request differs from the corpus", where)
			}
			if sent.header.Get("Authorization") != "Bearer "+corpus.Client.Token || sent.header.Get("Accept") != "application/json" {
				t.Fatalf("%s: headers", where)
			}
			wantType := ""
			if len(sent.body) > 0 {
				wantType = "application/json"
			}
			if sent.header.Get("Content-Type") != wantType {
				t.Fatalf("%s: content type %q", where, sent.header.Get("Content-Type"))
			}
			normalized = append(normalized, rendered)
		}

		var outcome json.RawMessage
		if expect.Error != nil {
			if got.err == nil {
				t.Fatalf("%s: got a result, want %s", where, expect.Error.Kind)
			}
			kind, status, code := classify(t, got.err)
			if kind != expect.Error.Kind || status != expect.Error.Status || code != expect.Error.Code {
				t.Fatalf("%s: got %s %d %s", where, kind, status, code)
			}
			if kind == "not_sent" && (expect.Error.Field == "" || !strings.Contains(got.err.Error(), expect.Error.Field)) {
				t.Fatalf("%s: the message must name %s", where, expect.Error.Field)
			}
			if strings.Contains(fmt.Sprintf("%v %+v %#v", got.err, got.err, got.err), corpus.Client.SecretSentinel) {
				t.Fatalf("%s: the error repeats a secret", where)
			}
			members := []member{{"kind", stringify(t, kind)}}
			if kind == "http" {
				members = append(members, member{"status", stringify(t, status)}, member{"code", stringify(t, code)})
			}
			outcome = ordered(t, members...)
		} else {
			if got.err != nil {
				t.Fatalf("%s: %v", where, got.err)
			}
			want := call.Input
			if call.HTTP != nil {
				want = call.HTTP.JSON
			}
			if !bytes.Equal(compact(t, got.raw), compact(t, want)) {
				t.Fatalf("%s: the result was changed", where)
			}
			value := parse(t, got.raw)
			for pointer, fact := range expect.Facts {
				if !reflect.DeepEqual(at(t, value, pointer), parse(t, fact)) {
					t.Fatalf("%s: %s", where, pointer)
				}
			}
			if call.HTTP != nil {
				// The typed view must not lose or rename a documented field.
				view := parse(t, stringify(t, got.typed)).(map[string]any)
				if logs, ok := got.typed.(dreamlake.LogsResult); ok && logs.Output.Status != "available" {
					view["output"] = map[string]any{"status": logs.Output.Status, "reason": logs.Output.Reason}
				} else if ok {
					delete(view["output"].(map[string]any), "reason")
				}
				if !reflect.DeepEqual(view, value) {
					t.Fatalf("%s: the typed view differs from the reply", where)
				}
			}
			if expect.Decoded != nil {
				output := got.typed.(dreamlake.LogsResult).Output
				if streamHex(t, output, "stdout") != expect.Decoded.StdoutHex || streamHex(t, output, "stderr") != expect.Decoded.StderrHex {
					t.Fatalf("%s: streams", where)
				}
			}
			outcome = ordered(t, member{"result", compact(t, got.raw)})
		}
		list := append(append([]byte{'['}, bytes.Join(rawBytes(normalized), []byte{','})...), ']')
		steps = append(steps, ordered(t, member{"operation", stringify(t, call.Operation)}, member{"requests", list}, member{"outcome", outcome}))
	}
	transcript := append(append([]byte{'['}, bytes.Join(rawBytes(steps), []byte{','})...), ']')
	return evidence{fixture.Name, len(fixture.Calls), total, sum(transcript)}, atJSON
}

func rawBytes(items []json.RawMessage) [][]byte {
	out := make([][]byte, len(items))
	for i, item := range items {
		out[i] = item
	}
	return out
}

// TestConformance replays every corpus case. Set DREAMLAKE_CONFORMANCE_EVIDENCE
// to a file to write one line per case and a summary, in the format of the
// TypeScript replay.
func TestConformance(t *testing.T) {
	corpus := readCorpus(t)
	var lines []evidence
	var atJSON []string
	answeredRoutes := map[string]bool{}
	for _, fixture := range corpus.Cases {
		t.Run(fixture.Name, func(t *testing.T) {
			line, refusedAtJSON := replay(t, corpus, fixture)
			lines = append(lines, line)
			if refusedAtJSON {
				atJSON = append(atJSON, fixture.Name)
			}
		})
		for _, call := range fixture.Calls {
			for _, route := range corpus.Routes {
				if route.Operation != call.Operation || call.Expect.Request == nil || call.Expect.Facts == nil {
					continue
				}
				var request struct{ Method, Path string }
				if err := json.Unmarshal(call.Expect.Request, &request); err != nil {
					t.Fatal(err)
				}
				pattern := "^" + regexp.MustCompile(`:\w+`).ReplaceAllString(route.Path, "[^/]+") + "$"
				if request.Method != route.Method || !regexp.MustCompile(pattern).MatchString(request.Path) {
					t.Errorf("%s: route", route.Operation)
				}
				answeredRoutes[route.Operation] = true
			}
		}
	}
	path := os.Getenv("DREAMLAKE_CONFORMANCE_EVIDENCE")
	if t.Failed() || len(lines) != len(corpus.Cases) {
		if path != "" {
			t.Error("no evidence was written: not every case was replayed and passed")
		}
		return
	}
	if len(answeredRoutes) != 13 {
		t.Errorf("%d of 13 routes have an answered case", len(answeredRoutes))
	}
	t.Logf("%d of %d cases were refused while reading an input from JSON, where the method itself was not called: %s",
		len(atJSON), len(lines), strings.Join(atJSON, " "))
	if path == "" {
		return
	}
	var out bytes.Buffer
	requests := 0
	for _, line := range lines {
		requests += line.Requests
		fmt.Fprintf(&out, "%s\n", stringify(t, line))
	}
	fmt.Fprintf(&out, "%s\n", stringify(t, struct {
		Contract         string `json:"contract"`
		CorpusSHA256     string `json:"corpusSha256"`
		Cases            int    `json:"cases"`
		Requests         int    `json:"requests"`
		TranscriptSHA256 string `json:"transcriptSha256"`
	}{corpus.Contract, corpusSHA256, len(lines), requests, sum(stringify(t, lines))}))
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
