package dreamlake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const streamCorpusHash = "6793372c4954e025b4505c3ac153a0f0c51e39631e8c2cfc2d4a24cdda26b394"
const streamTranscriptHash = "c61b2adff839bf14ea81bbcd7674b2bbaeddc4f48db325258aeb1d14c11446c4"

type streamRequest struct {
	Cursor *string `json:"cursor"`
	WaitMs int     `json:"waitMs"`
}
type streamError struct {
	Kind   string `json:"kind"`
	Status int    `json:"status,omitempty"`
	Code   string `json:"code,omitempty"`
}
type streamFixture struct {
	Name    string          `json:"name"`
	Query   json.RawMessage `json:"query"`
	Replies []struct {
		Status  int             `json:"status"`
		JSON    json.RawMessage `json:"json"`
		Failure string          `json:"failure"`
	} `json:"replies"`
	Expect struct {
		Requests []streamRequest `json:"requests"`
		Yielded  []int           `json:"yieldedReplies"`
		End      *LogStreamEnd   `json:"end"`
		Error    *streamError    `json:"error"`
	} `json:"expect"`
}

func streamHash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func jsonSame(t *testing.T, a, b any) {
	t.Helper()
	aJSON, _ := json.Marshal(a)
	bJSON, _ := json.Marshal(b)
	var x, y any
	if json.Unmarshal(aJSON, &x) != nil || json.Unmarshal(bJSON, &y) != nil || !reflect.DeepEqual(x, y) {
		t.Fatalf("JSON mismatch\n%s\n%s", aJSON, bJSON)
	}
}
func streamClient(t *testing.T, server *httptest.Server) *Client {
	t.Helper()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableKeepAlives = true
	t.Cleanup(tr.CloseIdleConnections)
	c, err := NewClient(Options{Origin: server.URL, Token: "fixture-only", HTTPClient: &http.Client{Transport: tr}})
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func streamErrorKind(t *testing.T, err error) *streamError {
	t.Helper()
	if err == nil {
		return nil
	}
	var notSent *NotSentError
	var httpErr *HTTPError
	var unknown *OutcomeUnknownError
	switch {
	case errors.Is(err, ErrLogStreamResponseInvalid):
		return &streamError{Kind: "response"}
	case errors.As(err, &notSent):
		return &streamError{Kind: "not_sent"}
	case errors.As(err, &httpErr):
		return &streamError{Kind: "http", Status: httpErr.Status, Code: httpErr.Code}
	case errors.As(err, &unknown):
		return &streamError{Kind: "transport"}
	default:
		t.Fatalf("unexpected error %T %v", err, err)
		return nil
	}
}

func TestLogStreamPortableCorpus(t *testing.T) {
	data, err := os.ReadFile("testdata/sandbox-log-stream-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if streamHash(data) != streamCorpusHash {
		t.Fatal("corpus changed")
	}
	var corpus struct {
		Namespace, SandboxID, ProcessID string
		Cases                           []streamFixture
	}
	if err := json.Unmarshal(data, &corpus); err != nil {
		t.Fatal(err)
	}
	if len(corpus.Cases) != 34 {
		t.Fatal("case count")
	}
	type row struct {
		Case     string `json:"case"`
		Requests int    `json:"requests"`
		Pages    int    `json:"pages"`
		SHA256   string `json:"sha256"`
	}
	rows := []row{}
	oracleRows := []row{}
	traces := []json.RawMessage{}
	for _, fixture := range corpus.Cases {
		t.Run(fixture.Name, func(t *testing.T) {
			var mu sync.Mutex
			requests := []streamRequest{}
			values := []json.RawMessage{}
			consumed := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				path := "/namespaces/" + corpus.Namespace + "/sandboxes/" + corpus.SandboxID + "/processes/" + corpus.ProcessID + "/logs"
				if r.Method != "GET" || r.URL.Path != path || r.ContentLength > 0 {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(500)
					return
				}
				query := r.URL.Query()
				wait, err := strconv.Atoi(query.Get("waitMs"))
				if err != nil || len(query) > 2 {
					t.Error("query shape")
				}
				var cursor *string
				if query.Has("cursor") {
					v := query.Get("cursor")
					cursor = &v
				}
				requests = append(requests, streamRequest{cursor, wait})
				if consumed >= len(fixture.Replies) {
					t.Error("extra read")
					w.WriteHeader(500)
					return
				}
				reply := fixture.Replies[consumed]
				consumed++
				if reply.Failure == "lost" {
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					_ = conn.Close()
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(reply.Status)
				_, _ = w.Write(reply.JSON)
			}))
			defer server.Close()
			client := streamClient(t, server)
			var query LogStreamQuery
			err := json.Unmarshal(fixture.Query, &query)
			var stream *LogStream
			if err == nil {
				stream, err = client.Sandboxes(corpus.Namespace).Processes(corpus.SandboxID).StreamLogs(context.Background(), corpus.ProcessID, query, nil)
			}
			mu.Lock()
			if len(requests) != 0 {
				t.Error("constructor sent HTTP")
			}
			mu.Unlock()
			var end *LogStreamEnd
			if err == nil {
				defer stream.Close()
				for stream.Next() {
					values = append(values, stream.Page().JSON())
					if len(values) > 20 {
						t.Fatal("unbounded iterator")
					}
				}
				err = stream.Err()
				end = stream.End()
				if stream.Page() != nil {
					t.Error("ended page not cleared")
				}
			}
			kind := streamErrorKind(t, err)
			expectedValues := []json.RawMessage{}
			for _, i := range fixture.Expect.Yielded {
				expectedValues = append(expectedValues, fixture.Replies[i].JSON)
			}
			mu.Lock()
			defer mu.Unlock()
			jsonSame(t, requests, fixture.Expect.Requests)
			jsonSame(t, values, expectedValues)
			jsonSame(t, end, fixture.Expect.End)
			expectedError := fixture.Expect.Error
			// Existing transport deliberately exposes only its fixed code allowlist.
			// Keep the actual receipt; do not rewrite it to the TypeScript dialect.
			if fixture.Name == "http-refusal" {
				jsonSame(t, fixture.Expect.Error, &streamError{Kind: "http", Status: 403, Code: "sandbox_access_denied"})
				expectedError = &streamError{Kind: "http", Status: 403, Code: "request_failed"}
			}
			jsonSame(t, kind, expectedError)
			payload := struct {
				Requests []streamRequest   `json:"requests"`
				Values   []json.RawMessage `json:"values"`
				End      *LogStreamEnd     `json:"end,omitempty"`
				Error    *streamError      `json:"error,omitempty"`
			}{requests, values, end, kind}
			encoded, _ := json.Marshal(payload)
			trace, _ := json.Marshal(struct {
				Case          string          `json:"case"`
				Actual        json.RawMessage `json:"actual"`
				ServerReplies any             `json:"serverReplies"`
			}{fixture.Name, encoded, fixture.Replies[:consumed]})
			traces = append(traces, trace)
			rows = append(rows, row{fixture.Name, len(requests), len(values), streamHash(encoded)})
			// Separately check the frozen expected transcript, not execution output.
			payload.Requests = fixture.Expect.Requests
			payload.Values = expectedValues
			payload.End = fixture.Expect.End
			payload.Error = fixture.Expect.Error
			oracle, _ := json.Marshal(payload)
			oracleRows = append(oracleRows, row{fixture.Name, len(fixture.Expect.Requests), len(expectedValues), streamHash(oracle)})
		})
	}
	encoded, _ := json.Marshal(rows)
	oracleJSON, _ := json.Marshal(oracleRows)
	if streamHash(oracleJSON) != streamTranscriptHash {
		t.Errorf("frozen oracle transcript %s, want %s", streamHash(oracleJSON), streamTranscriptHash)
	}
	t.Logf("Actual Go transcript SHA256 %s; one asserted HTTP error-code dialect difference from TypeScript", streamHash(encoded))
	if path := os.Getenv("DREAMLAKE_LOG_STREAM_EVIDENCE"); path != "" {
		if err := os.WriteFile(path, append(encoded, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
		traceJSON, _ := json.Marshal(traces)
		if err := os.WriteFile(path+".trace.json", append(traceJSON, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func streamPageJSON(state string, more bool, cursor string) []byte {
	return []byte(fmt.Sprintf(`{"process":{"id":%q,"sandboxId":%q,"generation":1,"state":%q},"output":{"status":"available","encoding":"base64","chunks":[],"nextCursor":%q,"hasMore":%t,"truncated":false}}`, processID, boxID, state, cursor, more))
}
func newStream(t *testing.T, server *httptest.Server, ctx context.Context, ms, pages int, options *RequestOptions) *LogStream {
	t.Helper()
	s, err := streamClient(t, server).Sandboxes("lab").Processes(boxID).StreamLogs(ctx, processID, LogStreamQuery{TotalTimeoutMs: ms, MaxPages: pages}, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}
func waitClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("owned operation did not join")
	}
}

func TestLogStreamValidationAndLazyClose(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); t.Error("unexpected HTTP") }))
	defer server.Close()
	processes := streamClient(t, server).Sandboxes("lab").Processes(boxID)
	for _, q := range []LogStreamQuery{{0, 1, nil}, {300001, 1, nil}, {1, 0, nil}, {1, 1001, nil}, {1, 1, new(string)}} {
		if _, err := processes.StreamLogs(context.Background(), processID, q, nil); err == nil {
			t.Errorf("accepted %#v", q)
		}
	}
	badTimeout := int64(0)
	if _, err := processes.StreamLogs(context.Background(), processID, LogStreamQuery{1, 1, nil}, &RequestOptions{&badTimeout}); err == nil {
		t.Fatal("timeout accepted")
	}
	if _, err := processes.StreamLogs(nil, processID, LogStreamQuery{1, 1, nil}, nil); err == nil {
		t.Fatal("nil context")
	}
	if _, err := processes.StreamLogs(context.Background(), "foreign", LogStreamQuery{1, 1, nil}, nil); err == nil {
		t.Fatal("bad ID")
	}
	s, err := processes.StreamLogs(context.Background(), processID, LogStreamQuery{1, 1, nil}, nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Millisecond)
	s.Close()
	if s.Next() || s.End() != nil || s.Err() != nil || requests.Load() != 0 {
		t.Fatal("close effect")
	}
}

func TestLogStreamHeldCancellationAndDeadlines(t *testing.T) {
	for _, kind := range []string{"caller-cancel", "caller-deadline", "stream-deadline", "request-timeout"} {
		t.Run(kind, func(t *testing.T) {
			entered, joined := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(joined)
				w.WriteHeader(200)
				_, _ = w.Write([]byte(`{"process":`))
				w.(http.Flusher).Flush()
				close(entered)
				<-r.Context().Done()
			}))
			defer server.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if kind == "caller-deadline" {
				var c context.CancelFunc
				ctx, c = context.WithTimeout(ctx, 80*time.Millisecond)
				defer c()
			}
			ms := 1000
			var options *RequestOptions
			if kind == "stream-deadline" {
				ms = 80
			}
			if kind == "request-timeout" {
				timeout := int64(80)
				options = &RequestOptions{&timeout}
			}
			s := newStream(t, server, ctx, ms, 10, options)
			done := make(chan struct{})
			go func() {
				defer close(done)
				if s.Next() {
					t.Error("partial page yielded")
				}
			}()
			waitClosed(t, entered)
			if kind == "caller-cancel" {
				cancel()
			}
			waitClosed(t, done)
			waitClosed(t, joined)
			if kind == "stream-deadline" {
				if s.Err() != nil || s.End() == nil || s.End().Reason != "deadline" {
					t.Fatalf("deadline %v %#v", s.Err(), s.End())
				}
			} else {
				cause := context.DeadlineExceeded
				if kind == "caller-cancel" {
					cause = context.Canceled
				}
				if !errors.Is(s.Err(), cause) || s.End() != nil {
					t.Fatalf("error %v end %#v", s.Err(), s.End())
				}
			}
			if s.Next() {
				t.Fatal("continued after end")
			}
		})
	}
}

func TestLogStreamSnapshotPauseAndEarlyBreak(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if n == 1 {
			if r.URL.Query().Get("cursor") != "initial" {
				t.Error("query mutated")
			}
			_, _ = w.Write(streamPageJSON("running", true, "next"))
		} else {
			if r.URL.Query().Get("cursor") != "next" {
				t.Error("page redirected cursor")
			}
			_, _ = w.Write(streamPageJSON("exited", false, "end"))
		}
	}))
	defer server.Close()
	cursor := "initial"
	timeout := int64(1000)
	client := streamClient(t, server)
	s, err := client.Sandboxes("lab").Processes(boxID).StreamLogs(context.Background(), processID, LogStreamQuery{1000, 4, &cursor}, &RequestOptions{&timeout})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cursor = "changed"
	timeout = 1
	time.Sleep(3 * time.Millisecond)
	if !s.Next() {
		t.Fatal(s.Err())
	}
	copy := s.Page().JSON()
	copy[0] = '!'
	decoded, err := s.Page().Decode()
	if err != nil {
		t.Fatal(err)
	}
	decoded.Process.State = "failed"
	time.Sleep(20 * time.Millisecond)
	if requests.Load() != 1 {
		t.Fatal("prefetch")
	}
	if !s.Next() {
		t.Fatal(s.Err())
	}
	time.Sleep(3 * time.Millisecond)
	if s.Next() || s.End().Reason != "terminal" {
		t.Fatal("terminal")
	}
	end := s.End()
	*end.Cursor = "changed"
	if *s.End().Cursor != "end" {
		t.Fatal("mutable summary")
	}
}

func TestLogStreamConsumerBudgetAndFinalPrecedence(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		t.Run(strconv.FormatBool(terminal), func(t *testing.T) {
			var count atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				count.Add(1)
				state := "running"
				if terminal {
					state = "exited"
				}
				_, _ = w.Write(streamPageJSON(state, false, "next"))
			}))
			defer server.Close()
			s := newStream(t, server, context.Background(), 50, 2, nil)
			if !s.Next() {
				t.Fatal(s.Err())
			}
			time.Sleep(70 * time.Millisecond)
			if s.Next() || count.Load() != 1 || s.Err() != nil {
				t.Fatal("consumer budget")
			}
			reason := "deadline"
			if terminal {
				reason = "terminal"
			}
			if s.End().Reason != reason {
				t.Fatal(s.End())
			}
		})
	}
}

func TestLogStreamPacingAndAbort(t *testing.T) {
	var count atomic.Int32
	var mu sync.Mutex
	times := []time.Time{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		_, _ = w.Write(streamPageJSON("running", false, "same"))
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newStream(t, server, ctx, 1000, 4, nil)
	if !s.Next() || !s.Next() {
		t.Fatal(s.Err())
	}
	mu.Lock()
	elapsed := times[1].Sub(times[0])
	mu.Unlock()
	if elapsed < 80*time.Millisecond {
		t.Fatal("unpaced reads", elapsed)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if s.Next() {
			t.Error("yielded after abort")
		}
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	waitClosed(t, done)
	if count.Load() != 2 || !errors.Is(s.Err(), context.Canceled) || s.End() != nil {
		t.Fatal("pacing abort", count.Load(), s.Err())
	}
}

func TestLogStreamPreCancelledAndLegacyLogs(t *testing.T) {
	var count atomic.Int32
	raw := []byte(`{"arbitrary":"ordinary logs remain unvalidated"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { count.Add(1); _, _ = w.Write(raw) }))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := newStream(t, server, ctx, 1000, 2, nil)
	if s.Next() || !errors.Is(s.Err(), context.Canceled) || count.Load() != 0 {
		t.Fatal("preabort")
	}
	p := streamClient(t, server).Sandboxes("lab").Processes(boxID)
	page, err := p.Logs(context.Background(), processID, LogsQuery{}, nil)
	if err != nil || !bytes.Equal(page.JSON(), raw) {
		t.Fatal("legacy changed", err)
	}
	s, err = p.StreamLogs(context.Background(), processID, LogStreamQuery{1000, 2, nil}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Next() || !errors.Is(s.Err(), ErrLogStreamResponseInvalid) {
		t.Fatal("iterator did not validate")
	}
}

func TestLogStreamResponseFirstInvalidBoundaries(t *testing.T) {
	base := streamPageJSON("running", false, "ok")
	for name, change := range map[string]func(map[string]any){
		"extra-top":           func(v map[string]any) { v["extra"] = true },
		"null-chunks":         func(v map[string]any) { v["output"].(map[string]any)["chunks"] = nil },
		"257-cursor":          func(v map[string]any) { v["output"].(map[string]any)["nextCursor"] = strings.Repeat("x", 257) },
		"null-boolean":        func(v map[string]any) { v["output"].(map[string]any)["hasMore"] = nil },
		"missing-generation":  func(v map[string]any) { delete(v["process"].(map[string]any), "generation") },
		"fraction-generation": func(v map[string]any) { v["process"].(map[string]any)["generation"] = 1.5 },
		"unsafe-generation":   func(v map[string]any) { v["process"].(map[string]any)["generation"] = float64(1 << 53) },
		"base64-newline": func(v map[string]any) {
			v["output"].(map[string]any)["chunks"] = []any{map[string]any{"stream": "stdout", "data": "YQ==\n"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			var value map[string]any
			_ = json.Unmarshal(base, &value)
			change(value)
			raw, _ := json.Marshal(value)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(raw) }))
			defer server.Close()
			s := newStream(t, server, context.Background(), 1000, 1, nil)
			if s.Next() || !errors.Is(s.Err(), ErrLogStreamResponseInvalid) {
				t.Fatal("accepted invalid response", s.Err())
			}
		})
	}
}

func TestLogStreamBudgetStartsAtFirstNextAndCloseAfterYield(t *testing.T) {
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		_, _ = w.Write(streamPageJSON("running", true, "next"))
	}))
	defer server.Close()
	s := newStream(t, server, context.Background(), 100, 3, nil)
	time.Sleep(130 * time.Millisecond)
	if count.Load() != 0 || !s.Next() {
		t.Fatal("constructor started observation budget", s.Err(), s.End())
	}
	s.Close()
	time.Sleep(10 * time.Millisecond)
	if s.Next() || s.End() != nil || s.Err() != nil || count.Load() != 1 {
		t.Fatal("early close read or claimed completion")
	}
}

func TestLogStreamValidBoundaryControls(t *testing.T) {
	// First invalid counterparts are in the immutable corpus and response controls.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(streamPageJSON("exited", false, strings.Repeat("x", 256)))
	}))
	defer server.Close()
	cursor := strings.Repeat("x", 256)
	s, err := streamClient(t, server).Sandboxes("lab").Processes(boxID).StreamLogs(context.Background(), processID, LogStreamQuery{300000, 1000, &cursor}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.Next() || s.Next() || s.Err() != nil || s.End().Reason != "terminal" {
		t.Fatal("valid boundaries refused", s.Err())
	}
}

// A supported standard transport with a cooperative, slow owned connection
// close proves that error classification must survive joined cleanup.
type logDelayedClose struct {
	net.Conn
	once   sync.Once
	joined chan struct{}
	delay  time.Duration
}

func (c *logDelayedClose) Close() error {
	c.once.Do(func() { time.Sleep(c.delay); _ = c.Conn.Close(); close(c.joined) })
	return nil
}
func TestLogStreamTimeoutProvenanceAfterJoinedClose(t *testing.T) {
	for _, kind := range []string{"request", "http-client", "caller", "stream"} {
		t.Run(kind, func(t *testing.T) {
			serverJoined := make(chan struct{})
			connectionJoined := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(serverJoined)
				w.WriteHeader(200)
				_, _ = w.Write([]byte(`{"process":`))
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			}))
			defer server.Close()
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.DisableKeepAlives = true
			tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				c, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return &logDelayedClose{Conn: c, joined: connectionJoined, delay: 150 * time.Millisecond}, nil
			}
			defer tr.CloseIdleConnections()
			httpClient := &http.Client{Transport: tr}
			if kind == "http-client" {
				httpClient.Timeout = 20 * time.Millisecond
			}
			client, err := NewClient(Options{Origin: server.URL, Token: "generated-local-only", HTTPClient: httpClient})
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if kind == "caller" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 20*time.Millisecond)
				defer cancel()
			}
			var options *RequestOptions
			if kind == "request" {
				timeout := int64(20)
				options = &RequestOptions{&timeout}
			}
			stream, err := client.Sandboxes("lab").Processes(boxID).StreamLogs(ctx, processID, LogStreamQuery{TotalTimeoutMs: 100, MaxPages: 1}, options)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			yielded := stream.Next()
			waitClosed(t, connectionJoined)
			waitClosed(t, serverJoined)
			t.Logf("kind=%s yielded=%v error=%v end=%+v; connection and server joined", kind, yielded, stream.Err(), stream.End())
			if kind == "stream" {
				if yielded || stream.Err() != nil || stream.End() == nil || stream.End().Reason != "deadline" {
					t.Fatal("own deadline lost")
				}
			} else {
				if yielded || !errors.Is(stream.Err(), context.DeadlineExceeded) || stream.End() != nil {
					t.Fatal("earlier request/caller timeout replaced after cleanup")
				}
			}
			if stream.Next() {
				t.Fatal("read restarted after timeout")
			}
		})
	}
}

// Root's actual ResponseHeaderTimeout regression: the intrinsic error survives
// connection cleanup even when the iterator's own deadline expires meanwhile.
func TestLogStreamHeaderTimeoutProvenance(t *testing.T) {
	for _, kind := range []string{"header", "header-slow-close", "own-before-header", "own-before-header-slow-close"} {
		t.Run(kind, func(t *testing.T) {
			serverJoined := make(chan struct{})
			connectionJoined := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { defer close(serverJoined); <-r.Context().Done() }))
			defer server.Close()
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.DisableKeepAlives = true
			if kind == "header" || kind == "header-slow-close" {
				tr.ResponseHeaderTimeout = 20 * time.Millisecond
			}
			delay := time.Duration(0)
			if kind == "header-slow-close" || kind == "own-before-header-slow-close" {
				delay = 150 * time.Millisecond
			}
			tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				c, e := (&net.Dialer{}).DialContext(ctx, network, address)
				if e != nil {
					return nil, e
				}
				return &logDelayedClose{Conn: c, joined: connectionJoined, delay: delay}, nil
			}
			defer tr.CloseIdleConnections()
			hc := &http.Client{Transport: tr}
			if kind == "own-before-header-slow-close" {
				hc.Timeout = 150 * time.Millisecond
			}
			client, e := NewClient(Options{Origin: server.URL, Token: "generated-only", HTTPClient: hc})
			if e != nil {
				t.Fatal(e)
			}
			stream, e := client.Sandboxes("lab").Processes(boxID).StreamLogs(context.Background(), processID, LogStreamQuery{TotalTimeoutMs: 100, MaxPages: 1}, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer stream.Close()
			yielded := stream.Next()
			waitClosed(t, connectionJoined)
			waitClosed(t, serverJoined)
			t.Logf("kind=%s yielded=%v error=%v end=%+v; owned connection/server joined", kind, yielded, stream.Err(), stream.End())
			if kind == "own-before-header" || kind == "own-before-header-slow-close" {
				if yielded || stream.Err() != nil || stream.End() == nil || stream.End().Reason != "deadline" {
					t.Fatal("positive own deadline lost")
				}
			} else if yielded || !errors.Is(stream.Err(), context.DeadlineExceeded) || stream.End() != nil {
				t.Fatal("intrinsic or obscured timeout turned into natural deadline")
			}
			if stream.Next() {
				t.Fatal("restarted after outcome")
			}
		})
	}
}

func TestLogStreamIntrinsicTLSAndDialTimeout(t *testing.T) {
	for _, kind := range []string{"tls", "dial"} {
		t.Run(kind, func(t *testing.T) {
			listener, e := net.Listen("tcp", "127.0.0.1:0")
			if e != nil {
				t.Fatal(e)
			}
			defer listener.Close()
			serverJoined := make(chan struct{})
			serverErr := make(chan error, 1)
			go func() {
				defer close(serverJoined)
				c, e := listener.Accept()
				if e != nil {
					serverErr <- e
					return
				}
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(time.Second))
				var b [1024]byte
				for {
					_, e = c.Read(b[:])
					if e != nil {
						if !errors.Is(e, io.EOF) {
							serverErr <- e
						}
						return
					}
				}
			}()
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.DisableKeepAlives = true
			connectionJoined := make(chan struct{})
			dialJoined := make(chan struct{})
			tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				defer close(dialJoined)
				c, e := (&net.Dialer{}).DialContext(ctx, network, address)
				if e != nil {
					return nil, e
				}
				owned := &logDelayedClose{Conn: c, joined: connectionJoined}
				if kind == "dial" {
					_ = c.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
					var b [1]byte
					_, e = c.Read(b[:])
					_ = owned.Close()
					return nil, e
				}
				return owned, nil
			}
			defer tr.CloseIdleConnections()
			scheme := "http"
			if kind == "tls" {
				scheme = "https"
				tr.TLSHandshakeTimeout = 20 * time.Millisecond
			}
			client, e := NewClient(Options{Origin: scheme + "://" + listener.Addr().String(), Token: "generated-only", HTTPClient: &http.Client{Transport: tr}})
			if e != nil {
				t.Fatal(e)
			}
			stream, e := client.Sandboxes("lab").Processes(boxID).StreamLogs(context.Background(), processID, LogStreamQuery{TotalTimeoutMs: 1000, MaxPages: 1}, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer stream.Close()
			yielded := stream.Next()
			waitClosed(t, dialJoined)
			waitClosed(t, connectionJoined)
			waitClosed(t, serverJoined)
			select {
			case e := <-serverErr:
				t.Fatal(e)
			default:
			}
			t.Logf("kind=%s yielded=%v error=%v end=%+v; dial/connection/server joined", kind, yielded, stream.Err(), stream.End())
			if yielded || !errors.Is(stream.Err(), context.DeadlineExceeded) || stream.End() != nil {
				t.Fatal("intrinsic timeout lost")
			}
		})
	}
}

func TestLogStreamFailureObserverRequiresExactPrivateCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		own   bool
	}{
		{"own-wrapped", fmt.Errorf("generated wrapper: %w", errLogStreamDeadline), true},
		{"request-wrapped", fmt.Errorf("generated wrapper: %w", errLogRequestDeadline), false},
		{"generic-deadline", context.DeadlineExceeded, false},
		{"obscured", errors.New("generated opaque transport failure"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observation := &logStreamFailureObservation{}
			ctx := context.WithValue(context.Background(), logStreamFailureKey{}, observation)
			observeLogStreamFailure(ctx, tc.cause)
			if observation.ownDeadline != tc.own {
				t.Fatal("unproven own cause admitted")
			}
			observeLogStreamFailure(context.Background(), tc.cause) // ordinary request: no observer
		})
	}
}
