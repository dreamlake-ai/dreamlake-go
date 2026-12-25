package dreamlake

import (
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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const runCorpusHash = "bd3694ac729da1e941fac93c77545e1fd00da81433764390ed1ba844013bf847"

type runFixture struct {
	Name   string          `json:"name"`
	Input  json.RawMessage `json:"input"`
	Limits json.RawMessage `json:"limits"`
	Cancel string          `json:"cancel"`
	Steps  []struct {
		Mode   string          `json:"mode"`
		Status int             `json:"status"`
		Body   json.RawMessage `json:"body"`
	} `json:"steps"`
	Expect struct {
		Requests []runWire       `json:"requests"`
		Outcome  json.RawMessage `json:"outcome"`
	} `json:"expect"`
}
type runWire struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Body   any    `json:"body"`
}

func runCorpus(t *testing.T) (string, string, []runFixture) {
	t.Helper()
	data, err := os.ReadFile("testdata/sandbox-run-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(data)
	if hex.EncodeToString(h[:]) != runCorpusHash {
		t.Fatal("corpus changed")
	}
	var c struct {
		Namespace, SandboxID string
		Cases                []runFixture
	}
	if err = json.Unmarshal(data, &c); err != nil || len(c.Cases) != 64 {
		t.Fatal(err, len(c.Cases))
	}
	return c.Namespace, c.SandboxID, c.Cases
}
func runOutcome(value *RunResult, err error) any {
	if err == nil {
		return map[string]any{"kind": "return", "value": value}
	}
	var local *NotSentError
	var failure *RunError
	if errors.As(err, &local) {
		return map[string]any{"kind": "not_sent"}
	}
	if !errors.As(err, &failure) {
		return map[string]any{"unexpected": fmt.Sprintf("%T", err)}
	}
	o := map[string]any{"kind": "error", "phase": failure.Phase, "failure": failure.Kind, "progress": failure.Progress}
	if failure.Status != nil {
		o["status"] = *failure.Status
	}
	return o
}
func TestRunPortableCorpus(t *testing.T) {
	namespace, box, fixtures := runCorpus(t)
	traces := []any{}
	for _, f := range fixtures {
		t.Run(f.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			if f.Cancel == "before" {
				cancel()
			}
			var mu sync.Mutex
			requests := []runWire{}
			var unexpected bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(io.LimitReader(r.Body, 60001))
				if err != nil {
					t.Error(err)
					return
				}
				if len(data) > 60000 {
					t.Error("oversized request")
					return
				}
				var body any
				if len(data) > 0 {
					if json.Unmarshal(data, &body) != nil {
						t.Error("bad body")
						return
					}
				}
				mu.Lock()
				index := len(requests)
				requests = append(requests, runWire{r.Method, r.URL.RequestURI(), body})
				mu.Unlock()
				// Go1.27.5 standard http.Transport retries this headerless GET once
				// on a reused connection. No mutation or SDK page retry is allowed.
				if f.Name == "lost-read" && index == len(f.Steps) {
					index--
				}
				if index >= len(f.Steps) {
					mu.Lock()
					unexpected = true
					mu.Unlock()
					w.WriteHeader(500)
					return
				}
				step := f.Steps[index]
				switch step.Mode {
				case "json":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(step.Status)
					_, _ = w.Write(step.Body)
				case "abort":
					cancel()
					<-r.Context().Done()
				case "lost", "lost_body":
					if step.Mode == "lost_body" {
						w.WriteHeader(200)
						_, _ = w.Write([]byte(`{"process":`))
						w.(http.Flusher).Flush()
					}
					c, _, e := w.(http.Hijacker).Hijack()
					if e != nil {
						t.Error(e)
						return
					}
					_ = c.Close()
				default:
					t.Error("unknown fixture mode")
				}
			}))
			tr := http.DefaultTransport.(*http.Transport).Clone()
			// Keep normal connection reuse to observe actual standard-transport GET behavior.
			client, err := NewClient(Options{Origin: server.URL, Token: "generated-only", HTTPClient: &http.Client{Transport: tr}})
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			defer tr.CloseIdleConnections()
			var input StartInput
			var limits RunLimits
			var value *RunResult
			err = json.Unmarshal(f.Input, &input)
			if err == nil {
				err = json.Unmarshal(f.Limits, &limits)
			}
			if err == nil {
				value, err = client.Sandboxes(namespace).Processes(box).Run(ctx, input, limits, nil)
			}
			outcome := runOutcome(value, err)
			cancel()
			tr.CloseIdleConnections()
			server.Close()
			mu.Lock()
			actual := append([]runWire{}, requests...)
			extra := unexpected
			mu.Unlock()
			raw, _ := json.Marshal(outcome)
			if strings.Contains(string(raw), "NEVER_RETAIN") {
				t.Fatal("unsafe progress")
			}
			var expected any
			_ = json.Unmarshal(f.Expect.Outcome, &expected)
			var normalized any
			_ = json.Unmarshal(raw, &normalized)
			trace := map[string]any{"case": f.Name, "requests": actual, "outcome": normalized, "joined": true}
			traces = append(traces, trace)
			if extra {
				t.Error("unexpected extra request")
			}
			if !reflect.DeepEqual(normalized, expected) {
				t.Errorf("outcome\n%s\nwant %s", raw, f.Expect.Outcome)
			}
			expectedRequests := append([]runWire{}, f.Expect.Requests...)
			if f.Name == "lost-read" {
				expectedRequests = append(expectedRequests, f.Expect.Requests[len(f.Expect.Requests)-1])
			}
			jsonSame(t, actual, expectedRequests)
		})
	}
	if path := os.Getenv("DREAMLAKE_RUN_TRACE"); path != "" {
		b, err := json.MarshalIndent(traces, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, append(b, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func runStartInput() StartInput {
	return StartInput{RequestID: "local-run", Generation: 1, Argv: []string{"literal", "$(never-a-shell)"}, Env: map[string]string{"SECRET": "NEVER_RETAIN"}}
}
func runProcessJSON(state string) map[string]any {
	return map[string]any{"id": processID, "sandboxId": boxID, "generation": 1, "state": state, "exitCode": nil, "signal": nil, "leaderTerminationConfirmed": false, "descendantsMayRemain": true, "private": "NEVER_RETAIN"}
}
func runAckJSON() []byte {
	b, _ := json.Marshal(map[string]any{"created": true, "process": runProcessJSON("running")})
	return b
}
func runPageJSON(state string, more bool, cursor string) []byte {
	b, _ := json.Marshal(map[string]any{"process": runProcessJSON(state), "output": map[string]any{"status": "available", "encoding": "base64", "chunks": []LogChunk{{"stdout", "YQ=="}}, "nextCursor": cursor, "hasMore": more, "truncated": false}})
	return b
}
func runAPI(t *testing.T, s *httptest.Server) *Processes {
	t.Helper()
	return streamClient(t, s).Sandboxes("lab").Processes(boxID)
}
func requireRunError(t *testing.T, err error, phase, kind string) *RunError {
	t.Helper()
	var e *RunError
	if !errors.As(err, &e) || e.Phase != phase || e.Kind != kind {
		t.Fatalf("wanted %s/%s, got %T %v", phase, kind, err, err)
	}
	for _, value := range []string{fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
		if strings.Contains(value, "NEVER_RETAIN") {
			t.Fatal("unsafe error")
		}
	}
	b, _ := json.Marshal(e)
	if strings.Contains(string(b), "NEVER_RETAIN") {
		t.Fatal("unsafe error JSON")
	}
	if e.Unwrap() != nil && e.Unwrap() != context.Canceled && e.Unwrap() != context.DeadlineExceeded {
		t.Fatal("raw underlying error retained")
	}
	return e
}

func TestRunSnapshotBeforeDispatch(t *testing.T) {
	seen, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var body any
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method == "POST" {
			_ = json.NewDecoder(r.Body).Decode(&body)
			close(seen)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write(runAckJSON())
			return
		}
		_, _ = w.Write(runPageJSON("exited", false, "done"))
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	input := runStartInput()
	input.Cwd = new("/original")
	input.Terminal = &TerminalSize{80, 24}
	input.TimeoutSeconds = new(60)
	options := &RequestOptions{new(int64(2000))}
	p := runAPI(t, server)
	type answer struct {
		v *RunResult
		e error
	}
	done := make(chan answer, 1)
	go func() { v, e := p.Run(ctx, input, RunLimits{2000, 2, 64}, options); done <- answer{v, e} }()
	// Cleanup unblocks and joins even when a later assertion fails.
	var got answer
	joined := false
	defer func() {
		unblock()
		cancel()
		if !joined {
			got = <-done
		}
	}()
	waitClosed(t, seen)
	input.Argv[0] = "mutated"
	input.Env["SECRET"] = "mutated"
	*input.Cwd = "/mutated"
	input.Terminal.Cols = 1
	*input.TimeoutSeconds = 1
	*options.TransportTimeoutMs = 1
	options.TransportTimeoutMs = nil
	unblock()
	got = <-done
	joined = true
	if got.e != nil || got.v.Reason != "terminal" || calls.Load() != 2 {
		t.Fatal(got.e, got.v, calls.Load())
	}
	want := map[string]any{"requestId": "local-run", "generation": 1, "argv": []string{"literal", "$(never-a-shell)"}, "env": map[string]string{"SECRET": "NEVER_RETAIN"}, "cwd": "/original", "terminal": map[string]int{"cols": 80, "rows": 24}, "timeoutSeconds": 60}
	jsonSame(t, body, want)
	b, _ := json.Marshal(got.v)
	if strings.Contains(string(b), "NEVER_RETAIN") {
		t.Fatal("input/server secret retained")
	}
}

func TestRunNativeDeadlineProvenance(t *testing.T) {
	for _, phase := range []string{"start", "logs"} {
		for _, kind := range []string{"own", "request", "http-client", "caller-deadline", "caller-cancel", "header", "http-error"} {
			t.Run(phase+"/"+kind, func(t *testing.T) {
				var calls atomic.Int32
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var clientTimer *time.Timer
				cancelJoined := make(chan struct{})
				var cancelScheduled bool
				release := make(chan struct{})
				var releaseOnce sync.Once
				unblock := func() { releaseOnce.Do(func() { close(release) }) }
				defer unblock()
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 60001))
					calls.Add(1)
					if phase == "logs" && r.Method == "POST" {
						_, _ = w.Write(runAckJSON())
						return
					}
					if kind == "caller-cancel" {
						clientTimer = time.AfterFunc(20*time.Millisecond, func() { cancel(); close(cancelJoined) })
						cancelScheduled = true
					}
					if kind == "http-error" {
						w.WriteHeader(403)
						_, _ = w.Write([]byte(`{"error":"NEVER_RETAIN"}`))
						return
					}
					if kind != "header" {
						w.WriteHeader(200)
						_, _ = w.Write([]byte(`{"process":`))
						w.(http.Flusher).Flush()
					}
					select {
					case <-r.Context().Done():
					case <-release:
					}
				}))
				defer func() { unblock(); server.Close() }()
				tr := http.DefaultTransport.(*http.Transport).Clone()
				tr.DisableKeepAlives = true
				if kind == "header" {
					tr.ResponseHeaderTimeout = 20 * time.Millisecond
				}
				var connMu sync.Mutex
				connections := []*logDelayedClose{}
				var dialCount atomic.Int32
				tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					c, e := (&net.Dialer{}).DialContext(ctx, network, address)
					if e != nil {
						return nil, e
					}
					n := dialCount.Add(1)
					delay := 150 * time.Millisecond
					if phase == "logs" && n == 1 {
						delay = 0
					}
					owned := &logDelayedClose{Conn: c, joined: make(chan struct{}), delay: delay}
					connMu.Lock()
					connections = append(connections, owned)
					connMu.Unlock()
					return owned, nil
				}
				defer tr.CloseIdleConnections()
				hc := &http.Client{Transport: tr}
				if kind == "http-client" {
					hc.Timeout = 20 * time.Millisecond
				}
				var timeoutCancel context.CancelFunc
				if kind == "caller-deadline" {
					ctx, timeoutCancel = context.WithTimeout(ctx, 20*time.Millisecond)
					defer timeoutCancel()
				}
				c, e := NewClient(Options{Origin: server.URL, Token: "generated-only", HTTPClient: hc})
				if e != nil {
					t.Fatal(e)
				}
				var options *RequestOptions
				if kind == "request" {
					options = &RequestOptions{new(int64(20))}
				}
				start := time.Now()
				value, err := c.Sandboxes("lab").Processes(boxID).Run(ctx, runStartInput(), RunLimits{100, 2, 64}, options)
				cancel()
				tr.CloseIdleConnections()
				unblock()
				server.Close()
				connMu.Lock()
				owned := append([]*logDelayedClose{}, connections...)
				connMu.Unlock()
				for _, connection := range owned {
					waitClosed(t, connection.joined)
				}
				if cancelScheduled {
					if !clientTimer.Stop() {
						waitClosed(t, cancelJoined)
					}
				}
				t.Logf("phase=%s kind=%s elapsed=%s calls=%d connections=%d joined", phase, kind, time.Since(start), calls.Load(), len(owned))
				if kind == "own" && phase == "logs" {
					if err != nil || value == nil || value.Reason != "deadline" || value.Process == nil {
						t.Fatal("own deadline lost", err, value)
					}
				} else {
					expected := "timeout"
					if kind == "caller-cancel" {
						expected = "cancelled"
					}
					if kind == "http-error" {
						expected = "http"
					}
					failure := requireRunError(t, err, phase, expected)
					if (phase == "logs") != (failure.Progress.Process != nil) {
						t.Fatal("ack progress lost")
					}
					if expected == "timeout" && !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal("timeout sentinel lost")
					}
					if expected == "cancelled" && !errors.Is(err, context.Canceled) {
						t.Fatal("cancel sentinel lost")
					}
					if kind == "http-error" && (failure.Status == nil || *failure.Status != 403) {
						t.Fatal("HTTP refusal lost during cleanup")
					}
				}
				expectedCalls := int32(1)
				if phase == "logs" {
					expectedCalls = 2
				}
				if calls.Load() != expectedCalls {
					t.Fatal("hidden request", calls.Load())
				}
			})
		}
	}
}

func TestRunQuietPauseDeadlineAndCancellation(t *testing.T) {
	for _, abort := range []bool{false, true} {
		t.Run(fmt.Sprint(abort), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method == "POST" {
					_, _ = w.Write(runAckJSON())
					return
				}
				_, _ = w.Write(runPageJSON("running", false, "held"))
			}))
			defer server.Close()
			var timer *time.Timer
			joined := make(chan struct{})
			if abort {
				timer = time.AfterFunc(30*time.Millisecond, func() { cancel(); close(joined) })
				defer func() {
					if !timer.Stop() {
						waitClosed(t, joined)
					}
				}()
			}
			started := time.Now()
			v, e := runAPI(t, server).Run(ctx, runStartInput(), RunLimits{60, 10, 64}, nil)
			if abort {
				failure := requireRunError(t, e, "logs", "cancelled")
				if failure.Progress.Output.PagesRead != 1 {
					t.Fatal("partial page lost")
				}
			} else if e != nil || v.Reason != "deadline" || v.Output.PagesRead != 1 {
				t.Fatal(v, e)
			}
			if calls.Load() != 2 || time.Since(started) < 20*time.Millisecond {
				t.Fatal("unpaced reads", calls.Load())
			}
		})
	}
}

func TestRunNewLimitsAndLegacyNumericDialect(t *testing.T) {
	for _, raw := range []string{`{"totalTimeoutMs":1e3,"maxPages":1.0,"maxOutputBytes":2e0}`, `{"totalTimeoutMs":300000,"maxPages":1000,"maxOutputBytes":8388608}`} {
		var l RunLimits
		if e := json.Unmarshal([]byte(raw), &l); e != nil || l.validate() != nil {
			t.Fatal(raw, e, l)
		}
	}
	for _, raw := range []string{`null`, `[]`, `{"totalTimeoutMs":1,"maxPages":1,"maxOutputBytes":null}`, `{"totalTimeoutMs":1,"maxPages":1,"maxOutputBytes":1e1000}`, `{"totalTimeoutMs":1,"maxPages":1,"maxOutputBytes":1,"extra":0}`} {
		l := RunLimits{100, 2, 32}
		if e := json.Unmarshal([]byte(raw), &l); e == nil || l != (RunLimits{100, 2, 32}) {
			t.Fatal("invalid/partial replacement", raw, e, l)
		}
	}
	var input StartInput
	if e := json.Unmarshal([]byte(`{"requestId":"n","generation":1.0,"argv":["x"]}`), &input); e != nil || input.Generation != 1 {
		t.Fatal("legacy whole-number decoding changed", e)
	}
	if e := json.Unmarshal([]byte(`{"requestId":"n","generation":true,"argv":["x"]}`), &input); e == nil {
		t.Fatal("legacy boolean refusal changed")
	}
}

func TestRunLegacyResponsesRemainRawAndPreflight(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"arbitrary":"legacy"}`))
	}))
	defer s.Close()
	p := runAPI(t, s)
	r, e := p.Start(context.Background(), runStartInput(), nil)
	if e != nil || string(r.JSON()) != `{"arbitrary":"legacy"}` {
		t.Fatal("legacy changed", e)
	}
	_, e = p.Run(context.Background(), runStartInput(), RunLimits{100, 1, 64}, nil)
	requireRunError(t, e, "start", "response_invalid")
	before := calls.Load()
	_, e = p.Run(context.Background(), runStartInput(), RunLimits{100, 1, 64}, &RequestOptions{new(int64(0))})
	var local *NotSentError
	if !errors.As(e, &local) || calls.Load() != before {
		t.Fatal("invalid option sent")
	}
	var missing *Processes
	_, e = missing.Run(context.Background(), runStartInput(), RunLimits{100, 1, 64}, nil)
	if !errors.As(e, &local) {
		t.Fatal(e)
	}
}

func TestRunPartialProgressAfterDeadline(t *testing.T) {
	for _, requestTimeout := range []bool{false, true} {
		t.Run(fmt.Sprint(requestTimeout), func(t *testing.T) {
			var calls atomic.Int32
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				n := calls.Add(1)
				if n == 1 {
					_, _ = w.Write(runAckJSON())
					return
				}
				if n == 2 {
					_, _ = w.Write(runPageJSON("running", true, "retained"))
					return
				}
				w.WriteHeader(200)
				_, _ = w.Write([]byte(`{"process":`))
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			defer func() { unblock(); s.Close() }()
			var options *RequestOptions
			if requestTimeout {
				options = &RequestOptions{new(int64(20))}
			}
			value, err := runAPI(t, s).Run(context.Background(), runStartInput(), RunLimits{100, 3, 64}, options)
			var progress RunProgress
			if requestTimeout {
				progress = requireRunError(t, err, "logs", "timeout").Progress
			} else {
				if err != nil || value.Reason != "deadline" {
					t.Fatal(value, err)
				}
				progress = value.RunProgress
			}
			if progress.Output.Cursor == nil || *progress.Output.Cursor != "retained" || progress.Output.PagesRead != 1 || progress.Output.DecodedBytes != 1 || len(progress.Output.Chunks) != 1 || calls.Load() != 3 {
				t.Fatal("partial progress or dispatch bound", progress, calls.Load())
			}
		})
	}
}

func TestRunStickyTruncationAndPageBoundary(t *testing.T) {
	for _, mode := range []string{"sticky", "overflow-truncated", "chunks128", "empty-chunks"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n == 1 {
					_, _ = w.Write(runAckJSON())
					return
				}
				var page map[string]any
				_ = json.Unmarshal(runPageJSON("exited", false, "last"), &page)
				out := page["output"].(map[string]any)
				if mode == "sticky" && n == 2 {
					out["truncated"] = true
					out["hasMore"] = true
					out["nextCursor"] = "first"
					page["process"].(map[string]any)["state"] = "running"
				}
				if mode == "overflow-truncated" {
					out["truncated"] = true
					out["chunks"] = []LogChunk{{"stdout", "YWI="}}
				}
				if mode == "chunks128" {
					chunks := make([]LogChunk, 128)
					for i := range chunks {
						chunks[i] = LogChunk{"stdout", "YQ=="}
					}
					out["chunks"] = chunks
				}
				if mode == "empty-chunks" {
					out["chunks"] = []LogChunk{{"stdout", ""}, {"stderr", "YQ=="}}
				}
				_ = json.NewEncoder(w).Encode(page)
			}))
			defer s.Close()
			budget := 128
			if mode == "overflow-truncated" {
				budget = 1
			}
			value, err := runAPI(t, s).Run(context.Background(), runStartInput(), RunLimits{1000, 3, budget}, nil)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "sticky":
				if value.Reason != "terminal" || value.Output.Complete || !value.Output.Truncated || value.Output.PagesRead != 2 || value.Output.DecodedBytes != 2 {
					t.Fatal(value)
				}
			case "overflow-truncated":
				if value.Reason != "output_limit" || value.Output.Complete || !value.Output.Truncated || value.Output.PagesRead != 1 || value.Output.Cursor != nil || len(value.Output.Chunks) != 0 {
					t.Fatal(value)
				}
			case "chunks128":
				if value.Reason != "terminal" || !value.Output.Complete || len(value.Output.Chunks) != 128 || value.Output.DecodedBytes != 128 {
					t.Fatal(value)
				}
			case "empty-chunks":
				if value.Reason != "terminal" || len(value.Output.Chunks) != 1 || value.Output.DecodedBytes != 1 {
					t.Fatal(value)
				}
			}
		})
	}
}

func TestRunProcessProjectionMissingNullableAndMalformedJSON(t *testing.T) {
	for _, mode := range []string{"missing-exit", "missing-signal", "fraction-exit", "unsafe-signal", "upper-id", "bad-json", "invalid-utf8", "null-leader"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				p := runProcessJSON("running")
				switch mode {
				case "missing-exit":
					delete(p, "exitCode")
				case "missing-signal":
					delete(p, "signal")
				case "fraction-exit":
					p["exitCode"] = 1.5
				case "unsafe-signal":
					p["signal"] = float64(1 << 53)
				case "upper-id":
					p["id"] = strings.ToUpper(processID)
				case "null-leader":
					p["leaderTerminationConfirmed"] = nil
				case "bad-json":
					_, _ = w.Write([]byte(`{"process":`))
					return
				case "invalid-utf8":
					_, _ = w.Write([]byte{'{', '"', 'x', '"', ':', '"', 255, '"', '}'})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"created": true, "process": p})
			}))
			defer s.Close()
			_, err := runAPI(t, s).Run(context.Background(), runStartInput(), RunLimits{1000, 2, 64}, nil)
			e := requireRunError(t, err, "start", "response_invalid")
			if e.Progress.Process != nil || e.Progress.Created != nil || calls.Load() != 1 {
				t.Fatal("invalid ACK correlated", e)
			}
		})
	}
}
