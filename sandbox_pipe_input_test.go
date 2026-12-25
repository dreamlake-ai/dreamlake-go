package dreamlake_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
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

	"github.com/dreamlake-ai/dreamlake-go"
)

const pipeInputHash = "2e962a105722598de167dc2c63c1ccfc58ab2dd26679bb75a472c32b7d6eff69"
const pipeSandbox = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const pipeProcess = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestPipeInputMethodsAvailable(t *testing.T) {
	for _, name := range []string{"WriteStdin", "CloseStdin"} {
		t.Run(name, func(t *testing.T) {
			if _, ok := reflect.TypeOf((*dreamlake.Processes)(nil)).MethodByName(name); !ok {
				t.Fatal("public method absent: " + name)
			}
		})
	}
}

type pipeInputRequest struct {
	Method, Path string
	Body         json.RawMessage
}
type pipeInputCase struct {
	Name, Method, SandboxID, ProcessID, Cancel string
	Input, Options                             json.RawMessage
	Server                                     *struct {
		Mode   string
		Status int
		Body   json.RawMessage
	}
	Expect struct {
		Requests      int
		Request       *pipeInputRequest
		DecodedSHA256 *string
		Outcome       struct {
			Kind   string
			JSON   json.RawMessage
			Status int
			Code   string
		}
	}
}

func pipeInputCorpus(t *testing.T) (string, []pipeInputCase) {
	t.Helper()
	data, err := os.ReadFile("testdata/sandbox-pipe-input-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != pipeInputHash {
		t.Fatal("portable corpus bytes changed")
	}
	var corpus struct {
		SchemaVersion       int
		Contract, Namespace string
		Cases               []pipeInputCase
	}
	if err := json.Unmarshal(data, &corpus); err != nil {
		t.Fatal(err)
	}
	if corpus.SchemaVersion != 1 || corpus.Contract != "sandbox-pipe-input-v1" || len(corpus.Cases) != 84 {
		t.Fatal("wrong corpus contract/cardinality")
	}
	return corpus.Namespace, corpus.Cases
}
func pipeInputClient(t *testing.T, origin string, hc *http.Client) *dreamlake.Client {
	t.Helper()
	if hc == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		t.Cleanup(transport.CloseIdleConnections)
		hc = &http.Client{Transport: transport}
	}
	c, err := dreamlake.NewClient(dreamlake.Options{Origin: origin, Token: "fixture-only", HTTPClient: hc})
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func pipeInputJSONEqual(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}
func pipeInputSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("fixture did not join")
	}
}
func callPipeInput(ctx context.Context, p *dreamlake.Processes, method, id string, raw json.RawMessage, options *dreamlake.RequestOptions) (*dreamlake.Response[dreamlake.PipeResult], error) {
	if method == "writeStdin" {
		var input dreamlake.PipeWriteInput
		if err := json.Unmarshal(raw, &input); err != nil {
			return nil, err
		}
		return p.WriteStdin(ctx, id, input, options)
	}
	var input dreamlake.PipeCloseInput
	if err := json.Unmarshal(raw, &input); err != nil {
		return nil, err
	}
	return p.CloseStdin(ctx, id, input, options)
}
func TestPipeInputPortableCorpus(t *testing.T) {
	namespace, cases := pipeInputCorpus(t)
	var traces []any
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			var calls atomic.Int32
			records := make(chan pipeInputRequest, 2)
			joined := make(chan struct{}, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				defer func() { joined <- struct{}{} }()
				count := calls.Add(1)
				if count > 1 {
					t.Error("unexpected resend")
					w.WriteHeader(500)
					return
				}
				body, err := io.ReadAll(io.LimitReader(req.Body, 40_001))
				if err != nil || len(body) > 40_000 {
					t.Error("request body read/bound")
					return
				}
				records <- pipeInputRequest{Method: req.Method, Path: req.URL.RequestURI(), Body: body}
				if req.Header.Get("Authorization") != "Bearer fixture-only" || req.Header.Get("Content-Type") != "application/json" {
					t.Error("request headers")
				}
				if tc.Server == nil {
					t.Error("invalid input reached HTTP")
					w.WriteHeader(500)
					return
				}
				switch tc.Server.Mode {
				case "json":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.Server.Status)
					_, _ = w.Write(tc.Server.Body)
				case "lost":
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					_ = conn.Close()
				case "hold":
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"operation":`))
					w.(http.Flusher).Flush()
					if tc.Cancel == "after_body" {
						cancel()
					}
					select {
					case <-req.Context().Done():
					case <-time.After(2 * time.Second):
						t.Error("held body did not observe local cancellation")
					}
				default:
					t.Error("unknown fixture mode")
				}
			}))
			defer server.Close()
			defer server.CloseClientConnections()
			client := pipeInputClient(t, server.URL, nil)
			if tc.Cancel == "before" {
				cancel()
			}
			var options dreamlake.RequestOptions
			err := json.Unmarshal(tc.Options, &options)
			var result *dreamlake.Response[dreamlake.PipeResult]
			if err == nil {
				result, err = callPipeInput(ctx, client.Sandboxes(namespace).Processes(tc.SandboxID), tc.Method, tc.ProcessID, tc.Input, &options)
			}
			var actual any
			if tc.Expect.Requests == 1 {
				pipeInputSignal(t, joined)
				select {
				case rec := <-records:
					if tc.Expect.Request == nil || rec.Method != tc.Expect.Request.Method || rec.Path != tc.Expect.Request.Path || !pipeInputJSONEqual(rec.Body, tc.Expect.Request.Body) {
						t.Fatalf("request mismatch: %s %s %s", rec.Method, rec.Path, rec.Body)
					}
					if tc.Expect.DecodedSHA256 != nil {
						var sent struct{ DataBase64 string }
						_ = json.Unmarshal(rec.Body, &sent)
						raw, e := base64.StdEncoding.DecodeString(sent.DataBase64)
						if e != nil {
							t.Fatal(e)
						}
						sum := sha256.Sum256(raw)
						if hex.EncodeToString(sum[:]) != *tc.Expect.DecodedSHA256 {
							t.Fatal("raw byte identity")
						}
					}
					actual = rec
				default:
					t.Fatal("missing request")
				}
			}
			if int(calls.Load()) != tc.Expect.Requests {
				t.Fatalf("requests %d want %d", calls.Load(), tc.Expect.Requests)
			}
			outcome := tc.Expect.Outcome.Kind
			switch outcome {
			case "return":
				if err != nil || result == nil {
					t.Fatalf("return: %v", err)
				}
				if !bytes.Equal(result.JSON(), tc.Server.Body) || !pipeInputJSONEqual(result.JSON(), tc.Expect.Outcome.JSON) {
					t.Fatal("response changed")
				}
				decoded, e := result.Decode()
				if tc.Name == "writeStdin-generation-integral-decimal" || tc.Name == "closeStdin-generation-integral-decimal" {
					// Raw success is preserved; the existing optional int64 view rejects 1.0.
					if !errors.Is(e, dreamlake.ErrUnexpectedShape) {
						t.Fatalf("whole-float typed dialect: %v", e)
					}
					outcome = "return_raw_typed_shape_error"
				} else if e != nil || decoded.Operation.Status != "accepted" {
					t.Fatalf("typed ACK: %v", e)
				}
			case "not_sent":
				var ns *dreamlake.NotSentError
				if !errors.As(err, &ns) {
					t.Fatalf("not sent: %T %v", err, err)
				}
			case "http":
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) || he.Status != tc.Expect.Outcome.Status || he.Code != tc.Expect.Outcome.Code {
					t.Fatalf("HTTP: %v", err)
				}
			case "transport":
				var unknown *dreamlake.OutcomeUnknownError
				if !errors.As(err, &unknown) {
					t.Fatalf("lost: %T %v", err, err)
				}
			case "aborted":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
				if tc.Cancel == "before" {
					var ns *dreamlake.NotSentError
					if !errors.As(err, &ns) {
						t.Fatalf("pre-cancel must be NotSent: %v", err)
					}
					outcome = "not_sent_canceled"
				} else {
					var unknown *dreamlake.OutcomeUnknownError
					if !errors.As(err, &unknown) {
						t.Fatalf("post-dispatch cancel: %v", err)
					}
					outcome = "unknown_canceled"
				}
			case "timeout":
				var unknown *dreamlake.OutcomeUnknownError
				if !errors.As(err, &unknown) || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("deadline: %v", err)
				}
				outcome = "unknown_deadline"
			default:
				t.Fatal("unknown expected outcome")
			}
			traces = append(traces, map[string]any{"case": tc.Name, "request": actual, "requests": calls.Load(), "goOutcome": outcome, "joined": true})
		})
	}
	if path := os.Getenv("DREAMLAKE_PIPE_INPUT_EVIDENCE"); path != "" {
		data, err := json.MarshalIndent(map[string]any{"corpusSHA256": pipeInputHash, "cases": traces}, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(data, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPipeInputNativeZeroValuesAndAtomicDecode(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); _, _ = w.Write([]byte(`{}`)) }))
	defer server.Close()
	p := pipeInputClient(t, server.URL, nil).Sandboxes("fixture").Processes(pipeSandbox)
	for _, method := range []string{"writeStdin", "closeStdin"} {
		t.Run(method, func(t *testing.T) {
			for _, raw := range []string{`null`, `[]`, `"input"`, `{"generation":null}`, `{"generation":true}`, `{"generation":"1"}`, `{"generation":1.5}`, `{"generation":9007199254740992}`, `{"operationId":null}`, `{"extra":true}`, `{"operationId":"\ud800"}`} {
				beforeW := dreamlake.PipeWriteInput{Generation: 8, OperationID: "held", DataBase64: "AA=="}
				w := beforeW
				beforeC := dreamlake.PipeCloseInput{Generation: 8, OperationID: "held"}
				c := beforeC
				var err error
				if method == "writeStdin" {
					err = json.Unmarshal([]byte(raw), &w)
					if w != beforeW {
						t.Fatal("write partially replaced")
					}
				} else {
					err = json.Unmarshal([]byte(raw), &c)
					if c != beforeC {
						t.Fatal("close partially replaced")
					}
				}
				var ns *dreamlake.NotSentError
				if !errors.As(err, &ns) {
					t.Fatalf("decoder must refuse %s: %v", raw, err)
				}
			}
			var err error
			if method == "writeStdin" {
				_, err = p.WriteStdin(t.Context(), pipeProcess, dreamlake.PipeWriteInput{}, nil)
			} else {
				_, err = p.CloseStdin(t.Context(), pipeProcess, dreamlake.PipeCloseInput{}, nil)
			}
			var ns *dreamlake.NotSentError
			if !errors.As(err, &ns) {
				t.Fatalf("zero value: %v", err)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatal("invalid native value dispatched")
	}
}

func TestPipeInputErrorCodesAndResponseDialect(t *testing.T) {
	codes := []string{"sandbox_process_not_pipe", "sandbox_stdin_operation_conflict", "sandbox_stdin_operation_limit", "sandbox_stdin_input_unavailable", "sandbox_stdin_host_record_missing", "sandbox_stdin_refused", "sandbox_stdin_outcome_unknown", "sandbox_stdin_target_unavailable"}
	for _, method := range []string{"writeStdin", "closeStdin"} {
		for _, code := range codes {
			t.Run(method+"/"+code, func(t *testing.T) {
				var calls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					_, _ = io.Copy(io.Discard, r.Body)
					w.WriteHeader(503)
					_, _ = fmt.Fprintf(w, `{"error":%q,"retryable":true,"message":"private response"}`, code)
				}))
				defer server.Close()
				p := pipeInputClient(t, server.URL, nil).Sandboxes("fixture").Processes(pipeSandbox)
				raw := `{"generation":1,"operationId":"A"}`
				if method == "writeStdin" {
					raw = `{"generation":1,"operationId":"A","dataBase64":"BA=="}`
				}
				_, err := callPipeInput(t.Context(), p, method, pipeProcess, []byte(raw), nil)
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) || he.Status != 503 || he.Code != code {
					t.Fatalf("fixed code lost: %v", err)
				}
				if strings.Contains(err.Error(), "private") || errors.Unwrap(err) != nil || calls.Load() != 1 {
					t.Fatal("redaction/no-retry contract")
				}
			})
		}
	}
	for _, tc := range []struct {
		name       string
		status     int
		body, code string
	}{
		{"unknown-code", 503, `{"error":"private_secret_CODE"}`, "request_failed"},
		{"nested-error", 409, `{"error":{"code":"sandbox_stdin_operation_conflict","message":"private"}}`, "request_failed"},
		{"inherited-403", 403, `{"error":"sandbox_access_denied"}`, "request_failed"},
		{"malformed-success", 200, `not JSON private`, "invalid_response"},
		{"nonobject-success", 200, `[]`, "invalid_response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			_, err := pipeInputClient(t, server.URL, nil).Sandboxes("fixture").Processes(pipeSandbox).CloseStdin(t.Context(), pipeProcess, dreamlake.PipeCloseInput{Generation: 1, OperationID: "EOF"}, nil)
			var he *dreamlake.HTTPError
			if !errors.As(err, &he) || he.Status != tc.status || he.Code != tc.code {
				t.Fatalf("dialect: %v", err)
			}
			if strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), server.URL) {
				t.Fatal("private response leaked")
			}
		})
	}
}

func TestPipeInputResponseBytesAndTypedView(t *testing.T) {
	for _, body := range []string{` {"unknown":true} `, `{"operation":{"id":"server-id","status":"accepted"}}`, `{"operation":{"status":123}}`} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			response, err := pipeInputClient(t, server.URL, nil).Sandboxes("fixture").Processes(pipeSandbox).CloseStdin(t.Context(), pipeProcess, dreamlake.PipeCloseInput{Generation: 1, OperationID: "EOF"}, nil)
			if err != nil || string(response.JSON()) != body {
				t.Fatalf("raw response changed: %v", err)
			}
			view, err := response.Decode()
			if strings.Contains(body, "123") {
				if !errors.Is(err, dreamlake.ErrUnexpectedShape) {
					t.Fatal("malformed typed view")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(body, "server-id") && view.Operation.ID != "server-id" {
				t.Fatal("server identity rewritten")
			}
			raw := response.JSON()
			raw[0] = 'x'
			if string(response.JSON()) != body {
				t.Fatal("response JSON not copied")
			}
		})
	}
}

// pipeInputAckFixture owns the blocked writer and the sequential write/EOF client.
// Cleanup is registered before the client can reach the server.
type pipeInputAckFixture struct {
	ctx                                  context.Context
	cancel                               context.CancelFunc
	entered, release, done, serverJoined chan struct{}
	records                              chan pipeInputRequest
	errs                                 chan error
	server                               *httptest.Server
	processes                            *dreamlake.Processes
	input                                dreamlake.PipeWriteInput
	releaseOnce, cleanupOnce             sync.Once
	beforeServerJoin                     func()
}

func (f *pipeInputAckFixture) releaseGate() { f.releaseOnce.Do(func() { close(f.release) }) }

func (f *pipeInputAckFixture) cleanup() {
	f.cleanupOnce.Do(func() {
		// Cancel before releasing the ACK so an abandoned write cannot advance to EOF.
		f.cancel()
		f.releaseGate()
		f.server.CloseClientConnections()
		<-f.done
		if f.beforeServerJoin != nil {
			f.beforeServerJoin()
		}
		f.server.Close()
		close(f.serverJoined)
	})
}

func newPipeInputAckFixture(t *testing.T) *pipeInputAckFixture {
	t.Helper()
	// Deliberately owned independently: cleanup must cancel even before the test context ends.
	ctx, cancel := context.WithCancel(context.Background())
	f := &pipeInputAckFixture{ctx: ctx, cancel: cancel, entered: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{}), serverJoined: make(chan struct{}), records: make(chan pipeInputRequest, 3), errs: make(chan error, 1), input: dreamlake.PipeWriteInput{Generation: 1, OperationID: "one", DataBase64: "AA=="}}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.records <- pipeInputRequest{Method: r.Method, Path: r.URL.Path, Body: b}
		if strings.HasSuffix(r.URL.Path, "/write") {
			select {
			case <-f.entered:
			default:
				close(f.entered)
				<-f.release
			}
		}
		_, _ = w.Write([]byte(`{"operation":{"id":"fixture","status":"accepted"}}`))
	}))
	t.Cleanup(f.cleanup)
	f.processes = pipeInputClient(t, f.server.URL, nil).Sandboxes("fixture").Processes(pipeSandbox)
	go func() {
		defer close(f.done)
		if _, err := f.processes.WriteStdin(ctx, pipeProcess, f.input, nil); err != nil {
			f.errs <- err
			return
		}
		_, err := f.processes.CloseStdin(ctx, pipeProcess, dreamlake.PipeCloseInput{Generation: 1, OperationID: "eof"}, nil)
		f.errs <- err
	}()
	return f
}

func TestPipeInputWriteAcknowledgementBeforeEOFAndExplicitRepeat(t *testing.T) {
	f := newPipeInputAckFixture(t)
	pipeInputSignal(t, f.entered)
	first := <-f.records
	if !strings.HasSuffix(first.Path, "/stdin/write") {
		t.Error("wrong first operation")
	}
	select {
	case <-f.records:
		t.Error("EOF before ACK")
	default:
	}
	f.releaseGate()
	pipeInputSignal(t, f.done)
	if err := <-f.errs; err != nil {
		t.Fatal(err)
	}
	second := <-f.records
	if !strings.HasSuffix(second.Path, "/stdin/close") {
		t.Fatal("wrong second operation")
	}
	if _, err := f.processes.WriteStdin(f.ctx, pipeProcess, f.input, nil); err != nil {
		t.Fatal(err)
	}
	repeated := <-f.records
	if !bytes.Equal(repeated.Body, first.Body) || repeated.Path != first.Path {
		t.Fatal("caller-owned exact repeat changed")
	}
	select {
	case <-f.records:
		t.Fatal("extra operation")
	default:
	}
}

// The abandoned branch returns while the real HTTP writer is held, without
// acknowledging input. The cleanup probe checks ordering and rescues a broken
// implementation after recording failure, so the RED cannot orphan a handler.
func TestPipeInputAbandonedWriterCleanup(t *testing.T) {
	var f *pipeInputAckFixture
	t.Run("return-before-ack", func(t *testing.T) {
		f = newPipeInputAckFixture(t)
		f.beforeServerJoin = func() {
			select {
			case <-f.ctx.Done():
			default:
				t.Error("owned request not cancelled before server join")
			}
			select {
			case <-f.release:
			default:
				t.Error("writer gate not released before server join")
			}
			// Idempotent emergency cleanup keeps this regression safe even when RED.
			f.cancel()
			f.releaseGate()
			f.server.CloseClientConnections()
		}
		pipeInputSignal(t, f.entered)
		select {
		case <-f.release:
			t.Fatal("fixture writer was not held")
		default:
		}
		return // Deliberate abandonment exercises the registered failure cleanup.
	})
	for name, ch := range map[string]<-chan struct{}{"client": f.done, "server": f.serverJoined} {
		select {
		case <-ch:
		default:
			t.Errorf("%s not joined on return", name)
		}
	}
	f.cleanup() // cleanup and gate release are safe to repeat.
	f.releaseGate()
	if err := <-f.errs; !errors.Is(err, context.Canceled) {
		t.Fatalf("owned cancellation not retained: %v", err)
	}
	if len(f.records) != 1 {
		t.Fatalf("abandonment sent %d requests, want only write", len(f.records))
	}
	if record := <-f.records; !strings.HasSuffix(record.Path, "/stdin/write") {
		t.Fatal("unexpected EOF after abandonment")
	}
}

func TestPipeInputHTTP2RefusedStreamDoesNotReplay(t *testing.T) {
	cases := map[string]func(context.Context, *dreamlake.Sandboxes, *dreamlake.RequestOptions) error{
		"WriteStdin": func(ctx context.Context, s *dreamlake.Sandboxes, o *dreamlake.RequestOptions) error {
			_, err := s.Processes(pipeSandbox).WriteStdin(ctx, pipeProcess, dreamlake.PipeWriteInput{Generation: 1, OperationID: "write", DataBase64: "AA=="}, o)
			return err
		},
		"CloseStdin": func(ctx context.Context, s *dreamlake.Sandboxes, o *dreamlake.RequestOptions) error {
			_, err := s.Processes(pipeSandbox).CloseStdin(ctx, pipeProcess, dreamlake.PipeCloseInput{Generation: 1, OperationID: "close"}, o)
			return err
		},
		"GET-control": func(ctx context.Context, s *dreamlake.Sandboxes, o *dreamlake.RequestOptions) error {
			_, err := s.Capabilities(ctx, o)
			return err
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			certServer := httptest.NewTLSServer(http.NotFoundHandler())
			certificate := certServer.TLS.Certificates[0]
			transport := certServer.Client().Transport.(*http.Transport).Clone()
			transport.ForceAttemptHTTP2 = true
			certServer.Close()
			defer transport.CloseIdleConnections()
			raw, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			listener := tls.NewListener(raw, &tls.Config{Certificates: []tls.Certificate{certificate}, NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS12})
			var seen atomic.Int64
			var connections sync.Map
			var workers sync.WaitGroup
			workers.Add(1)
			go func() {
				defer workers.Done()
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					connections.Store(conn, true)
					workers.Add(1)
					go func() {
						defer workers.Done()
						defer conn.Close()
						defer connections.Delete(conn)
						conn.SetDeadline(time.Now().Add(5 * time.Second))
						preface := make([]byte, 24)
						if _, err := io.ReadFull(conn, preface); err != nil {
							return
						}
						if string(preface) != "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" {
							return
						}
						frame := func(kind, flags byte, stream uint32, data []byte) error {
							header := make([]byte, 9)
							header[0] = byte(len(data) >> 16)
							header[1] = byte(len(data) >> 8)
							header[2] = byte(len(data))
							header[3] = kind
							header[4] = flags
							binary.BigEndian.PutUint32(header[5:], stream)
							if _, err := conn.Write(header); err != nil {
								return err
							}
							_, err := conn.Write(data)
							return err
						}
						if frame(4, 0, 0, nil) != nil {
							return
						}
						for {
							header := make([]byte, 9)
							if _, err := io.ReadFull(conn, header); err != nil {
								return
							}
							size := int(header[0])<<16 | int(header[1])<<8 | int(header[2])
							if size > 1<<20 {
								return
							}
							body := make([]byte, size)
							if _, err := io.ReadFull(conn, body); err != nil {
								return
							}
							stream := binary.BigEndian.Uint32(header[5:]) & 0x7fffffff
							if header[3] == 4 && header[4]&1 == 0 {
								if frame(4, 1, 0, nil) != nil {
									return
								}
							}
							if header[3] != 1 {
								continue
							}
							if seen.Add(1) == 1 {
								if frame(3, 0, stream, []byte{0, 0, 0, 7}) != nil {
									return
								}
								continue
							}
							// HPACK static table index8 is :status200; END_HEADERS then END_STREAM.
							if frame(1, 4, stream, []byte{0x88}) != nil {
								return
							}
							if frame(0, 1, stream, []byte("{}")) != nil {
								return
							}
						}
					}()
				}
			}()
			t.Cleanup(func() {
				listener.Close()
				connections.Range(func(k, v any) bool { k.(net.Conn).Close(); return true })
				workers.Wait()
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err = mutate(ctx, pipeInputClient(t, "https://"+raw.Addr().String(), &http.Client{Transport: transport}).Sandboxes("fixture"), nil)
			if name == "GET-control" {
				if seen.Load() != 2 || err != nil {
					t.Fatalf("GET retry control: %d attempts, %v", seen.Load(), err)
				}
			} else {
				if seen.Load() != 1 {
					t.Fatalf("mutation sent %d times after REFUSED_STREAM; err=%v", seen.Load(), err)
				}
				var unknown *dreamlake.OutcomeUnknownError
				if !errors.As(err, &unknown) {
					t.Fatalf("expected unknown: %v", err)
				}
			}
		})
	}
}

func TestPipeInputCallerDeadlineJoinsHeldResponse(t *testing.T) {
	for _, method := range []string{"writeStdin", "closeStdin"} {
		t.Run(method, func(t *testing.T) {
			var calls atomic.Int32
			joined := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(joined)
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(200)
				_, _ = w.Write([]byte(`{"held":`))
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
					t.Error("request not cancelled")
				}
			}))
			defer server.Close()
			p := pipeInputClient(t, server.URL, nil).Sandboxes("fixture").Processes(pipeSandbox)
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			raw := json.RawMessage(`{"generation":1,"operationId":"held"}`)
			if method == "writeStdin" {
				raw = json.RawMessage(`{"generation":1,"operationId":"held","dataBase64":"AA=="}`)
			}
			_, err := callPipeInput(ctx, p, method, pipeProcess, raw, &dreamlake.RequestOptions{TransportTimeoutMs: new(int64(1000))})
			var unknown *dreamlake.OutcomeUnknownError
			if !errors.As(err, &unknown) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("caller deadline: %v", err)
			}
			pipeInputSignal(t, joined)
			if calls.Load() != 1 {
				t.Fatalf("calls: %d", calls.Load())
			}
		})
	}
}
