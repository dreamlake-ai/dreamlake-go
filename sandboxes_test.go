package dreamlake

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const token = "test-token-51d0"

var (
	boxID     = strings.Repeat("5a1c", 16)
	processID = strings.Repeat("b3d4", 16)
	target    = Target{Adapter: "nymph-host", HostID: strings.Repeat("c6e1", 6), EnrollmentID: strings.Repeat("d2b9", 6)}
	create    = CreateInput{RequestID: "create-1", Target: target, Mode: "host-workspace", Cwd: "/work"}
	start     = StartInput{RequestID: "start-1", Generation: 1, Argv: []string{"npm", "test"}}
	write     = TerminalWriteInput{Generation: 1, OperationID: "write-1", DataBase64: "bHMK"}
	resize    = TerminalResizeInput{Generation: 1, OperationID: "resize-1", Cols: 160, Rows: 50}
)

func connect(t *testing.T, origin string, borrowed *http.Client) *Sandboxes {
	t.Helper()
	client, err := NewClient(Options{Origin: origin, Token: token, HTTPClient: borrowed})
	if err != nil {
		t.Fatal(err)
	}
	return client.Sandboxes("lab")
}

func serve(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func failure[T any](_ *Response[T], err error) error { return err }

// mutations are the seven operations that must never be sent twice.
var mutations = map[string]func(context.Context, *Sandboxes, *RequestOptions) error{
	"create": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Create(ctx, create, o))
	},
	"stop": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Stop(ctx, boxID, o))
	},
	"delete": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Delete(ctx, boxID, o))
	},
	"start": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Processes(boxID).Start(ctx, start, o))
	},
	"cancel": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Processes(boxID).Cancel(ctx, processID, o))
	},
	"write terminal": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Processes(boxID).WriteTerminal(ctx, processID, write, o))
	},
	"resize terminal": func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Processes(boxID).ResizeTerminal(ctx, processID, resize, o))
	},
}

func wantUnknown(t *testing.T, err, cause error) {
	t.Helper()
	var unknown *OutcomeUnknownError
	if !errors.As(err, &unknown) || errors.Unwrap(err) != cause {
		t.Fatalf("got %T %v, want an unknown outcome caused by %v", err, err, cause)
	}
}

func wantHTTP(t *testing.T, err error, status int, code string) {
	t.Helper()
	var failed *HTTPError
	if !errors.As(err, &failed) || failed.Status != status || failed.Code != code {
		t.Fatalf("got %T %v, want (%d) %s", err, err, status, code)
	}
}

func wantRefused(t *testing.T, err error, field string) {
	t.Helper()
	var refused *NotSentError
	if !errors.As(err, &refused) || !strings.Contains(err.Error(), field) {
		t.Fatalf("got %T %v, want a refusal that names %s", err, err, field)
	}
}

// A server that drops a reused connection after reading a request makes
// net/http replay whatever it considers replayable. The GET control shows that
// the fixture provokes this.
func TestReusedConnectionLossSendsMutationOnce(t *testing.T) {
	run := func(t *testing.T, send func(*Sandboxes) error) (seen int64, reused bool, err error) {
		var count atomic.Int64
		var first, second atomic.Value // remote addresses
		server := serve(t, func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if strings.HasSuffix(r.URL.Path, "/capabilities") {
				first.Store(r.RemoteAddr)
				io.WriteString(w, `{}`)
				return
			}
			if count.Add(1) > 1 {
				io.WriteString(w, `{}`)
				return
			}
			second.Store(r.RemoteAddr)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
		})
		boxes := connect(t, server.URL, server.Client())
		if _, err := boxes.Capabilities(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		err = send(boxes)
		time.Sleep(20 * time.Millisecond) // a late replay would show here
		return count.Load(), first.Load() == second.Load(), err
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			seen, reused, err := run(t, func(s *Sandboxes) error { return mutate(t.Context(), s, nil) })
			if seen != 1 || !reused {
				t.Fatalf("sent %d times, connection reused: %v", seen, reused)
			}
			wantUnknown(t, err, nil)
		})
	}
	t.Run("control: net/http replays a GET", func(t *testing.T) {
		seen, reused, err := run(t, func(s *Sandboxes) error { return failure(s.Get(t.Context(), boxID, nil)) })
		if seen != 2 || !reused || err != nil {
			t.Fatalf("sent %d times, connection reused: %v, %v", seen, reused, err)
		}
	})
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var followed atomic.Int64
	other := serve(t, func(http.ResponseWriter, *http.Request) { followed.Add(1) })
	for _, status := range []int{301, 302, 303, 307, 308} {
		for name, mutate := range mutations {
			t.Run(fmt.Sprint(status, " ", name), func(t *testing.T) {
				var seen atomic.Int64
				server := serve(t, func(w http.ResponseWriter, r *http.Request) {
					seen.Add(1)
					http.SetCookie(w, &http.Cookie{Name: "a", Value: "b", Path: "/"})
					w.Header().Set("Location", other.URL+"/elsewhere")
					w.WriteHeader(status)
				})
				borrowed := server.Client()
				borrowed.CheckRedirect = func(*http.Request, []*http.Request) error {
					t.Error("the borrowed redirect policy was used")
					return nil
				}
				jar, _ := cookiejar.New(nil)
				borrowed.Jar = jar
				wantHTTP(t, mutate(t.Context(), connect(t, server.URL, borrowed), nil), status, "request_failed")
				if seen.Load() != 1 || followed.Load() != 0 {
					t.Fatalf("sent %d, followed %d", seen.Load(), followed.Load())
				}
				if borrowed.Jar != jar || borrowed.CheckRedirect == nil || len(jar.Cookies(httptest.NewRequest("GET", server.URL, nil).URL)) != 0 {
					t.Fatal("the borrowed client was changed")
				}
			})
		}
	}
}

func TestCancelAndTimeoutsEndOneRequest(t *testing.T) {
	short := int64(30)
	ends := map[string]struct {
		cause error
		run   func(t *testing.T, server *httptest.Server, arrived <-chan struct{}, mutate func(context.Context, *Sandboxes, *RequestOptions) error) error
	}{
		"caller cancel": {context.Canceled, func(t *testing.T, server *httptest.Server, arrived <-chan struct{}, mutate func(context.Context, *Sandboxes, *RequestOptions) error) error {
			ctx, cancel := context.WithCancel(t.Context())
			go func() { <-arrived; cancel() }()
			return mutate(ctx, connect(t, server.URL, server.Client()), nil)
		}},
		"caller deadline": {context.DeadlineExceeded, func(t *testing.T, server *httptest.Server, _ <-chan struct{}, mutate func(context.Context, *Sandboxes, *RequestOptions) error) error {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			defer cancel()
			return mutate(ctx, connect(t, server.URL, server.Client()), nil)
		}},
		"transport timeout": {context.DeadlineExceeded, func(t *testing.T, server *httptest.Server, _ <-chan struct{}, mutate func(context.Context, *Sandboxes, *RequestOptions) error) error {
			return mutate(t.Context(), connect(t, server.URL, server.Client()), &RequestOptions{TransportTimeoutMs: &short})
		}},
		"borrowed client timeout": {context.DeadlineExceeded, func(t *testing.T, server *httptest.Server, _ <-chan struct{}, mutate func(context.Context, *Sandboxes, *RequestOptions) error) error {
			borrowed := *server.Client()
			borrowed.Timeout = 30 * time.Millisecond
			return mutate(t.Context(), connect(t, server.URL, &borrowed), nil)
		}},
	}
	for endName, end := range ends {
		for name, mutate := range mutations {
			for _, partial := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/partial reply %v", endName, name, partial), func(t *testing.T) {
					var seen atomic.Int64
					arrived, released := make(chan struct{}, 1), make(chan struct{}, 1)
					server := serve(t, func(w http.ResponseWriter, r *http.Request) {
						seen.Add(1)
						io.Copy(io.Discard, r.Body)
						if partial {
							io.WriteString(w, `{"sandbox":`)
							w.(http.Flusher).Flush()
						}
						arrived <- struct{}{}
						select {
						case <-r.Context().Done():
							released <- struct{}{}
						case <-time.After(5 * time.Second):
						}
					})
					wantUnknown(t, end.run(t, server, arrived, mutate), end.cause)
					select {
					case <-released:
					case <-time.After(5 * time.Second):
						t.Fatal("the server never saw the request end")
					}
					if seen.Load() != 1 {
						t.Fatalf("sent %d requests", seen.Load())
					}
				})
			}
		}
	}
}

func TestDoneContextIsNotSent(t *testing.T) {
	server := serve(t, func(http.ResponseWriter, *http.Request) { t.Error("a request was sent") })
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	for ctx, cause := range map[context.Context]error{canceled: context.Canceled, expired: context.DeadlineExceeded} {
		for _, mutate := range mutations {
			err := mutate(ctx, connect(t, server.URL, server.Client()), nil)
			wantRefused(t, err, "context")
			if !errors.Is(err, cause) {
				t.Fatalf("got %v, want %v", err, cause)
			}
		}
	}
}

func TestReplies(t *testing.T) {
	const secret = "fixture-secret-7c1e"
	fill := func(size int) string {
		body := `{"error":"sandbox_unavailable","x":""}`
		return strings.Replace(body, `""`, `"`+strings.Repeat("x", size-len(body))+`"`, 1)
	}
	for name, test := range map[string]struct {
		status int
		body   string
		code   string // empty for success
	}{
		"empty object":                 {200, `{}`, ""},
		"unexpected types":             {200, `{"sandbox":7,"new":null}`, ""},
		"byte order mark":              {200, "\ufeff{}", ""},
		"large success":                {200, `{"x":"` + strings.Repeat("x", 200_000) + `"}`, ""},
		"empty body":                   {200, ``, "invalid_response"},
		"no content":                   {204, ``, "invalid_response"},
		"not JSON":                     {200, `<html>` + secret, "invalid_response"},
		"truncated JSON":               {201, `{"sandbox":{`, "invalid_response"},
		"trailing data":                {200, `{} {}`, "invalid_response"},
		"array":                        {200, `[]`, "invalid_response"},
		"null":                         {200, `null`, "invalid_response"},
		"invalid UTF-8":                {200, "{\"a\":\"\xff\"}", "invalid_response"},
		"known code":                   {409, `{"error":"sandbox_not_stopped"}`, "sandbox_not_stopped"},
		"unknown code":                 {500, `{"error":"` + secret + `"}`, "request_failed"},
		"other key case":               {500, `{"Error":"unauthorized"}`, "request_failed"},
		"nested code":                  {500, `{"error":{"code":"unauthorized"}}`, "request_failed"},
		"null code":                    {500, `{"error":null}`, "request_failed"},
		"HTML error":                   {502, `<html>` + secret, "request_failed"},
		"error of 65536 bytes":         {503, fill(65_536), "sandbox_unavailable"},
		"error of 65537 bytes":         {503, fill(65_537), "request_failed"},
		"error far beyond the bound":   {503, fill(4 << 20), "request_failed"},
		"informational codes are kept": {401, `{"error":"unauthorized","message":"` + secret + `"}`, "unauthorized"},
	} {
		t.Run(name, func(t *testing.T) {
			var seen atomic.Int64
			server := serve(t, func(w http.ResponseWriter, r *http.Request) {
				seen.Add(1)
				w.WriteHeader(test.status)
				io.WriteString(w, test.body)
			})
			response, err := connect(t, server.URL, server.Client()).Create(t.Context(), create, nil)
			if test.code == "" {
				if err != nil {
					t.Fatal(err)
				}
				if got := string(response.JSON()); got != strings.TrimPrefix(test.body, "\ufeff") {
					t.Fatal("the reply was changed")
				}
				if _, err := response.Decode(); (err == ErrUnexpectedShape) != (name == "unexpected types") {
					t.Fatalf("Decode: %v", err)
				}
			} else {
				wantHTTP(t, err, test.status, test.code)
				if errors.Unwrap(err) != nil || strings.Contains(fmt.Sprintf("%v %+v %#v", err, err, err), secret) {
					t.Fatal("the error holds more than its status and code")
				}
			}
			if seen.Load() != 1 {
				t.Fatalf("sent %d requests", seen.Load())
			}
		})
	}
}

func TestErrorsAndClientHideTheRequest(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	origin := server.URL
	server.Close() // nothing listens any more
	client, err := NewClient(Options{Origin: origin, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	secret := start
	secret.Argv = []string{"x", "argv-secret"}
	secret.Env = map[string]string{"KEY": "env-secret"}
	_, err = client.Sandboxes("lab").Processes(boxID).Start(t.Context(), secret, nil)
	wantUnknown(t, err, nil)
	text := fmt.Sprintf("%v %+v %#v %v %+v %#v", err, err, err, client, client, client)
	for _, private := range []string{token, strings.TrimPrefix(origin, "http://"), boxID, "argv-secret", "env-secret", "refused"} {
		if strings.Contains(text, private) {
			t.Errorf("printed text contains %q", private)
		}
	}
}

func TestBorrowedClientStaysUsable(t *testing.T) {
	var addresses sync.Map
	var count atomic.Int64
	server := serve(t, func(w http.ResponseWriter, r *http.Request) {
		addresses.Store(r.RemoteAddr, true)
		count.Add(1)
		io.WriteString(w, `{}`)
	})
	standard := server.Client().Transport
	borrowed := &http.Client{Transport: standard, Timeout: time.Minute}
	for range 2 { // two SDK clients share one borrowed client
		if err := mutations["create"](t.Context(), connect(t, server.URL, borrowed), nil); err != nil {
			t.Fatal(err)
		}
	}
	if borrowed.CheckRedirect != nil || borrowed.Jar != nil || borrowed.Timeout != time.Minute || borrowed.Transport != standard {
		t.Fatal("the borrowed client was changed")
	}
	res, err := borrowed.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	connections := 0
	addresses.Range(func(any, any) bool { connections++; return true })
	if count.Load() != 3 || connections != 1 {
		t.Fatalf("%d requests on %d connections", count.Load(), connections)
	}
}

// Pure default-policy checks complement the actual whole-body deadline and
// cancellation tests above; no opaque test transport bypass is introduced.
func TestDefaultTransportLimits(t *testing.T) {
	for _, c := range []struct {
		wait     int
		override *int64
		want     int64
	}{
		{0, nil, 30000}, {10000, nil, 40000}, {30000, nil, 60000}, {1, nil, 30001},
		{30000, new(int64(5000)), 5000}, {0, new(int64(1<<31 - 1)), 1<<31 - 1},
	} {
		options := &RequestOptions{TransportTimeoutMs: c.override}
		got, err := options.timeout(c.wait)
		if err != nil || got != c.want {
			t.Fatalf("%v %d != %d", err, got, c.want)
		}
	}
}

type refusedTransport struct{ calls *atomic.Int64 }

func (r refusedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	r.calls.Add(1)
	return nil, errors.New("must not dispatch")
}
func TestOpaqueTransportIsRefused(t *testing.T) {
	var calls atomic.Int64
	borrowed := &http.Client{Transport: refusedTransport{&calls}}
	_, err := NewClient(Options{Origin: "http://localhost:1", Token: token, HTTPClient: borrowed})
	wantRefused(t, err, "Transport")
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	http.DefaultTransport = refusedTransport{&calls}
	_, err = NewClient(Options{Origin: "http://localhost:1", Token: token})
	wantRefused(t, err, "Transport")
	if calls.Load() != 0 {
		t.Fatal("opaque transport dispatched")
	}
}

func TestGoldenLoop(t *testing.T) {
	var calls atomic.Int64
	server := serve(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "GET" || r.URL.Path != "/namespaces/lab/sandboxes/capabilities" {
			t.Errorf("unexpected route %s %s", r.Method, r.URL.Path)
		}
		io.WriteString(w, `{"fixture":"ok"}`)
	})
	boxes := connect(t, server.URL, server.Client())
	_, err := boxes.Get(t.Context(), "not-an-id", nil)
	wantRefused(t, err, "sandboxId")
	if calls.Load() != 0 {
		t.Fatal("invalid ID made a request")
	}
	reply, err := boxes.Capabilities(t.Context(), nil)
	if err != nil || string(reply.JSON()) != `{"fixture":"ok"}` || calls.Load() != 1 {
		t.Fatalf("golden loop: %v, requests%d", err, calls.Load())
	}
}

func TestBodylessMutationWireStaysEmpty(t *testing.T) {
	for _, name := range []string{"stop", "delete", "cancel"} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int64
			server := serve(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				body, err := io.ReadAll(r.Body)
				if err != nil || len(body) != 0 || r.Header.Get("Content-Type") != "" || len(r.TransferEncoding) != 0 {
					t.Errorf("empty mutation body changed: %v %q framing=%v", err, body, r.TransferEncoding)
				}
				io.WriteString(w, `{}`)
			})
			if err := mutations[name](t.Context(), connect(t, server.URL, server.Client()), nil); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 1 {
				t.Fatal("wrong request count")
			}
		})
	}
}

func TestExactRequestBytes(t *testing.T) {
	var uri, body string
	server := serve(t, func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		uri, body = r.RequestURI, string(data)
		if len(r.TransferEncoding) != 0 || r.ContentLength != int64(len(data)) {
			t.Errorf("content length %d for %d bytes", r.ContentLength, len(data))
		}
		io.WriteString(w, `{}`)
	})
	client, _ := NewClient(Options{Origin: server.URL + "/", Token: token, HTTPClient: server.Client()})
	boxes := client.Sandboxes("lab")
	begin := func(change func(*StartInput)) error {
		input := start
		change(&input)
		return failure(boxes.Processes(boxID).Start(t.Context(), input, nil))
	}
	check := func(err error, want string) {
		t.Helper()
		if err != nil || body != want {
			t.Fatalf("%v\n got %q\nwant %q", err, body, want)
		}
	}
	// The bytes that JSON.stringify writes: no HTML, U+2028 or DEL escapes.
	check(begin(func(in *StartInput) {
		in.Argv = []string{"<&>\u2028\u2029\x7f", "\b\f\n\r\t\v\x1f\"\\/"}
		in.Env = map[string]string{"B": "2", "A": "1"}
	}), `{"requestId":"start-1","generation":1,"argv":["<&>`+"\u2028\u2029\x7f"+`","\b\f\n\r\t\u000b\u001f\"\\/"],"env":{"A":"1","B":"2"}}`)
	// Absent, empty and zero values stay distinct.
	check(begin(func(in *StartInput) { in.Env = map[string]string{} }),
		`{"requestId":"start-1","generation":1,"argv":["npm","test"],"env":{}}`)
	check(begin(func(in *StartInput) { in.Generation = 1<<53 - 1 }),
		`{"requestId":"start-1","generation":9007199254740991,"argv":["npm","test"]}`)
	wantRefused(t, begin(func(in *StartInput) { in.Generation = 1 << 53 }), "generation")
	wantRefused(t, begin(func(in *StartInput) { in.Cwd = new("") }), "cwd")
	wantRefused(t, begin(func(in *StartInput) { in.TimeoutSeconds = new(0) }), "timeoutSeconds")
	wantRefused(t, begin(func(in *StartInput) { in.Argv = []string{"x", "\xff"} }), "argv[1]")

	// An explicit deadline is measured as written: "1" is two bytes shorter than "600".
	fill := func(last int, seconds *int) error {
		return begin(func(in *StartInput) {
			in.Argv, in.TimeoutSeconds = nil, seconds
			for range 7 {
				in.Argv = append(in.Argv, strings.Repeat("x", 8000))
			}
			in.Argv = append(in.Argv, strings.Repeat("x", last))
		})
	}
	if err := fill(3910, new(1)); err != nil || len(body) != 60_000 {
		t.Fatalf("%v, %d bytes", err, len(body))
	}
	wantRefused(t, fill(3911, new(1)), "input")
	wantRefused(t, fill(3909, nil), "input")

	list := func(cursor string) error {
		return failure(boxes.List(t.Context(), ListQuery{Cursor: &cursor}, nil))
	}
	// The cursor is counted in UTF-16 units: an emoji is two.
	if err := list(strings.Repeat("🌊", 128)); err != nil {
		t.Fatal(err)
	}
	wantRefused(t, list(strings.Repeat("🌊", 128)+"x"), "cursor")
	wantRefused(t, list("\xff"), "cursor")
	if err := list("a+b/= é&c"); err != nil || uri != "/namespaces/lab/sandboxes?cursor=a%2Bb%2F%3D+%C3%A9%26c" {
		t.Fatalf("%v %s", err, uri)
	}
	for name, want := range map[string]string{"@team": "team", "@@team": "%40team", "a.b!~*'()": "a.b!~*'()", "../x?y#z%&$": "..%2Fx%3Fy%23z%25%26%24", "é": "%C3%A9"} {
		if err := failure(client.Sandboxes(name).Capabilities(t.Context(), nil)); err != nil || uri != "/namespaces/"+want+"/sandboxes/capabilities" {
			t.Errorf("%q: %v %s", name, err, uri)
		}
	}
	uri = ""
	for _, name := range []string{"", " ", "@", ".", "..", "@..", "\xff"} {
		for operation, mutate := range mutations {
			if err := mutate(t.Context(), client.Sandboxes(name), nil); uri != "" {
				t.Fatalf("%q %s was sent: %v", name, operation, err)
			} else {
				wantRefused(t, err, "namespace")
			}
		}
	}
}

// Native Go inputs do not pass through UnmarshalJSON, so the methods must check
// them. Nothing may be sent for a refused one.
func TestTerminalInputsFromGo(t *testing.T) {
	var body string
	requests := 0
	server := serve(t, func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		body = string(data)
		requests++
		io.WriteString(w, `{}`)
	})
	processes := connect(t, server.URL, server.Client()).Processes(boxID)
	begin := func(change func(*StartInput)) error {
		input := start
		change(&input)
		return failure(processes.Start(t.Context(), input, nil))
	}
	sized := func(cols, rows int) error {
		return begin(func(in *StartInput) { in.Terminal = &TerminalSize{cols, rows} })
	}
	writes := func(change func(*TerminalWriteInput)) error {
		input := write
		change(&input)
		return failure(processes.WriteTerminal(t.Context(), processID, input, nil))
	}
	resizes := func(change func(*TerminalResizeInput)) error {
		input := resize
		change(&input)
		return failure(processes.ResizeTerminal(t.Context(), processID, input, nil))
	}
	data := func(value string) error {
		return writes(func(in *TerminalWriteInput) { in.DataBase64 = value })
	}

	for _, test := range []struct {
		err   error
		field string
	}{
		{begin(func(in *StartInput) { in.Terminal = new(TerminalSize) }), "terminal.cols"},
		{sized(-1, 24), "terminal.cols"},
		{sized(501, 24), "terminal.cols"},
		{sized(80, 0), "terminal.rows"},
		{sized(80, 301), "terminal.rows"},
		{resizes(func(in *TerminalResizeInput) { in.Cols = 501 }), "cols"},
		{resizes(func(in *TerminalResizeInput) { in.Rows = -1 }), "rows"},
		{resizes(func(in *TerminalResizeInput) { in.Generation = 0 }), "generation"},
		{resizes(func(in *TerminalResizeInput) { in.OperationID = "a b" }), "operationId"},
		{writes(func(in *TerminalWriteInput) { in.Generation = 1 << 53 }), "generation"},
		{writes(func(in *TerminalWriteInput) { in.Generation = -1 }), "generation"},
		{writes(func(in *TerminalWriteInput) { in.OperationID = "x\n" }), "operationId"},
		{writes(func(in *TerminalWriteInput) { in.OperationID = strings.Repeat("x", 129) }), "operationId"},
		{writes(func(in *TerminalWriteInput) { *in = TerminalWriteInput{} }), "generation"},
		// encoding/base64 skips CR and LF wherever they are, even if strict.
		{data("bH\nMK"), "dataBase64"},
		{data("bH\r\nMK"), "dataBase64"},
		{data("/w=\n="), "dataBase64"},
		{data("bHMK\r"), "dataBase64"},
		{data("\n"), "dataBase64"},
		{data("bHMK\x00"), "dataBase64"},
		{data("-w=="), "dataBase64"},
		{data("\xff\xff=="), "dataBase64"},
		{data(base64.StdEncoding.EncodeToString(make([]byte, 16_385))), "dataBase64"},
		{failure(processes.WriteTerminal(t.Context(), "x", write, nil)), "processId"},
		{failure(processes.ResizeTerminal(t.Context(), "../"+processID, resize, nil)), "processId"},
		{failure(processes.WriteTerminal(t.Context(), processID, write, &RequestOptions{TransportTimeoutMs: new(int64(0))})), "transportTimeoutMs"},
	} {
		wantRefused(t, test.err, test.field)
	}
	if requests != 0 {
		t.Fatalf("%d refused inputs were sent", requests)
	}

	for want, err := range map[string]func() error{
		`{"requestId":"start-1","generation":1,"argv":["npm","test"]}`: func() error {
			return begin(func(*StartInput) {})
		},
		`{"requestId":"start-1","generation":1,"argv":["npm","test"],"timeoutSeconds":5,"terminal":{"cols":80,"rows":24}}`: func() error {
			return begin(func(in *StartInput) { in.TimeoutSeconds, in.Terminal = new(5), &TerminalSize{80, 24} })
		},
		`{"generation":1,"operationId":"write-1","dataBase64":"+/8="}`:   func() error { return data("+/8=") },
		`{"generation":1,"operationId":"resize-1","cols":160,"rows":50}`: func() error { return resizes(func(*TerminalResizeInput) {}) },
	} {
		if err := err(); err != nil || body != want {
			t.Errorf("%v\n got %s\nwant %s", err, body, want)
		}
	}

	// The terminal counts toward the input limit, which includes the default
	// deadline's 21 bytes if none is given.
	fill := func(last int, seconds *int) error {
		return begin(func(in *StartInput) {
			in.Argv, in.TimeoutSeconds, in.Terminal = nil, seconds, &TerminalSize{80, 24}
			for range 7 {
				in.Argv = append(in.Argv, strings.Repeat("x", 8000))
			}
			in.Argv = append(in.Argv, strings.Repeat("x", last))
		})
	}
	size := len(`,"terminal":{"cols":80,"rows":24}`)
	if err := fill(3910-size, new(1)); err != nil || len(body) != 60_000 {
		t.Fatalf("%v, %d bytes", err, len(body))
	}
	wantRefused(t, fill(3911-size, new(1)), "input")
	if err := fill(3908-size, nil); err != nil || len(body) != 60_000-len(`,"timeoutSeconds":600`) {
		t.Fatalf("%v, %d bytes", err, len(body))
	}
	wantRefused(t, fill(3909-size, nil), "input")
}

func TestInputsFromJSONAreStrict(t *testing.T) {
	for _, test := range []struct {
		into  any
		json  string
		field string
	}{
		{new(StartInput), `null`, "process input"},
		{new(StartInput), `[]`, "process input"},
		{new(StartInput), `{"argv":["a",null]}`, "argv[1]"},
		{new(StartInput), `{"argv":null}`, "argv"},
		{new(StartInput), `{"cwd":null}`, "cwd"},
		{new(StartInput), `{"env":{"A":null}}`, "env"},
		{new(StartInput), `{"timeoutSeconds":1.5}`, "timeoutSeconds"},
		{new(StartInput), `{"generation":1e400}`, "generation"},
		{new(StartInput), `{"ARGV":["a"]}`, "ARGV"},
		{new(StartInput), `{"argv":["\ud800"]}`, "Unicode"},
		{new(StartInput), `{"argv":["\ud83cx"]}`, "Unicode"},
		{new(StartInput), "{\"argv\":[\"\xff\"]}", "Unicode"},
		{new(StartInput), `{"terminal":null}`, "terminal"},
		{new(StartInput), `{"terminal":{"cols":true,"rows":24}}`, "terminal.cols"},
		{new(StartInput), `{"terminal":{"Cols":80,"rows":24}}`, "Cols"},
		{new(TerminalSize), `{"cols":80,"rows":24.5}`, "terminal.rows"},
		{new(TerminalWriteInput), `null`, "terminal write input"},
		{new(TerminalWriteInput), `{"generation":true}`, "generation"},
		{new(TerminalWriteInput), `{"chars":"ls"}`, "chars"},
		{new(TerminalResizeInput), `[]`, "terminal resize input"},
		{new(TerminalResizeInput), `{"cols":null}`, "cols"},
		{new(CreateInput), `{"target":null}`, "target"},
		{new(CreateInput), `{"target":{"hostId":7}}`, "target.hostId"},
		{new(CreateInput), `{"osSandbox":0}`, "osSandbox"},
		{new(ListQuery), `{"limit":true}`, "limit"},
		{new(RequestOptions), `{"transportTimeoutMs":"1"}`, "transportTimeoutMs"},
	} {
		wantRefused(t, json.Unmarshal([]byte(test.json), test.into), test.field)
	}
	err := json.Unmarshal([]byte(`{"a secret=":1}`), new(StartInput))
	wantRefused(t, err, "unknown field")
	if strings.Contains(err.Error(), "secret") {
		t.Fatal("the message repeats an arbitrary key")
	}
	var input StartInput
	if err := json.Unmarshal([]byte(`{"argv":["\ud83c\udf0a","\\ud800"]}`), &input); err != nil || input.Argv[0] != "🌊" || input.Argv[1] != `\ud800` {
		t.Fatalf("%v %q", err, input.Argv)
	}
}

func TestNewClientRefuses(t *testing.T) {
	for _, origin := range []string{"", "api.ai", "ftp://x", "https://", "https://u:p@x", "https://x/api", "https://x?", "https://x#", "https://x\n"} {
		_, err := NewClient(Options{Origin: origin, Token: token})
		wantRefused(t, err, "Origin")
	}
	for _, bad := range []string{"", "a b", "a\r\nX: y", "é"} {
		_, err := NewClient(Options{Origin: "https://x", Token: bad})
		wantRefused(t, err, "Token")
	}
	wantRefused(t, failure(new(Client).Sandboxes("lab").Capabilities(t.Context(), nil)), "NewClient")
	client, _ := NewClient(Options{Origin: "http://localhost:1", Token: token})
	var none context.Context
	wantRefused(t, failure(client.Sandboxes("lab").Capabilities(none, nil)), "context")
}

// A minimal local HTTP/2 peer refuses the first stream as unprocessed. A
// second HEADERS frame proves an automatic replay, and gets a valid JSON reply.
func TestHTTP2RefusedStreamDoesNotResendMutation(t *testing.T) {
	cases := make(map[string]func(context.Context, *Sandboxes, *RequestOptions) error)
	for name, mutation := range mutations {
		cases[name] = mutation
	}
	cases["GET-control"] = func(ctx context.Context, s *Sandboxes, o *RequestOptions) error {
		return failure(s.Capabilities(ctx, o))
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
			err = mutate(ctx, connect(t, "https://"+raw.Addr().String(), &http.Client{Transport: transport}), nil)
			if name == "GET-control" {
				if seen.Load() != 2 || err != nil {
					t.Fatalf("GET retry control: %d attempts, %v", seen.Load(), err)
				}
			} else {
				if seen.Load() != 1 {
					t.Fatalf("mutation sent %d times after REFUSED_STREAM; err=%v", seen.Load(), err)
				}
				wantUnknown(t, err, nil)
			}
		})
	}
}

func TestJSONIntegerSpellings(t *testing.T) {
	for _, literal := range []string{"1.0", "1e3", "9007199254740991.0"} {
		t.Run(literal, func(t *testing.T) {
			raw := `{"requestId":"numeric","generation":` + literal + `,"argv":["true"]}`
			var input StartInput
			if err := json.Unmarshal([]byte(raw), &input); err != nil {
				t.Fatal(err)
			}
			var sent int64
			server := serve(t, func(w http.ResponseWriter, r *http.Request) {
				var value struct{ Generation int64 }
				if err := json.NewDecoder(r.Body).Decode(&value); err != nil {
					t.Error(err)
				}
				sent = value.Generation
				io.WriteString(w, `{}`)
			})
			_, err := connect(t, server.URL, server.Client()).Processes(boxID).Start(t.Context(), input, nil)
			if err != nil || sent != input.Generation {
				t.Fatalf("canonical integer body: %d %v", sent, err)
			}
		})
	}
	for _, literal := range []string{"1.5", "9007199254740992.0", "1e99", "\"1.0\"", "null", "true"} {
		var input StartInput
		if err := json.Unmarshal([]byte(`{"requestId":"numeric","generation":`+literal+`,"argv":["true"]}`), &input); err == nil {
			t.Errorf("accepted %s", literal)
		}
	}
	var query WaitQuery
	if err := json.Unmarshal([]byte(`{"timeoutMs":1e3}`), &query); err != nil || query.TimeoutMs == nil || *query.TimeoutMs != 1000 {
		t.Fatalf("int field %v %v", query, err)
	}
}

func TestMalformedRedirectIsUnknownWithoutFollow(t *testing.T) {
	var calls atomic.Int64
	server := serve(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Location", "http://[::1")
		w.WriteHeader(http.StatusFound)
	})
	_, err := connect(t, server.URL, server.Client()).Stop(t.Context(), boxID, nil)
	var unknown *OutcomeUnknownError
	if !errors.As(err, &unknown) || calls.Load() != 1 {
		t.Fatalf("malformed redirect: %T requests=%d", err, calls.Load())
	}
	if strings.Contains(err.Error(), "http://") {
		t.Fatal("raw location retained")
	}
}

func TestTerminalFixedErrorsRemainClosedAndSendOnce(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{409, "sandbox_terminal_operation_conflict"},
		{409, "sandbox_terminal_operation_limit"},
		{409, "sandbox_terminal_input_unavailable"},
		{409, "sandbox_terminal_host_record_missing"},
		{409, "sandbox_terminal_refused"},
		{503, "sandbox_terminal_outcome_unknown"},
		{503, "sandbox_terminal_record_invalid"},
		{503, "sandbox_terminal_target_unavailable"},
		{409, "sandbox_process_not_terminal"},
		{409, "sandbox_process_not_running"},
		{409, "sandbox_process_changed"},
		{409, "sandbox_terminal_unrecognized_sentinel"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			calls := 0
			server := serve(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				body, _ := io.ReadAll(r.Body)
				if string(body) != `{"generation":1,"operationId":"write-1","dataBase64":"bHMK"}` {
					t.Errorf("unexpected request body")
				}
				w.WriteHeader(tc.status)
				json.NewEncoder(w).Encode(map[string]string{"error": tc.code})
			})
			_, err := connect(t, server.URL, server.Client()).Processes(boxID).WriteTerminal(t.Context(), processID, write, nil)
			var got *HTTPError
			want := tc.code
			if strings.HasSuffix(want, "unrecognized_sentinel") {
				want = "request_failed"
			}
			if !errors.As(err, &got) || got.Status != tc.status || got.Code != want || calls != 1 {
				t.Fatalf("got %v, calls %d, want %d %s", err, calls, tc.status, want)
			}
		})
	}
}
