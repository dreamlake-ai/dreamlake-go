package dreamlake_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

const resourceListCorpusHash = "68c09ff9f88b83ecce29bf05ccbc1559b75230980cc44dff7818be3df1d492ed"

type resourceListCase struct {
	Name      string          `json:"name"`
	SandboxID string          `json:"sandboxId"`
	Input     json.RawMessage `json:"input"`
	InputJSON string          `json:"inputJson"`
	Expect    struct {
		Outcome              string `json:"outcome"`
		RequestCount         int    `json:"requestCount"`
		CompactBodyUTF8Bytes int    `json:"compactBodyUtf8Bytes"`
		Request              struct {
			Method, Path string
			Body         json.RawMessage
		} `json:"request"`
		Result json.RawMessage `json:"result"`
		Error  struct {
			Status         int
			CodeByLanguage map[string]string
		} `json:"error"`
	} `json:"expect"`
	Reply *struct {
		Status int
		JSON   json.RawMessage
	} `json:"reply"`
	NativeProjection map[string]struct {
		Outcome      string
		RequestCount int
		Reason       string
	} `json:"nativeProjection"`
}
type resourceListCorpus struct {
	Namespace, SandboxID string
	Cases                []resourceListCase
	Sequences            []struct {
		Name                                   string
		Cases                                  []string
		ExpectedTotalEntries, ExpectedRequests int
	}
}

func listCorpus(t *testing.T) resourceListCorpus {
	t.Helper()
	b, err := os.ReadFile("testdata/sandbox-resource-list-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	if hex.EncodeToString(sum[:]) != resourceListCorpusHash {
		t.Fatal("shared corpus bytes changed")
	}
	var c resourceListCorpus
	if err = json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	if len(c.Cases) != 208 {
		t.Fatal("corpus cardinality")
	}
	return c
}
func listCase(t *testing.T, c resourceListCorpus, name string) resourceListCase {
	t.Helper()
	for _, x := range c.Cases {
		if x.Name == name {
			return x
		}
	}
	t.Fatal("missing case", name)
	return resourceListCase{}
}
func listInput(t *testing.T, tc resourceListCase) dreamlake.ResourceListInput {
	t.Helper()
	var in dreamlake.ResourceListInput
	if err := json.Unmarshal(tc.Input, &in); err != nil {
		t.Fatal(err)
	}
	return in
}
func listJSONEqual(t *testing.T, a, b []byte) {
	t.Helper()
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil || !reflect.DeepEqual(x, y) {
		t.Errorf("JSON differs: %s / %s", a, b)
	}
}
func listAPI(t *testing.T, origin, ns string, tr *http.Transport) *dreamlake.Sandboxes {
	t.Helper()
	c, err := dreamlake.NewClient(dreamlake.Options{Origin: origin, Token: "generated-list-token", HTTPClient: &http.Client{Transport: tr}})
	if err != nil {
		t.Fatal(err)
	}
	return c.Sandboxes(ns)
}
func listTransport() *http.Transport { return &http.Transport{Proxy: nil} }
func listJoin(t *testing.T, ch <-chan struct{}) bool {
	t.Helper()
	select {
	case <-ch:
		return true
	case <-time.After(3 * time.Second):
		t.Error("owned fixture failed to join")
		return false
	}
}
func TestResourceListMethodAvailable(t *testing.T) {
	if _, ok := reflect.TypeOf((*dreamlake.Sandboxes)(nil)).MethodByName("ListResources"); !ok {
		t.Fatal("public ListResources method is absent")
	}
}

func TestResourceListPortableCorpus(t *testing.T) {
	c := listCorpus(t)
	projections := 0
	requests := 0
	for _, tc := range c.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			expected, count := tc.Expect.Outcome, tc.Expect.RequestCount
			if projection, ok := tc.NativeProjection["go"]; ok {
				expected, count = projection.Outcome, projection.RequestCount
				projections++
				t.Log("explicit Go int64 lexical projection:", projection.Reason)
			}
			var calls atomic.Int32
			var bodyBytes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				b, err := io.ReadAll(io.LimitReader(r.Body, 8193))
				if err != nil {
					t.Error(err)
				}
				bodyBytes.Store(int32(len(b)))
				if r.Method != tc.Expect.Request.Method || r.URL.EscapedPath() != tc.Expect.Request.Path || r.URL.RawQuery != "" {
					t.Errorf("unexpected method/path/query: %s %s", r.Method, r.URL)
				}
				if r.Header.Get("Authorization") != "Bearer generated-list-token" || r.Header.Get("Content-Type") != "application/json" {
					t.Error("headers")
				}
				if len(b) != tc.Expect.CompactBodyUTF8Bytes || len(b) > 8192 {
					t.Errorf("body bytes %d want %d", len(b), tc.Expect.CompactBodyUTF8Bytes)
				}
				listJSONEqual(t, b, tc.Expect.Request.Body)
				if tc.Reply == nil {
					w.WriteHeader(500)
					return
				}
				w.WriteHeader(tc.Reply.Status)
				_, _ = w.Write(tc.Reply.JSON)
			}))
			tr := listTransport()
			defer func() { tr.CloseIdleConnections(); server.CloseClientConnections(); server.Close() }()
			inputBytes := tc.Input
			if tc.InputJSON != "" {
				inputBytes = []byte(tc.InputJSON)
			}
			var in dreamlake.ResourceListInput
			err := json.Unmarshal(inputBytes, &in)
			var response *dreamlake.Response[dreamlake.ResourceListResult]
			if err == nil {
				response, err = listAPI(t, server.URL, c.Namespace, tr).ListResources(context.Background(), tc.SandboxID, in, nil)
			}
			switch expected {
			case "success":
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(response.JSON(), tc.Reply.JSON) {
					t.Fatal("response bytes changed")
				}
				listJSONEqual(t, response.JSON(), tc.Expect.Result)
				got, e := response.Decode()
				if e != nil {
					t.Fatal(e)
				}
				var want dreamlake.ResourceListResult
				if e = json.Unmarshal(tc.Expect.Result, &want); e != nil {
					t.Fatal(e)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatal("typed response differs")
				}
			case "not_sent":
				var ns *dreamlake.NotSentError
				if !errors.As(err, &ns) {
					t.Fatalf("wanted local refusal got %T %v", err, err)
				}
			case "http_error":
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) || he.Status != tc.Expect.Error.Status || he.Code != tc.Expect.Error.CodeByLanguage["go"] {
					t.Fatalf("wrong fixed HTTP error %v", err)
				}
			default:
				t.Fatal("unknown expectation", expected)
			}
			if int(calls.Load()) != count {
				t.Fatalf("physical requests %d want %d", calls.Load(), count)
			}
			requests += int(calls.Load())
			trace, _ := json.Marshal(map[string]any{"case": tc.Name, "outcome": expected, "requests": calls.Load(), "bodyBytes": bodyBytes.Load()})
			t.Log("TRACE", string(trace))
		})
	}
	if projections != 6 || requests != 55 {
		t.Fatalf("projections=%d requests=%d", projections, requests)
	}
}

func TestResourceListCallerDrivenPagesAndFreshRestart(t *testing.T) {
	c := listCorpus(t)
	for _, seq := range c.Sequences {
		t.Run(seq.Name, func(t *testing.T) {
			first, second := listCase(t, c, seq.Cases[0]), listCase(t, c, seq.Cases[1])
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				body, _ := io.ReadAll(io.LimitReader(r.Body, 8193))
				var want resourceListCase
				switch n {
				case 1, 4:
					want = first
				case 2, 3:
					want = second
				default:
					t.Error("unsolicited pagination/retry")
					w.WriteHeader(500)
					return
				}
				if r.Method != "POST" || r.URL.RawQuery != "" || !strings.HasSuffix(r.URL.Path, "/resources/list") {
					t.Error("route")
				}
				listJSONEqual(t, body, want.Expect.Request.Body)
				if n == 3 {
					w.WriteHeader(409)
					_, _ = io.WriteString(w, `{"error":"sandbox_resource_directory_changed"}`)
					return
				}
				_, _ = w.Write(want.Reply.JSON)
			}))
			tr := listTransport()
			defer func() { tr.CloseIdleConnections(); server.CloseClientConnections(); server.Close() }()
			api := listAPI(t, server.URL, c.Namespace, tr)
			in := listInput(t, first)
			a, e := api.ListResources(context.Background(), c.SandboxID, in, nil)
			if e != nil {
				t.Fatal(e)
			}
			av, e := a.Decode()
			if e != nil {
				t.Fatal(e)
			}
			if calls.Load() != 1 || len(av.Entries) != 200 || av.NextCursor == nil {
				t.Fatal("first page must not prefetch")
			}
			in.Cursor = av.NextCursor
			b, e := api.ListResources(context.Background(), c.SandboxID, in, nil)
			if e != nil {
				t.Fatal(e)
			}
			bv, e := b.Decode()
			if e != nil {
				t.Fatal(e)
			}
			if calls.Load() != 2 || len(bv.Entries) != 1 || bv.NextCursor != nil {
				t.Fatal("caller-driven second page")
			}
			_, e = api.ListResources(context.Background(), c.SandboxID, in, nil)
			var he *dreamlake.HTTPError
			if !errors.As(e, &he) || he.Code != "sandbox_resource_directory_changed" || calls.Load() != 3 {
				t.Fatal("stale cursor must not silently restart")
			}
			in.Cursor = nil
			_, e = api.ListResources(context.Background(), c.SandboxID, in, nil)
			if e != nil || calls.Load() != 4 {
				t.Fatal("explicit fresh page", e)
			}
		})
	}
}

func TestResourceListSnapshotBeforeResponse(t *testing.T) {
	c := listCorpus(t)
	tc := listCase(t, c, "two-page-second")
	in := listInput(t, tc)
	before, _ := json.Marshal(in)
	entered, release, worker := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		listJSONEqual(t, body, before)
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		_, _ = w.Write(tc.Reply.JSON)
	}))
	tr := listTransport()
	ctx, cancel := context.WithCancel(context.Background())
	api := listAPI(t, server.URL, c.Namespace, tr)
	done := make(chan error, 1)
	defer func() {
		once.Do(func() { close(release) })
		cancel()
		tr.CloseIdleConnections()
		server.CloseClientConnections()
		listJoin(t, worker)
		server.Close()
	}()
	go func() { defer close(worker); _, err := api.ListResources(ctx, c.SandboxID, in, nil); done <- err }()
	if !listJoin(t, entered) {
		return
	}
	in.Cursor.Path = "mutated"
	in.Cursor.HostCursor = "invalid"
	in.Path = "mutated"
	once.Do(func() { close(release) })
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client join")
	}
	if calls.Load() != 1 {
		t.Fatal("request count")
	}
}

func TestResourceListCancellationDeadlineAndEarlyCleanup(t *testing.T) {
	c := listCorpus(t)
	tc := listCase(t, c, "first-empty-cwd")
	for _, mode := range []string{"pre-cancel", "held-body-cancel", "context-deadline", "request-deadline", "abandon-fixture"} {
		t.Run(mode, func(t *testing.T) {
			entered, release, handlerDone, worker := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(handlerDone)
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = io.WriteString(w, `{"directory":`)
				w.(http.Flusher).Flush()
				close(entered)
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			tr := listTransport()
			ctx, cancel := context.WithCancel(context.Background())
			api := listAPI(t, server.URL, c.Namespace, tr)
			in := listInput(t, tc)
			done := make(chan error, 1)
			var deadlineCancel context.CancelFunc
			var opts *dreamlake.RequestOptions
			if mode == "pre-cancel" {
				cancel()
			}
			if mode == "context-deadline" {
				ctx, deadlineCancel = context.WithTimeout(ctx, 100*time.Millisecond)
				defer deadlineCancel()
			}
			if mode == "request-deadline" {
				opts = &dreamlake.RequestOptions{TransportTimeoutMs: new(int64(100))}
			}
			cleanup := func() {
				cancel()
				once.Do(func() { close(release) })
				tr.CloseIdleConnections()
				server.CloseClientConnections()
				listJoin(t, worker)
				if calls.Load() > 0 {
					listJoin(t, handlerDone)
				}
				server.Close()
			}
			defer cleanup()
			go func() { defer close(worker); _, err := api.ListResources(ctx, c.SandboxID, in, opts); done <- err }()
			if mode == "held-body-cancel" || mode == "abandon-fixture" {
				if !listJoin(t, entered) {
					return
				}
				cancel()
			}
			if mode == "abandon-fixture" {
				cleanup()
				if calls.Load() != 1 {
					t.Fatal("held writer was not exercised")
				}
				return
			}
			select {
			case err := <-done:
				if mode == "pre-cancel" {
					var ns *dreamlake.NotSentError
					if !errors.As(err, &ns) || !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				} else {
					var u *dreamlake.OutcomeUnknownError
					if !errors.As(err, &u) {
						t.Fatal(err)
					}
					want := context.DeadlineExceeded
					if mode == "held-body-cancel" {
						want = context.Canceled
					}
					if !errors.Is(err, want) {
						t.Fatal("cause", err)
					}
				}
			case <-time.After(3 * time.Second):
				t.Fatal("client did not join")
			}
			want := int32(1)
			if mode == "pre-cancel" {
				want = 0
			}
			if calls.Load() != want {
				t.Fatal("request count", calls.Load())
			}
		})
	}
}

func TestResourceListNativeInputAndDecoder(t *testing.T) {
	c := listCorpus(t)
	base := listInput(t, listCase(t, c, "two-page-second"))
	tests := map[string]func(*dreamlake.ResourceListInput){"version": func(x *dreamlake.ResourceListInput) { x.Version = 2 }, "generation": func(x *dreamlake.ResourceListInput) { x.Generation = 1 << 53 }, "utf8": func(x *dreamlake.ResourceListInput) { x.Path = string([]byte{255}) }, "root": func(x *dreamlake.ResourceListInput) { x.Cursor.RootID = "bad/secret" }, "host-unicode": func(x *dreamlake.ResourceListInput) {
		x.Cursor.HostCursor = "١:1798200000000:" + strings.Repeat("a", 64)
	}}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); _, _ = io.WriteString(w, `{}`) }))
	tr := listTransport()
	defer func() { tr.CloseIdleConnections(); server.CloseClientConnections(); server.Close() }()
	api := listAPI(t, server.URL, c.Namespace, tr)
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			in := base
			cursor := *in.Cursor
			in.Cursor = &cursor
			mutate(&in)
			_, err := api.ListResources(context.Background(), c.SandboxID, in, nil)
			var ns *dreamlake.NotSentError
			if !errors.As(err, &ns) {
				t.Fatal(err)
			}
		})
	}
	for _, ms := range []int64{0, -1, 1 << 31} {
		_, err := api.ListResources(context.Background(), c.SandboxID, base, &dreamlake.RequestOptions{TransportTimeoutMs: &ms})
		var ns *dreamlake.NotSentError
		if !errors.As(err, &ns) {
			t.Fatal(err)
		}
	}
	for _, ns := range []string{"", ".", ".."} {
		_, err := listAPI(t, server.URL, ns, tr).ListResources(context.Background(), c.SandboxID, base, nil)
		var e *dreamlake.NotSentError
		if !errors.As(err, &e) {
			t.Fatal(err)
		}
	}
	_, err := api.ListResources(nil, c.SandboxID, base, nil)
	var e *dreamlake.NotSentError
	if !errors.As(err, &e) {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatal("invalid native input dispatched")
	}
	for _, raw := range []string{`{"version":1,"generation":1,"cursor":null}`, `{"version":1,"generation":1,"path":""}`, `{"version":1,"generation":1,"path":"\ud800","cursor":null}`, `{"version":1,"generation":NaN,"path":"","cursor":null}`, `{"version":1,"generation":1.0,"path":"","cursor":null}`} {
		in := base
		before, _ := json.Marshal(in)
		if err = json.Unmarshal([]byte(raw), &in); err == nil {
			t.Fatalf("invalid input accepted: %s", raw)
		}
		after, _ := json.Marshal(in)
		if !bytes.Equal(before, after) {
			t.Fatal("decoder partially replaced caller value")
		}
	}
	// Duplicate keys retain encoding/json's last-value behavior, never a new wire grammar.
	var duplicate dreamlake.ResourceListInput
	if err = json.Unmarshal([]byte(`{"version":0,"version":1,"generation":1,"path":"","cursor":null}`), &duplicate); err != nil || duplicate.Version != 1 {
		t.Fatal(err)
	}
}

func TestResourceListResponseDialectAndNoReplay(t *testing.T) {
	c := listCorpus(t)
	in := listInput(t, listCase(t, c, "first-empty-cwd"))
	for _, mode := range []string{"missing", "wrong-entry-type", "whole-float", "extra", "null", "array", "malformed", "redirect", "lost", "partial", "safe-error"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			body := `{}`
			status := 200
			switch mode {
			case "whole-float":
				body = `{"directory":{"generation":1.0},"entries":[],"nextCursor":null}`
			case "wrong-entry-type":
				body = `{"entries":"bad"}`
			case "extra":
				body = `{"entries":[],"future":{"secret":"generated"}}`
			case "null":
				body = `null`
			case "array":
				body = `[]`
			case "malformed":
				body = `{"directory":`
			case "redirect":
				status = 302
				body = `secret`
			case "safe-error":
				status = 409
				body = `{"error":"secret-token-must-not-leak","message":"secret-token-must-not-leak"}`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				if mode == "lost" || mode == "partial" {
					conn, b, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.Close()
					if mode == "partial" {
						_, _ = b.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 200\r\n\r\n{\"directory\":")
						_ = b.Flush()
					}
					return
				}
				if mode == "redirect" {
					w.Header().Set("Location", "http://127.0.0.1:1/never")
				}
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			}))
			tr := listTransport()
			defer func() { tr.CloseIdleConnections(); server.CloseClientConnections(); server.Close() }()
			res, err := listAPI(t, server.URL, c.Namespace, tr).ListResources(context.Background(), c.SandboxID, in, nil)
			switch mode {
			case "missing", "wrong-entry-type", "whole-float", "extra":
				if err != nil {
					t.Fatal(err)
				}
				if string(res.JSON()) != body {
					t.Fatal("raw bytes")
				}
				copy := res.JSON()
				copy[0] = 'X'
				if string(res.JSON()) != body {
					t.Fatal("raw response aliases caller")
				}
				_, err = res.Decode()
				if mode == "wrong-entry-type" || mode == "whole-float" {
					if !errors.Is(err, dreamlake.ErrUnexpectedShape) {
						t.Fatal(err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			case "lost", "partial":
				var u *dreamlake.OutcomeUnknownError
				if !errors.As(err, &u) {
					t.Fatal(err)
				}
			default:
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) {
					t.Fatal(err)
				}
				if strings.Contains(fmt.Sprint(err), "secret-token") || strings.Contains(fmt.Sprint(err), server.URL) {
					t.Fatal("unsafe error")
				}
				if mode == "safe-error" && he.Code != "request_failed" {
					t.Fatal(err)
				}
			}
			if calls.Load() != 1 {
				t.Fatal("request replay", calls.Load())
			}
		})
	}
}

func TestResourceListThenFreshReferenceAndDistinctRanges(t *testing.T) {
	c := loadResources(t)
	ref := c.Reference
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		raw, err := io.ReadAll(io.LimitReader(r.Body, 8193))
		if err != nil {
			t.Error(err)
			return
		}
		if r.Method != "POST" || r.URL.RawQuery != "" {
			t.Error("method/query")
		}
		if n == 1 {
			if !strings.HasSuffix(r.URL.Path, "/resources/list") {
				t.Error("list route")
			}
			listJSONEqual(t, raw, []byte(`{"version":1,"generation":1,"path":"","cursor":null}`))
			_ = json.NewEncoder(w).Encode(dreamlake.ResourceListResult{Directory: dreamlake.ResourceDirectory{Version: 1, SandboxID: c.SandboxID, Generation: 1, Path: "", RootID: ref.RootID, RootRevision: ref.RootRevision}, Entries: []dreamlake.ResourceListEntry{{Name: "a.txt", Kind: "file", Size: ref.Size}}})
			return
		}
		if !strings.HasSuffix(r.URL.Path, "/resources/read") {
			t.Error("read route")
		}
		var in dreamlake.ResourceInput
		if err = json.Unmarshal(raw, &in); err != nil {
			t.Error(err)
			return
		}
		if n == 2 {
			if in.Kind != "reference" || in.Path == nil || *in.Path != "a.txt" {
				t.Error("fresh reference required")
			}
			_ = json.NewEncoder(w).Encode(dreamlake.ResourceResult{Reference: ref})
			return
		}
		if n != 3 && n != 4 {
			t.Error("unexpected request")
			w.WriteHeader(500)
			return
		}
		offset := int64(n - 3)
		if in.Kind != "read" || in.Reference == nil || !reflect.DeepEqual(*in.Reference, ref) || in.Offset == nil || *in.Offset != offset || in.Length == nil || *in.Length != 1 {
			t.Error("range identity")
		}
		value := "YQ=="
		if offset == 1 {
			value = "Yg=="
		}
		_ = json.NewEncoder(w).Encode(dreamlake.ResourceResult{Reference: ref, Offset: &offset, Length: new(int64(1)), BytesBase64: &value})
	}))
	tr := listTransport()
	defer func() { tr.CloseIdleConnections(); server.CloseClientConnections(); server.Close() }()
	api := listAPI(t, server.URL, c.Namespace, tr)
	response, err := api.ListResources(context.Background(), c.SandboxID, dreamlake.ResourceListInput{Version: 1, Generation: 1, Path: "", Cursor: nil}, nil)
	if err != nil {
		t.Fatal(err)
	}
	page, err := response.Decode()
	if err != nil || len(page.Entries) != 1 || page.NextCursor != nil {
		t.Fatal("list", err)
	}
	observed, err := api.ReadResource(context.Background(), c.SandboxID, dreamlake.ResourceInput{Kind: "reference", Generation: new(int64(1)), Path: &page.Entries[0].Name}, nil)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := observed.Decode()
	if err != nil {
		t.Fatal(err)
	}
	for offset, want := range []string{"YQ==", "Yg=="} {
		result, err := api.ReadResource(context.Background(), c.SandboxID, dreamlake.ResourceInput{Kind: "read", Reference: &meta.Reference, Offset: new(int64(offset)), Length: new(int64(1))}, nil)
		if err != nil {
			t.Fatal(err)
		}
		part, err := result.Decode()
		if err != nil || part.Offset == nil || *part.Offset != int64(offset) || part.BytesBase64 == nil || *part.BytesBase64 != want {
			t.Fatal("distinct byte range", err)
		}
	}
	if calls.Load() != 4 {
		t.Fatal("unexpected request count", calls.Load())
	}
}
