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
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dreamlake-ai/dreamlake-go"
)

const resourceCorpusHash = "3d3fd2d0226b7324aae92b2bfb31a7ed5eb868eeb2cee079f7ef15a8309818ae"

type resourceCase struct {
	Name      string          `json:"name"`
	SandboxID string          `json:"sandboxId"`
	Input     json.RawMessage `json:"input"`
	Expect    struct {
		RequestCount int    `json:"requestCount"`
		Outcome      string `json:"outcome"`
		Request      struct {
			Method, Path string
			Query        *string
			Body         json.RawMessage
		} `json:"request"`
		BodyUTF8Bytes int             `json:"bodyUtf8Bytes"`
		Result        json.RawMessage `json:"result"`
		Error         struct {
			Status         int
			CodeByLanguage map[string]string
		} `json:"error"`
	} `json:"expect"`
	Reply *struct {
		Status int
		JSON   json.RawMessage
	} `json:"reply"`
}

type resourceCorpus struct {
	Namespace, SandboxID string
	Reference            dreamlake.ResourceReference
	Cases                []resourceCase
}

func loadResources(t *testing.T) resourceCorpus {
	t.Helper()
	b, err := os.ReadFile("testdata/sandbox-resources-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(b)
	if hex.EncodeToString(h[:]) != resourceCorpusHash {
		t.Fatal("portable corpus changed")
	}
	var c resourceCorpus
	if err = json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	if len(c.Cases) != 155 {
		t.Fatal("wrong corpus cardinality")
	}
	return c
}
func resourceAPI(t *testing.T, origin, namespace string, transport *http.Transport) *dreamlake.Sandboxes {
	t.Helper()
	var h *http.Client
	if transport != nil {
		h = &http.Client{Transport: transport}
		t.Cleanup(transport.CloseIdleConnections)
	}
	c, err := dreamlake.NewClient(dreamlake.Options{Origin: origin, Token: "generated-resource-token", HTTPClient: h})
	if err != nil {
		t.Fatal(err)
	}
	return c.Sandboxes(namespace)
}
func resourceJSONEqual(t *testing.T, a, b []byte) {
	t.Helper()
	var av, bv any
	if json.Unmarshal(a, &av) != nil || json.Unmarshal(b, &bv) != nil || !reflect.DeepEqual(av, bv) {
		t.Fatalf("JSON mismatch\n%s\n%s", a, b)
	}
}
func TestResourceMethodAvailable(t *testing.T) {
	if _, ok := reflect.TypeOf((*dreamlake.Sandboxes)(nil)).MethodByName("ReadResource"); !ok {
		t.Fatal("public sandbox resource read is absent")
	}
}
func TestResourcePortableCorpus(t *testing.T) {
	c := loadResources(t)
	for _, tc := range c.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				b, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				if r.Method != tc.Expect.Request.Method || r.URL.EscapedPath() != tc.Expect.Request.Path || r.URL.RawQuery != "" {
					t.Errorf("wrong request %s %s", r.Method, r.URL)
				}
				if r.Header.Get("Authorization") != "Bearer generated-resource-token" || r.Header.Get("Content-Type") != "application/json" {
					t.Error("request headers")
				}
				if len(b) != tc.Expect.BodyUTF8Bytes || len(b) > 4096 {
					t.Errorf("body bytes %d want %d", len(b), tc.Expect.BodyUTF8Bytes)
				}
				resourceJSONEqual(t, b, tc.Expect.Request.Body)
				if tc.Reply == nil {
					w.WriteHeader(500)
					return
				}
				w.WriteHeader(tc.Reply.Status)
				_, _ = w.Write(tc.Reply.JSON)
			}))
			defer server.Close()
			var input dreamlake.ResourceInput
			err := json.Unmarshal(tc.Input, &input)
			var result *dreamlake.Response[dreamlake.ResourceResult]
			if err == nil {
				result, err = resourceAPI(t, server.URL, c.Namespace, nil).ReadResource(context.Background(), tc.SandboxID, input, nil)
			}
			switch tc.Expect.Outcome {
			case "success":
				if err != nil {
					t.Fatal(err)
				}
				resourceJSONEqual(t, result.JSON(), tc.Expect.Result)
				if !bytes.Equal(result.JSON(), tc.Reply.JSON) {
					t.Fatal("response bytes not retained")
				}
				if _, err = result.Decode(); err != nil {
					t.Fatal(err)
				}
			case "invalid_input":
				var ns *dreamlake.NotSentError
				if !errors.As(err, &ns) {
					t.Fatalf("want local refusal got %T %v", err, err)
				}
			case "http_error":
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) || he.Status != tc.Expect.Error.Status || he.Code != tc.Expect.Error.CodeByLanguage["go"] {
					t.Fatalf("wrong HTTP error %v", err)
				}
			default:
				t.Fatalf("unexpected outcome %s", tc.Expect.Outcome)
			}
			if int(calls.Load()) != tc.Expect.RequestCount {
				t.Fatalf("requests %d want %d", calls.Load(), tc.Expect.RequestCount)
			}
		})
	}
}
func resourceInput(c resourceCorpus) dreamlake.ResourceInput {
	return dreamlake.ResourceInput{Kind: "reference", Generation: new(int64(1)), Path: new("a.txt")}
}
func resourceSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("owned HTTP fixture did not join")
	}
}
func TestResourceCancellationAndDeadline(t *testing.T) {
	c := loadResources(t)
	for _, mode := range []string{"pre-cancel", "held-body-cancel", "context-deadline", "request-deadline"} {
		t.Run(mode, func(t *testing.T) {
			entered, joined := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(joined)
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = w.Write([]byte(`{"reference":`))
				w.(http.Flusher).Flush()
				close(entered)
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
					t.Error("server cancellation unobserved")
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var opts *dreamlake.RequestOptions
			if mode == "pre-cancel" {
				cancel()
			}
			if mode == "context-deadline" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 60*time.Millisecond)
				defer stop()
			}
			if mode == "request-deadline" {
				opts = &dreamlake.RequestOptions{TransportTimeoutMs: new(int64(60))}
			}
			done := make(chan error, 1)
			go func() {
				_, err := resourceAPI(t, server.URL, c.Namespace, nil).ReadResource(ctx, c.SandboxID, resourceInput(c), opts)
				done <- err
			}()
			if mode == "held-body-cancel" {
				resourceSignal(t, entered)
				cancel()
			}
			var err error
			select {
			case err = <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("request not joined")
			}
			want := error(context.Canceled)
			if strings.Contains(mode, "deadline") {
				want = context.DeadlineExceeded
			}
			if !errors.Is(err, want) {
				t.Fatalf("want %v got %v", want, err)
			}
			if mode == "pre-cancel" {
				var ns *dreamlake.NotSentError
				if !errors.As(err, &ns) || calls.Load() != 0 {
					t.Fatal("pre-cancel dispatched")
				}
			} else {
				var unknown *dreamlake.OutcomeUnknownError
				if !errors.As(err, &unknown) {
					t.Fatalf("want unknown got %T", err)
				}
				resourceSignal(t, joined)
				if calls.Load() != 1 {
					t.Fatal("retry")
				}
			}
		})
	}
}
func TestResourceLostResponseAndRedirect(t *testing.T) {
	c := loadResources(t)
	for _, mode := range []string{"lost-ack", "redirect"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				if mode == "redirect" {
					w.Header().Set("Location", "/should-not-follow")
					w.WriteHeader(307)
					_, _ = w.Write([]byte(`{"error":"unknown"}`))
					return
				}
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
			}))
			defer server.Close()
			_, err := resourceAPI(t, server.URL, c.Namespace, nil).ReadResource(context.Background(), c.SandboxID, resourceInput(c), nil)
			if mode == "lost-ack" {
				var unknown *dreamlake.OutcomeUnknownError
				if !errors.As(err, &unknown) {
					t.Fatalf("want unknown got %v", err)
				}
			} else {
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) || he.Status != 307 {
					t.Fatalf("want redirect refusal got %v", err)
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("%d requests", calls.Load())
			}
		})
	}
}
func TestResourceSnapshotBeforeDial(t *testing.T) {
	c := loadResources(t)
	entered, release := make(chan struct{}), make(chan struct{})
	received := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- b
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	api := resourceAPI(t, server.URL, c.Namespace, transport)
	input := dreamlake.ResourceInput{Kind: "read", Reference: &c.Reference, Offset: new(int64(0)), Length: new(int64(4))}
	before, _ := json.Marshal(input)
	options := &dreamlake.RequestOptions{TransportTimeoutMs: new(int64(2000))}
	done := make(chan error, 1)
	go func() { _, err := api.ReadResource(context.Background(), c.SandboxID, input, options); done <- err }()
	resourceSignal(t, entered)
	input.Reference.Path = "changed"
	*input.Reference.Size = 99
	*input.Offset = 8
	*input.Length = 1
	*options.TransportTimeoutMs = 1
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("request not joined")
	}
	resourceJSONEqual(t, <-received, before)
}
func TestResourceNativeResponseSemantics(t *testing.T) {
	c := loadResources(t)
	for _, tc := range []struct {
		name, body           string
		invalid, decodeError bool
	}{
		{"malformed", `{"reference":`, true, false},
		{"array", `[]`, true, false},
		{"wrong-type", `{"reference":"wrong"}`, false, true},
		{"not-a-strict-validator", `{"future":true}`, false, false},
		{"forward-reference", `{"reference":{"future":true}}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(tc.body)) }))
			defer server.Close()
			result, err := resourceAPI(t, server.URL, c.Namespace, nil).ReadResource(context.Background(), c.SandboxID, resourceInput(c), nil)
			if tc.invalid {
				var he *dreamlake.HTTPError
				if !errors.As(err, &he) || he.Code != "invalid_response" {
					t.Fatalf("%v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if string(result.JSON()) != tc.body {
				t.Fatal("raw response changed")
			}
			_, err = result.Decode()
			if tc.decodeError != errors.Is(err, dreamlake.ErrUnexpectedShape) {
				t.Fatalf("decode %v", err)
			}
		})
	}
}
func TestResourceTypedRefusals(t *testing.T) {
	c := loadResources(t)
	for _, tc := range []struct {
		name  string
		input dreamlake.ResourceInput
	}{
		{"missing-path", dreamlake.ResourceInput{Kind: "reference", Generation: new(int64(1))}},
		{"invalid-utf8", dreamlake.ResourceInput{Kind: "reference", Generation: new(int64(1)), Path: new(string([]byte{0xff}))}},
		{"mixed", dreamlake.ResourceInput{Kind: "reference", Generation: new(int64(1)), Path: new(""), Offset: new(int64(0))}},
		{"missing-offset", dreamlake.ResourceInput{Kind: "read", Reference: &c.Reference, Length: new(int64(1))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
			defer server.Close()
			_, err := resourceAPI(t, server.URL, c.Namespace, nil).ReadResource(context.Background(), c.SandboxID, tc.input, nil)
			var ns *dreamlake.NotSentError
			if !errors.As(err, &ns) || calls.Load() != 0 {
				t.Fatalf("refusal %v, requests %d", err, calls.Load())
			}
		})
	}
}

// Unknown keys can themselves be misplaced secrets. The resource decoder must
// return a fixed error without retaining the key in any error representation.
func TestResourceDecoderUnknownKeyRedaction(t *testing.T) {
	c := loadResources(t)
	for _, nested := range []bool{false, true} {
		name := "outer"
		if nested {
			name = "reference"
		}
		t.Run(name, func(t *testing.T) {
			const marker = "FixtureSecretMarker"
			raw := map[string]any{"kind": "reference", "generation": 1, "path": "a.txt", marker: true}
			if nested {
				encoded, err := json.Marshal(c.Reference)
				if err != nil {
					t.Fatal(err)
				}
				var ref map[string]any
				if err = json.Unmarshal(encoded, &ref); err != nil {
					t.Fatal(err)
				}
				ref[marker] = true
				raw = map[string]any{"kind": "read", "reference": ref, "offset": 0, "length": 4}
			}
			encoded, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
			defer server.Close()
			input := dreamlake.ResourceInput{Kind: "unchanged"}
			err = json.Unmarshal(encoded, &input)
			if err == nil {
				_, _ = resourceAPI(t, server.URL, c.Namespace, nil).ReadResource(context.Background(), c.SandboxID, input, nil)
				t.Fatal("unknown key accepted")
			}
			var ns *dreamlake.NotSentError
			if !errors.As(err, &ns) || errors.Unwrap(err) != nil || calls.Load() != 0 {
				t.Fatalf("wrong failure type/request count: %T/%d", err, calls.Load())
			}
			if strings.Contains(fmt.Sprintf("%s %v %#v", err, err, err), marker) {
				t.Fatal("resource decoder leaked an unknown field marker")
			}
			if input.Kind != "unchanged" || input.Reference != nil {
				t.Fatal("failed decoder changed receiver")
			}
		})
	}
}
