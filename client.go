// Package dreamlake is a Go client for DreamLake sandboxes. It covers the
// thirteen sandbox-pipe-v1 operations plus terminal start, write and resize
// from sandbox-pty-v1.
//
// Each method makes one SDK transport call and returns its answer. The SDK
// has no retry loop and never follows redirects, polls, paginates or cancels
// remotely on its own. Standard net/http may retry GETs. Mutations are not
// replayed after possible delivery; see the Transport section in the README.
package dreamlake

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

// maxErrorBytes bounds how much of a non-2xx body is examined for a code.
const maxErrorBytes = 65_536

// Options configures a Client. Nothing is read from login files or from
// DreamLake environment variables.
type Options struct {
	// Origin is the server origin, for example https://api.dreamlake.ai.
	Origin string
	// Token is the bearer token.
	Token string
	// HTTPClient is optional and borrowed: it is neither changed nor closed.
	// Transport must be nil or *http.Transport. Its Timeout applies; its
	// CheckRedirect and Jar do not. Opaque RoundTrippers are refused.
	HTTPClient *http.Client
}

// Client holds an origin, a token and a borrowed transport. It is safe for
// concurrent use and needs no closing.
type Client struct {
	origin string
	token  string
	http   http.Client
}

// NewClient validates options. It sends nothing.
func NewClient(options Options) (*Client, error) {
	origin, err := url.Parse(options.Origin)
	if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Hostname() == "" ||
		origin.User != nil || strings.Trim(origin.Path, "/") != "" || strings.ContainsAny(options.Origin, "?#") {
		return nil, refuse("Origin must be an http(s) origin without credentials, path, query or fragment")
	}
	if options.Token == "" || strings.ContainsFunc(options.Token, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return nil, refuse("Token must be non-empty printable ASCII without spaces")
	}
	client := &Client{origin: origin.Scheme + "://" + origin.Host, token: options.Token}
	if options.HTTPClient != nil {
		client.http = *options.HTTPClient
	}
	// Pin the resolved standard transport now, including the default, so later
	// replacement of http.DefaultTransport cannot introduce an opaque policy.
	transport := client.http.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	standard, ok := transport.(*http.Transport)
	if !ok || standard == nil {
		return nil, refuse("HTTPClient.Transport must be a standard http.Transport")
	}
	client.http.Transport = standard
	client.http.Jar = nil
	client.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return client, nil
}

// String hides the token from fmt.
func (c *Client) String() string { return "dreamlake.Client" }

// GoString hides the token from fmt.
func (c *Client) GoString() string { return c.String() }

// Response is a successful reply. The client requires only that it is a JSON
// object; T is a view of the documented fields, not a validated schema.
type Response[T any] struct {
	raw []byte
}

// JSON returns a copy of the reply as the server sent it.
func (r *Response[T]) JSON() json.RawMessage { return bytes.Clone(r.raw) }

// Decode returns the typed view. Missing fields stay zero and unknown fields
// are ignored. A field of another type gives ErrUnexpectedShape.
func (r *Response[T]) Decode() (T, error) {
	var value, zero T
	if json.Unmarshal(r.raw, &value) != nil {
		return zero, ErrUnexpectedShape
	}
	return value, nil
}

type request struct {
	method    string
	path      string // already encoded
	query     string // already encoded
	body      []byte
	timeoutMs int64
}

func send[T any](ctx context.Context, c *Client, r request) (*Response[T], error) {
	raw, err := c.do(ctx, r)
	if err != nil {
		return nil, err
	}
	return &Response[T]{raw: raw}, nil
}

// do sends r once. The time limit covers the whole call, including the body.
func (c *Client) do(ctx context.Context, r request) ([]byte, error) {
	if c == nil || c.origin == "" {
		return nil, refuse("the client must come from NewClient")
	}
	if ctx == nil {
		return nil, refuse("a context is required")
	}
	target := c.origin + r.path
	if r.query != "" {
		target += "?" + r.query
	}
	limited, stop := context.WithTimeout(ctx, time.Duration(r.timeoutMs)*time.Millisecond)
	defer stop()
	// The wrapped reader keeps net/http from setting GetBody. Together with the
	// absence of an Idempotency-Key header, this leaves it no way to replay a
	// body that it started to send.
	var body io.Reader
	if r.body != nil || r.method != "GET" {
		// Even a bodyless mutation needs a non-replayable reader. HTTP/2
		// otherwise resends nil/NoBody requests after REFUSED_STREAM/GOAWAY,
		// regardless of method. This reader sends zero bytes for empty input.
		body = io.NopCloser(bytes.NewReader(r.body))
	}
	req, err := http.NewRequestWithContext(limited, r.method, target, body)
	if err != nil {
		return nil, refuse("the HTTP request could not be prepared")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if r.body == nil && r.method != "GET" {
		// Preserve an absent HTTP/1 entity without replacing the non-replayable
		// reader. HTTP/2 ignores TransferEncoding and still cannot replay it.
		req.TransferEncoding = []string{"identity"}
	}
	if r.body != nil {
		req.ContentLength = int64(len(r.body))
		req.Header.Set("Content-Type", "application/json")
	}
	if cause := contextCause(ctx); cause != nil {
		return nil, &NotSentError{message: "the context was already done", cause: cause}
	}

	res, err := c.http.Do(req)
	if err != nil {
		observeLogStreamFailure(ctx, err)
		return nil, unknownOutcome(ctx, limited, err)
	}
	defer res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		content, err := io.ReadAll(res.Body)
		if err != nil {
			observeLogStreamFailure(ctx, err)
			return nil, unknownOutcome(ctx, limited, err)
		}
		content, ok := jsonObject(content)
		if !ok {
			return nil, &HTTPError{Status: res.StatusCode, Code: "invalid_response"}
		}
		return content, nil
	}
	content, err := io.ReadAll(io.LimitReader(res.Body, maxErrorBytes+1))
	if err != nil {
		observeLogStreamFailure(ctx, err)
		return nil, unknownOutcome(ctx, limited, err)
	}
	return nil, &HTTPError{Status: res.StatusCode, Code: errorCode(content)}
}

// jsonObject accepts one UTF-8 JSON object, without an optional byte order mark.
func jsonObject(content []byte) ([]byte, bool) {
	content = bytes.TrimPrefix(content, []byte("\xef\xbb\xbf"))
	start := bytes.TrimLeft(content, " \t\r\n")
	return content, len(start) > 0 && start[0] == '{' && utf8.Valid(content) && json.Valid(content)
}

func errorCode(content []byte) string {
	const other = "request_failed"
	if len(content) > maxErrorBytes {
		return other
	}
	content, ok := jsonObject(content)
	if !ok {
		return other
	}
	// A map, because struct fields would also match "Error".
	var fields map[string]json.RawMessage
	var code string
	if json.Unmarshal(content, &fields) != nil || json.Unmarshal(fields["error"], &code) != nil || !knownCode(code) {
		return other
	}
	return code
}
