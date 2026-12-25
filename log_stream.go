package dreamlake

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
)

// LogStreamQuery bounds local observation, not the lifetime of a process.
// TotalTimeoutMs is 1..300000; MaxPages is 1..1000. Cursor is opaque.
type LogStreamQuery struct {
	TotalTimeoutMs int
	MaxPages       int
	Cursor         *string
}

// UnmarshalJSON checks portable camelCase input, including unknown fields.
func (q *LogStreamQuery) UnmarshalJSON(data []byte) error {
	o := readObject(data, "log stream query", "totalTimeoutMs", "maxPages", "cursor")
	return store(o, q, LogStreamQuery{TotalTimeoutMs: whole[int](o, "totalTimeoutMs", "totalTimeoutMs"), MaxPages: whole[int](o, "maxPages", "maxPages"), Cursor: read[string](o, "cursor", "cursor", "a string")})
}

// LogStreamEnd describes bounded observation. A terminal leader need not mean
// its descendants have ended. A deadline/page limit does not mean completion.
type LogStreamEnd struct {
	Reason string        `json:"reason"` // terminal, page_limit, deadline, gap or unavailable
	Pages  int           `json:"pages"`
	Cursor *string       `json:"cursor"`
	State  *ProcessState `json:"state"`
}

// ErrLogStreamResponseInvalid means the iterator's response control envelope
// was invalid. It contains no response body, URL or credential.
var ErrLogStreamResponseInvalid = errors.New("dreamlake: sandbox_log_stream_response_invalid")

var errLogStreamDeadline = errors.New("log observation deadline")
var errLogRequestDeadline = errors.New("log request deadline")

// Only the synchronous SDK request records this observation. It keeps no raw
// error, URL or response and is read after that request has returned.
type logStreamFailureObservation struct {
	ownDeadline bool
}
type logStreamFailureKey struct{}

func observeLogStreamFailure(ctx context.Context, err error) {
	if observation, ok := ctx.Value(logStreamFailureKey{}).(*logStreamFailureObservation); ok {
		observation.ownDeadline = errors.Is(err, errLogStreamDeadline)
	}
}

// LogStream pulls one raw page per Next, without prefetch or a producer
// goroutine. It is single-consumer: do not call its methods concurrently.
// Cancel the supplied context to interrupt Next, then wait for Next to return.
// Close is only for between calls. Neither operation cancels the remote process.
type LogStream struct {
	processes            Processes
	processID, sandboxID string
	caller               context.Context
	limited              context.Context
	cancel               context.CancelFunc
	query                LogStreamQuery
	options              RequestOptions
	until, started       time.Time
	cursor               *string
	state                *ProcessState
	generation           int64
	pages                int
	follow               bool
	pending              string
	done                 bool
	page                 *Response[LogsResult]
	err                  error
	end                  *LogStreamEnd
}

// StreamLogs checks and copies controls now, but sends nothing until Next.
// The total monotonic budget starts at first Next and includes consumer pauses.
// One SDK Logs call is made per advancement. Standard net/http may retry GETs;
// cancellation-ignoring caller dial/TLS hooks can exceed the observation budget.
func (p *Processes) StreamLogs(ctx context.Context, processID string, query LogStreamQuery, options *RequestOptions) (*LogStream, error) {
	if ctx == nil {
		return nil, refuse("a context is required")
	}
	if p == nil {
		return nil, refuse("processes must come from a client")
	}
	if _, err := p.at(processID); err != nil {
		return nil, err
	}
	if query.TotalTimeoutMs < 1 || query.TotalTimeoutMs > 300000 {
		return nil, refuse("totalTimeoutMs must be 1..300000")
	}
	if query.MaxPages < 1 || query.MaxPages > 1000 {
		return nil, refuse("maxPages must be 1..1000")
	}
	var encoded params
	if err := encoded.cursor(query.Cursor); err != nil {
		return nil, err
	}
	if _, err := options.timeout(0); err != nil {
		return nil, err
	}
	s := &LogStream{processes: *p, processID: processID, caller: ctx, query: query, cursor: copyLogPointer(query.Cursor)}
	s.query.Cursor = copyLogPointer(query.Cursor)
	base := strings.TrimSuffix(p.base, "/processes")
	s.sandboxID = base[strings.LastIndex(base, "/")+1:]
	if options != nil {
		s.options.TransportTimeoutMs = copyLogPointer(options.TransportTimeoutMs)
	}
	return s, nil
}

func copyLogPointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// Page is the most recently yielded page; nil before the first successful Next
// or after Next returns false. JSON returns a copy, as with ordinary Logs.
func (s *LogStream) Page() *Response[LogsResult] { return s.page }

// Err is the first failure. Bounded natural termination is not an error.
func (s *LogStream) Err() error { return s.err }

// End returns a copy of the natural end summary, or nil on error/early Close.
func (s *LogStream) End() *LogStreamEnd {
	if s.end == nil {
		return nil
	}
	v := *s.end
	v.Cursor = copyLogPointer(v.Cursor)
	v.State = copyLogPointer(v.State)
	return &v
}

// Close releases local deadline resources between Next calls. It sends no
// request and does not fabricate a completion summary.
func (s *LogStream) Close() {
	s.done = true
	s.page = nil
	if s.cancel != nil {
		s.cancel()
	}
}
func (s *LogStream) finish(reason string) bool {
	s.end = &LogStreamEnd{Reason: reason, Pages: s.pages, Cursor: copyLogPointer(s.cursor), State: copyLogPointer(s.state)}
	s.Close()
	return false
}
func (s *LogStream) fail(err error) bool { s.err = err; s.Close(); return false }
func (s *LogStream) callerFailure() error {
	if cause := contextCause(s.caller); cause != nil {
		return &NotSentError{message: "log observation context ended", cause: cause}
	}
	return nil
}

// Next advances one page. False means Err or End is available, or Close was
// called. It never resets a cursor, retries an SDK call or sends a mutation.
func (s *LogStream) Next() bool {
	if s.done {
		return false
	}
	s.page = nil
	if err := s.callerFailure(); err != nil {
		return s.fail(err)
	}
	if s.until.IsZero() {
		s.until = time.Now().Add(time.Duration(s.query.TotalTimeoutMs) * time.Millisecond)
		s.limited, s.cancel = context.WithDeadlineCause(s.caller, s.until, errLogStreamDeadline)
	}
	// A yielded final page retains its outcome across a consumer pause.
	if s.pending != "" {
		return s.finish(s.pending)
	}
	if time.Until(s.until) < time.Millisecond {
		return s.finish("deadline")
	}
	if s.pages >= s.query.MaxPages {
		return s.finish("page_limit")
	}
	if s.follow {
		pause := 100*time.Millisecond - time.Since(s.started)
		if pause > 0 {
			timer := time.NewTimer(pause)
			select {
			case <-timer.C:
			case <-s.limited.Done():
			}
			timer.Stop()
			if err := s.callerFailure(); err != nil {
				return s.fail(err)
			}
		}
	}
	// Round the per-request timeout upward: truncation would create an earlier
	// request timeout than the exact total-deadline context.
	remaining := (time.Until(s.until) + time.Millisecond - 1) / time.Millisecond
	if remaining <= 0 {
		return s.finish("deadline")
	}
	timeout := int64(maxLogWaitMs + waitOverheadMs)
	if s.options.TransportTimeoutMs != nil {
		timeout = *s.options.TransportTimeoutMs
	}
	if timeout > int64(remaining) {
		timeout = int64(remaining)
	}
	wait := 0
	if s.follow {
		wait = int(min(int64(maxLogWaitMs), max(int64(0), timeout-waitOverheadMs)))
	}
	s.started = time.Now()
	// Retain which deadline ended this request before joined transport cleanup.
	// Its first cause survives a later total deadline while Close is draining.
	requestTimeout := time.Duration(timeout) * time.Millisecond
	if clientTimeout := s.processes.client.http.Timeout; clientTimeout > 0 && clientTimeout < requestTimeout {
		requestTimeout = clientTimeout
	}
	requestCtx, requestCancel := context.WithTimeoutCause(s.limited, requestTimeout, errLogRequestDeadline)
	observation := &logStreamFailureObservation{}
	requestCtx = context.WithValue(requestCtx, logStreamFailureKey{}, observation)
	page, err := s.processes.Logs(requestCtx, s.processID, LogsQuery{Cursor: s.cursor, WaitMs: &wait}, &RequestOptions{TransportTimeoutMs: &timeout})
	requestCause := context.Cause(requestCtx)
	requestCancel()
	if callerErr := s.callerFailure(); callerErr != nil {
		if err != nil {
			return s.fail(err)
		}
		return s.fail(callerErr)
	}
	if err != nil {
		if observation.ownDeadline && requestCause == errLogStreamDeadline && errors.Is(err, context.DeadlineExceeded) {
			return s.finish("deadline")
		}
		return s.fail(err)
	}
	if !time.Now().Before(s.until) {
		return s.finish("deadline")
	}
	control, err := validateLogPage(page.raw, s.sandboxID, s.processID, s.generation)
	if err != nil {
		return s.fail(err)
	}
	s.generation = control.generation
	s.state = &control.state
	s.pending = control.status
	if control.status == "available" {
		s.pending = ""
		s.cursor = &control.cursor
		s.follow = !control.more
		if s.follow && logTerminal(control.state) {
			s.pending = "terminal"
		}
	}
	s.pages++
	s.page = page
	return true
}

type logControl struct {
	generation     int64
	state          ProcessState
	status, cursor string
	more           bool
}

func logTerminal(state ProcessState) bool {
	switch state {
	case "exited", "cancelled", "timed_out", "failed", "not_launched":
		return true
	}
	return false
}
func logState(state string) bool {
	switch state {
	case "reserved", "dispatching", "starting", "running", "unknown", "exited", "cancelled", "timed_out", "failed", "not_launched":
		return true
	}
	return false
}
func logObject(raw json.RawMessage, keys ...string) (map[string]json.RawMessage, bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil || m == nil {
		return nil, false
	}
	if keys != nil {
		if len(m) != len(keys) {
			return nil, false
		}
		for _, k := range keys {
			if _, ok := m[k]; !ok {
				return nil, false
			}
		}
	}
	return m, true
}
func logString(raw json.RawMessage) (string, bool) {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}
func logBool(raw json.RawMessage) (bool, bool) {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}
func validateLogPage(raw []byte, box, process string, generation int64) (logControl, error) {
	bad := func() (logControl, error) { return logControl{}, ErrLogStreamResponseInvalid }
	top, ok := logObject(raw, "process", "output")
	if !ok {
		return bad()
	}
	p, ok := logObject(top["process"])
	if !ok {
		return bad()
	}
	id, _ := logString(p["id"])
	sandbox, _ := logString(p["sandboxId"])
	state, _ := logString(p["state"])
	var number any
	if json.Unmarshal(p["generation"], &number) != nil {
		return bad()
	}
	g, ok := number.(float64)
	if id != process || sandbox != box || !ok || g < 1 || g > maxSafeInteger || math.Trunc(g) != g || (generation != 0 && int64(g) != generation) || !logState(state) {
		return bad()
	}
	out, ok := logObject(top["output"])
	if !ok {
		return bad()
	}
	status, _ := logString(out["status"])
	c := logControl{generation: int64(g), state: ProcessState(state), status: status}
	if status == "gap" || status == "unavailable" {
		if _, ok := logObject(top["output"], "status", "reason"); !ok {
			return bad()
		}
		reason, ok := logString(out["reason"])
		if !ok || reason == "" {
			return bad()
		}
		return c, nil
	}
	if status != "available" {
		return bad()
	}
	if _, ok := logObject(top["output"], "status", "encoding", "chunks", "nextCursor", "hasMore", "truncated"); !ok {
		return bad()
	}
	encoding, _ := logString(out["encoding"])
	cursor, validCursor := logString(out["nextCursor"])
	more, validMore := logBool(out["hasMore"])
	_, validTruncated := logBool(out["truncated"])
	var encoded params
	if encoding != "base64" || !validCursor || encoded.cursor(&cursor) != nil || !validMore || !validTruncated {
		return bad()
	}
	var chunks []json.RawMessage
	if json.Unmarshal(out["chunks"], &chunks) != nil || chunks == nil {
		return bad()
	}
	for _, rawChunk := range chunks {
		chunk, ok := logObject(rawChunk, "stream", "data")
		if !ok {
			return bad()
		}
		stream, _ := logString(chunk["stream"])
		data, ok := logString(chunk["data"])
		if !ok || (stream != "stdout" && stream != "stderr" && stream != "pty") {
			return bad()
		}
		bytes, err := base64.StdEncoding.Strict().DecodeString(data)
		if err != nil || base64.StdEncoding.EncodeToString(bytes) != data {
			return bad()
		}
	}
	c.cursor = cursor
	c.more = more
	return c, nil
}
