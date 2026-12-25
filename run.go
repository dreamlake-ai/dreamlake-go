package dreamlake

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// RunLimits bounds local observation, not remote lifetime or transport allocation.
// All fields are required; Run never cancels the remote process on a local limit.
type RunLimits struct {
	TotalTimeoutMs int `json:"totalTimeoutMs"` // 1..300000, including start and pauses
	MaxPages       int `json:"maxPages"`       // 1..1000 SDK log dispatches, not physical requests
	MaxOutputBytes int `json:"maxOutputBytes"` // 1..8388608 decoded retained bytes
}

// UnmarshalJSON accepts finite whole numeric literals, including 1.0 and 1e0,
// only for these new limits. Unknown fields, null, booleans and fractions refuse.
func (l *RunLimits) UnmarshalJSON(data []byte) error {
	o := readObject(data, "run limits", "totalTimeoutMs", "maxPages", "maxOutputBytes")
	value := RunLimits{}
	for _, field := range []struct {
		name string
		to   *int
		high int
	}{
		{"totalTimeoutMs", &value.TotalTimeoutMs, 300000}, {"maxPages", &value.MaxPages, 1000}, {"maxOutputBytes", &value.MaxOutputBytes, 8388608},
	} {
		if o.err != nil {
			break
		}
		var n any
		if json.Unmarshal(o.fields[field.name], &n) != nil {
			o.err = refuse("%s must be a whole number", field.name)
			break
		}
		number, ok := n.(float64)
		if !ok || math.IsNaN(number) || math.IsInf(number, 0) || math.Trunc(number) != number || number < 1 || number > float64(field.high) {
			o.err = refuse("%s is outside its whole-number bounds", field.name)
			break
		}
		*field.to = int(number)
	}
	return store(o, l, value)
}
func (l RunLimits) validate() error {
	for _, v := range []struct {
		name        string
		value, high int
	}{{"totalTimeoutMs", l.TotalTimeoutMs, 300000}, {"maxPages", l.MaxPages, 1000}, {"maxOutputBytes", l.MaxOutputBytes, 8388608}} {
		if err := checkRange(v.name, int64(v.value), 1, int64(v.high)); err != nil {
			return err
		}
	}
	return nil
}

// RunProcess is the validated identity and termination view. It excludes raw
// server metadata. A confirmed leader termination never proves child cleanup.
type RunProcess struct {
	ID                         string       `json:"id"`
	SandboxID                  string       `json:"sandboxId"`
	Generation                 int64        `json:"generation"`
	State                      ProcessState `json:"state"`
	ExitCode                   *int64       `json:"exitCode"`
	Signal                     *int64       `json:"signal"`
	LeaderTerminationConfirmed bool         `json:"leaderTerminationConfirmed"`
	DescendantsMayRemain       bool         `json:"descendantsMayRemain"`
}

// RunOutput retains whole pages only. Decode each chunk separately; Data need
// not be UTF-8. Cursor stays at the last admitted page on output_limit.
type RunOutput struct {
	Encoding     string     `json:"encoding"`
	Chunks       []LogChunk `json:"chunks"`
	DecodedBytes int        `json:"decodedBytes"`
	PagesRead    int        `json:"pagesRead"`
	Cursor       *string    `json:"cursor"`
	Truncated    bool       `json:"truncated"`
	Complete     bool       `json:"complete"`
}

// RunProgress is safe partial progress, never permission to start again. A nil
// Process/Created means no validated start acknowledgement, not no effect.
type RunProgress struct {
	Version    int         `json:"version"`
	RequestID  string      `json:"requestId"`
	Generation int64       `json:"generation"`
	Created    *bool       `json:"created"`
	Process    *RunProcess `json:"process"`
	Output     RunOutput   `json:"output"`
}

// RunResult is a local composite, not an HTTP Response. Created and Process
// are non-nil on success. Reason is terminal, deadline, page_limit,
// output_limit, unknown, gap or unavailable; only terminal can be Complete.
type RunResult struct {
	RunProgress
	Reason string `json:"reason"`
}

// RunError holds only fixed diagnostics, safe progress and an optional HTTP
// status. No raw error, URL, response, argv or environment is retained.
type RunError struct {
	Phase    string      `json:"phase"` // start or logs
	Kind     string      `json:"kind"`  // not_sent, http, timeout, cancelled, transport, response_invalid
	Status   *int        `json:"status,omitempty"`
	Progress RunProgress `json:"progress"`
	cause    error
}

func (e *RunError) Error() string {
	return fmt.Sprintf("dreamlake: sandbox run %s: %s", e.Phase, e.Kind)
}

// Unwrap exposes only a context sentinel, never the underlying transport error.
func (e *RunError) Unwrap() error { return e.cause }

func runFailure(phase string, progress RunProgress, err error) *RunError {
	e := &RunError{Phase: phase, Kind: "transport", Progress: progress}
	var local *NotSentError
	var httpErr *HTTPError
	switch {
	case errors.Is(err, ErrLogStreamResponseInvalid):
		e.Kind = "response_invalid"
	case errors.As(err, &local):
		e.Kind = "not_sent"
		e.cause = local.cause
	case errors.As(err, &httpErr):
		if httpErr.Code == "invalid_response" && httpErr.Status >= 200 && httpErr.Status < 300 {
			e.Kind = "response_invalid"
			break
		}
		e.Kind = "http"
		if httpErr.Status >= 100 && httpErr.Status <= 599 {
			status := httpErr.Status
			e.Status = &status
		}
	case errors.Is(err, context.DeadlineExceeded):
		e.Kind = "timeout"
		e.cause = context.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		e.Kind = "cancelled"
		e.cause = context.Canceled
	}
	return e
}

func runProcessView(raw json.RawMessage, box string, generation int64, id string) (*RunProcess, error) {
	bad := func() (*RunProcess, error) { return nil, ErrLogStreamResponseInvalid }
	p, ok := logObject(raw)
	if !ok {
		return bad()
	}
	pid, _ := logString(p["id"])
	sandbox, _ := logString(p["sandboxId"])
	state, _ := logString(p["state"])
	var n any
	if json.Unmarshal(p["generation"], &n) != nil {
		return bad()
	}
	g, valid := n.(float64)
	leader, validLeader := logBool(p["leaderTerminationConfirmed"])
	desc, validDesc := logBool(p["descendantsMayRemain"])
	if checkRecordID(pid, "processId") != nil || (id != "" && pid != id) || sandbox != box || !valid || g != float64(generation) || !logState(state) || !validLeader || !validDesc || !desc {
		return bad()
	}
	v := &RunProcess{ID: pid, SandboxID: box, Generation: generation, State: ProcessState(state), LeaderTerminationConfirmed: leader, DescendantsMayRemain: true}
	for _, f := range []struct {
		name string
		to   **int64
	}{{"exitCode", &v.ExitCode}, {"signal", &v.Signal}} {
		var x any
		if json.Unmarshal(p[f.name], &x) != nil {
			return bad()
		}
		if x == nil {
			continue
		}
		number, ok := x.(float64)
		if !ok || math.Trunc(number) != number || math.Abs(number) > maxSafeInteger {
			return bad()
		}
		i := int64(number)
		*f.to = &i
	}
	return v, nil
}

func run(ctx context.Context, p *Processes, input StartInput, limits RunLimits, options *RequestOptions) (*RunResult, error) {
	if ctx == nil || p == nil {
		return nil, refuse("context and processes are required")
	}
	if p.err != nil {
		return nil, p.err
	}
	if err := limits.validate(); err != nil {
		return nil, err
	}
	// Serialization snapshots all caller-owned argv/env/terminal pointers before
	// the first request. As with other APIs, mutation during this copy is a race.
	body, err := input.body()
	if err != nil {
		return nil, err
	}
	requestMs, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	explicitTimeout := options != nil && options.TransportTimeoutMs != nil
	if cause := contextCause(ctx); cause != nil {
		return nil, &NotSentError{message: "the context was already done", cause: cause}
	}
	owned := *p
	p = &owned
	box := strings.TrimSuffix(p.base, "/processes")
	box = box[strings.LastIndex(box, "/")+1:]
	progress := RunProgress{Version: 1, RequestID: input.RequestID, Generation: input.Generation, Output: RunOutput{Encoding: "base64", Chunks: []LogChunk{}}}
	phase := "start"
	until := time.Now().Add(time.Duration(limits.TotalTimeoutMs) * time.Millisecond)
	total, stop := context.WithDeadlineCause(ctx, until, errLogStreamDeadline)
	defer stop()
	result := func(reason string) (*RunResult, error) {
		if progress.Process == nil {
			return nil, runFailure(phase, progress, context.DeadlineExceeded)
		}
		return &RunResult{RunProgress: progress, Reason: reason}, nil
	}
	requestOnce := func(method, path, query string, payload []byte) ([]byte, error) {
		if cause := context.Cause(total); cause != nil {
			if cause == errLogStreamDeadline {
				return nil, cause
			}
			return nil, contextCause(ctx)
		}
		if !time.Now().Before(until) {
			return nil, errLogStreamDeadline
		}
		timeout := requestMs
		if !explicitTimeout {
			if phase == "logs" {
				timeout = maxLogWaitMs + waitOverheadMs
			}
		}
		duration := time.Duration(timeout) * time.Millisecond
		// Mirror the borrowed client's earlier timeout so its known cause survives
		// joined cleanup. Intrinsic transport failures require positive own-cause
		// proof from the existing private observer; elapsed time alone is not proof.
		if p.client != nil && p.client.http.Timeout > 0 && p.client.http.Timeout < duration {
			duration = p.client.http.Timeout
		}
		requestCtx, cancel := context.WithTimeoutCause(total, duration, errLogRequestDeadline)
		observation := &logStreamFailureObservation{}
		requestCtx = context.WithValue(requestCtx, logStreamFailureKey{}, observation)
		raw, err := p.client.do(requestCtx, request{method: method, path: path, query: query, body: payload, timeoutMs: timeout})
		cause := context.Cause(requestCtx)
		cancel()
		if err != nil {
			if observation.ownDeadline && cause == errLogStreamDeadline && errors.Is(err, context.DeadlineExceeded) {
				return nil, errLogStreamDeadline
			}
			return nil, err
		}
		if cause == errLogStreamDeadline {
			return nil, errLogStreamDeadline
		}
		if cause != nil {
			if cause == errLogRequestDeadline {
				return nil, context.DeadlineExceeded
			}
			if err := contextCause(ctx); err != nil {
				return nil, err
			}
			return nil, context.Canceled
		}
		if !time.Now().Before(until) {
			return nil, errLogStreamDeadline
		}
		return raw, nil
	}
	finishError := func(err error) (*RunResult, error) {
		if err == errLogStreamDeadline {
			return result("deadline")
		}
		return nil, runFailure(phase, progress, err)
	}
	raw, err := requestOnce("POST", p.base, "", body)
	if err != nil {
		return finishError(err)
	}
	ack, ok := logObject(raw, "process", "created")
	if !ok {
		return finishError(ErrLogStreamResponseInvalid)
	}
	created, ok := logBool(ack["created"])
	if !ok {
		return finishError(ErrLogStreamResponseInvalid)
	}
	process, err := runProcessView(ack["process"], box, input.Generation, "")
	if err != nil {
		return finishError(err)
	}
	progress.Process = process
	progress.Created = &created
	if process.State == "unknown" {
		return result("unknown")
	}
	phase = "logs"
	follow := false
	for {
		if cause := context.Cause(total); cause != nil {
			if cause == errLogStreamDeadline {
				return result("deadline")
			}
			return finishError(contextCause(ctx))
		}
		if !time.Now().Before(until) {
			return result("deadline")
		}
		started := time.Now()
		wait := 0
		transport := requestMs
		if !explicitTimeout {
			transport = maxLogWaitMs + waitOverheadMs
		}
		if follow {
			remaining := int(time.Until(until) / time.Millisecond)
			wait = min(maxLogWaitMs, max(0, min(int(transport), remaining)-waitOverheadMs))
		}
		var query params
		if err := query.cursor(progress.Output.Cursor); err != nil {
			return finishError(err)
		}
		_ = query.integer("waitMs", &wait, 0, maxLogWaitMs)
		raw, err = requestOnce("GET", p.base+"/"+process.ID+"/logs", query.String(), nil)
		if err != nil {
			return finishError(err)
		}
		page, ok := logObject(raw, "process", "output")
		if !ok {
			return finishError(ErrLogStreamResponseInvalid)
		}
		out, ok := logObject(page["output"])
		if !ok {
			return finishError(ErrLogStreamResponseInvalid)
		}
		if status, _ := logString(out["status"]); status == "available" {
			var chunks []json.RawMessage
			if json.Unmarshal(out["chunks"], &chunks) != nil || chunks == nil || len(chunks) > 128 {
				return finishError(ErrLogStreamResponseInvalid)
			}
		}
		control, err := validateLogPage(raw, box, process.ID, input.Generation)
		if err != nil {
			return finishError(err)
		}
		next, err := runProcessView(page["process"], box, input.Generation, process.ID)
		if err != nil {
			return finishError(err)
		}
		var output LogOutput
		if json.Unmarshal(page["output"], &output) != nil {
			return finishError(ErrLogStreamResponseInvalid)
		}
		count := 0
		for _, chunk := range output.Chunks {
			b, _ := base64.StdEncoding.Strict().DecodeString(chunk.Data)
			count += len(b)
		}
		progress.Output.PagesRead++
		progress.Process = next
		if control.status != "available" {
			return result(control.status)
		}
		progress.Output.Truncated = progress.Output.Truncated || output.Truncated
		if count > limits.MaxOutputBytes-progress.Output.DecodedBytes {
			return result("output_limit")
		}
		for _, chunk := range output.Chunks {
			if chunk.Data != "" {
				progress.Output.Chunks = append(progress.Output.Chunks, chunk)
			}
		}
		progress.Output.DecodedBytes += count
		cursor := control.cursor
		progress.Output.Cursor = &cursor
		follow = !control.more
		if next.State == "unknown" {
			return result("unknown")
		}
		if follow && logTerminal(next.State) {
			progress.Output.Complete = !progress.Output.Truncated
			return result("terminal")
		}
		if progress.Output.DecodedBytes == limits.MaxOutputBytes {
			return result("output_limit")
		}
		if progress.Output.PagesRead == limits.MaxPages {
			return result("page_limit")
		}
		if follow {
			pause := min(100*time.Millisecond-time.Since(started), time.Until(until))
			if pause > 0 {
				timer := time.NewTimer(pause)
				select {
				case <-timer.C:
				case <-total.Done():
				}
				timer.Stop()
			}
		}
	}
}
