package dreamlake

import (
	"context"
	"errors"
	"fmt"
	"net"
)

// ErrUnexpectedShape is returned by Response.Decode when a reply does not fit
// the typed view. The call itself succeeded; Response.JSON has the reply.
var ErrUnexpectedShape = errors.New("dreamlake: the response does not fit its typed view; read it with JSON")

// NotSentError means that the call was refused locally, so nothing was applied.
// It names the refused field and never repeats a value.
type NotSentError struct {
	message string
	cause   error // nil, context.Canceled or context.DeadlineExceeded
}

func (e *NotSentError) Error() string { return "dreamlake: not sent: " + e.message }

// Unwrap returns context.Canceled or context.DeadlineExceeded if the context
// was already done before dispatch, and nil otherwise.
func (e *NotSentError) Unwrap() error { return e.cause }

func refuse(format string, args ...any) error {
	return &NotSentError{message: fmt.Sprintf(format, args...)}
}

// HTTPError means that the server answered with a non-2xx status, or with a 2xx
// body that is not a JSON object. It does not prove that a mutation was not
// applied. It carries no part of the request or of the response body.
type HTTPError struct {
	Status int
	// Code is a known sandbox error code, "request_failed" for any other
	// failure, or "invalid_response" for an unusable 2xx body.
	Code string
}

func (e *HTTPError) Error() string { return fmt.Sprintf("dreamlake: (%d) %s", e.Status, e.Code) }

// OutcomeUnknownError means that no complete reply arrived. A mutation may have
// been applied. Nothing was rolled back, retried or cancelled remotely.
//
// errors.Is reports context.Canceled if the caller ended the request, and
// context.DeadlineExceeded if any client-side time limit did.
type OutcomeUnknownError struct {
	cause error // nil, context.Canceled or context.DeadlineExceeded
}

func (e *OutcomeUnknownError) Error() string {
	switch e.cause {
	case context.Canceled:
		return "dreamlake: the request was canceled; the outcome is unknown"
	case context.DeadlineExceeded:
		return "dreamlake: the request timed out; the outcome is unknown"
	}
	return "dreamlake: no complete reply arrived; the outcome is unknown"
}

// Unwrap returns only a context sentinel or nil, never the transport's error:
// that one can hold the URL.
func (e *OutcomeUnknownError) Unwrap() error { return e.cause }

// contextCause reduces a context's error to one of the two sentinels.
func contextCause(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return context.Canceled
}

// unknownOutcome classifies a failure after dispatch. err is not retained.
func unknownOutcome(caller, limited context.Context, err error) error {
	cause := contextCause(caller)
	if cause == nil {
		cause = contextCause(limited)
	}
	var timeout net.Error
	if cause == nil && errors.As(err, &timeout) && timeout.Timeout() {
		cause = context.DeadlineExceeded
	}
	return &OutcomeUnknownError{cause: cause}
}

func knownCode(code string) bool {
	switch code {
	case "invalid_sandbox_request",
		"invalid_sandbox_resource_request",
		"invalid_sandbox_resource_range",
		"sandbox_resource_changed",
		"sandbox_resource_cursor_invalid",
		"sandbox_resource_directory_changed",
		"sandbox_resource_directory_too_large",
		"sandbox_resources_unsupported",
		"sandbox_resource_unavailable",
		"sandbox_resource_deadline",
		"sandbox_resource_budget",
		"namespace_not_found",
		"process_not_found",
		"request_id_conflict",
		"sandbox_changed",
		"sandbox_concurrency_limit",
		"sandbox_delegation_unsupported",
		"sandbox_generation_mismatch",
		"sandbox_history_limit",
		"sandbox_namespace_changed",
		"sandbox_not_active",
		"sandbox_not_found",
		"sandbox_not_stopped",
		"sandbox_option_unsupported",
		"sandbox_relay_path_refused",
		"sandbox_request_aborted",
		"sandbox_session_unavailable",
		"sandbox_setup_unavailable",
		"sandbox_store_busy",
		"sandbox_store_unavailable",
		"sandbox_target_unavailable",
		"sandbox_target_unsupported",
		"sandbox_terminal_operation_conflict",
		"sandbox_terminal_operation_limit",
		"sandbox_terminal_input_unavailable",
		"sandbox_terminal_host_record_missing",
		"sandbox_terminal_refused",
		"sandbox_terminal_outcome_unknown",
		"sandbox_terminal_record_invalid",
		"sandbox_terminal_target_unavailable",
		"sandbox_process_not_pipe",
		"sandbox_stdin_operation_conflict",
		"sandbox_stdin_operation_limit",
		"sandbox_stdin_input_unavailable",
		"sandbox_stdin_host_record_missing",
		"sandbox_stdin_refused",
		"sandbox_stdin_outcome_unknown",
		"sandbox_stdin_target_unavailable",
		"sandbox_process_not_terminal",
		"sandbox_process_not_running",
		"sandbox_process_changed",
		"sandbox_unavailable",
		"unauthorized":
		return true
	}
	return false
}
