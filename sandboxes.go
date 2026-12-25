package dreamlake

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// Limits checked before dispatch.
const (
	maxArgvItems          = 128
	maxItemBytes          = 8192
	maxEnvEntries         = 64
	maxCwdBytes           = 4096
	maxInputBytes         = 60_000
	defaultProcessSeconds = 600
	maxProcessSeconds     = 1800
	maxTerminalCols       = 500
	maxTerminalRows       = 300
	maxTerminalInputBytes = 16_384 // decoded bytes in one terminal write
	maxPageSize           = 100
	maxCursorUnits        = 256 // UTF-16 code units
	maxLogWaitMs          = 10_000
	defaultWaitMs         = 30_000
	maxWaitMs             = 30_000
	maxSafeInteger        = 1<<53 - 1
	defaultTransportMs    = 30_000
	maxTransportMs        = 1<<31 - 1
	waitOverheadMs        = 30_000 // record and access checks run outside a server-side wait
)

// SandboxState is active, stopping, stopped or deleted. Other values from a
// newer server are passed through.
type SandboxState string

// ProcessState is reserved, dispatching, starting, running, unknown, exited,
// cancelled, timed_out, failed or not_launched. "unknown" is not final: the
// process may be running, finished or never started.
type ProcessState string

// Target names one exact enrolled host.
type Target struct {
	Adapter      string `json:"adapter"` // "nymph-host"
	HostID       string `json:"hostId"`
	EnrollmentID string `json:"enrollmentId"`
}

// Enforcement states what the API adds on top of the host: nothing.
type Enforcement struct {
	OSSandbox       bool `json:"osSandbox"`
	PathContainment bool `json:"pathContainment"`
	ResourceLimits  bool `json:"resourceLimits"`
	NetworkPolicy   bool `json:"networkPolicy"`
}

// Persistence states who keeps files and process records.
type Persistence struct {
	Files          string `json:"files"`
	ProcessRecords string `json:"processRecords"`
}

// Sandbox is a durable record that groups processes on one host. It adds no
// isolation.
type Sandbox struct {
	ID              string       `json:"id"`
	NativeNamespace string       `json:"nativeNamespace"`
	Target          Target       `json:"target"`
	Mode            string       `json:"mode"`
	Cwd             string       `json:"cwd"`
	State           SandboxState `json:"state"`
	Generation      int64        `json:"generation"`
	Enforcement     Enforcement  `json:"enforcement"`
	Persistence     Persistence  `json:"persistence"`
	CreatedAt       string       `json:"createdAt"`
	UpdatedAt       string       `json:"updatedAt"`
	StoppedAt       *string      `json:"stoppedAt"`
	DeletedAt       *string      `json:"deletedAt"`
}

// ProcessTerminal describes the terminal a process was started on. A resize
// does not change it: the current size is not recorded.
type ProcessTerminal struct {
	Mode        string `json:"mode"` // "pty"
	InitialCols int64  `json:"initialCols"`
	InitialRows int64  `json:"initialRows"`
}

// Process is the recorded state of one process.
type Process struct {
	ID             string       `json:"id"`
	SandboxID      string       `json:"sandboxId"`
	Generation     int64        `json:"generation"`
	State          ProcessState `json:"state"`
	Reason         *string      `json:"reason"`
	ExitCode       *int64       `json:"exitCode"`
	Signal         *int64       `json:"signal"`
	TimeoutSeconds int64        `json:"timeoutSeconds"`
	// Terminal is nil for a process on pipes, and also if the server sent no
	// such field. Response.JSON keeps the difference between null and absent.
	Terminal *ProcessTerminal `json:"terminal,omitempty"`
	// LeaderTerminationConfirmed is about the started process, never its children.
	LeaderTerminationConfirmed bool    `json:"leaderTerminationConfirmed"`
	DescendantsMayRemain       bool    `json:"descendantsMayRemain"`
	CreatedAt                  string  `json:"createdAt"`
	DispatchedAt               *string `json:"dispatchedAt"`
	TerminalAt                 *string `json:"terminalAt"`
}

// LogChunk is one piece of output. Data is its own base64 value: decode each
// chunk, then join the bytes per stream. A process on a terminal has only "pty",
// where its output is already merged; the bytes need not be valid UTF-8, and a
// character or escape sequence can be split between chunks.
type LogChunk struct {
	Stream string `json:"stream"` // "stdout", "stderr" or "pty"
	Data   string `json:"data"`
}

// LogOutput has the chunk fields only if Status is "available". "gap" means
// that the cursor is past the retained output, and "unavailable" that the
// output could not be read; neither means empty output, and both set Reason.
type LogOutput struct {
	Status     string     `json:"status"`
	Reason     string     `json:"reason"`
	Encoding   string     `json:"encoding"`
	Chunks     []LogChunk `json:"chunks"`
	NextCursor string     `json:"nextCursor"`
	HasMore    bool       `json:"hasMore"`
	Truncated  bool       `json:"truncated"`
}

// TerminalOperation is the host's answer to one terminal write or resize.
type TerminalOperation struct {
	ID string `json:"id"` // the caller's OperationID
	// Status is "accepted" once the host admitted the operation. That does not
	// mean that the program read the input or reacted to the size.
	Status string `json:"status"`
}

// PipeOperation acknowledges queued bytes or EOF, not consumption or process exit.
type PipeOperation struct {
	ID     string `json:"id"`
	Status string `json:"status"` // "accepted"
}

// UnresolvedProcess is a process that a stop did not confirm as ended.
type UnresolvedProcess struct {
	ID    string       `json:"id"`
	State ProcessState `json:"state"`
}

// StopAccounting counts the sandbox's processes at a stop.
type StopAccounting struct {
	Total      int64               `json:"total"`
	Terminal   int64               `json:"terminal"`
	Unresolved []UnresolvedProcess `json:"unresolved"`
}

// AdapterLimits are the server's advertised limits for one adapter.
type AdapterLimits struct {
	ActiveProcesses         int64 `json:"activeProcesses"`
	ProcessReservations     int64 `json:"processReservations"`
	DefaultTimeoutSeconds   int64 `json:"defaultTimeoutSeconds"`
	MaxTimeoutSeconds       int64 `json:"maxTimeoutSeconds"`
	MaxInputBytes           int64 `json:"maxInputBytes"`
	DefaultPageSize         int64 `json:"defaultPageSize"`
	MaxPageSize             int64 `json:"maxPageSize"`
	MaxLogWaitMs            int64 `json:"maxLogWaitMs"`
	MaxLogBytes             int64 `json:"maxLogBytes"`
	MaxWaitMs               int64 `json:"maxWaitMs"`
	SharedAcrossHostBinding bool  `json:"sharedAcrossHostBinding"`
}

// AdapterCapabilities describes one supported adapter.
type AdapterCapabilities struct {
	Adapter     string        `json:"adapter"`
	Modes       []string      `json:"modes"`
	Enforcement Enforcement   `json:"enforcement"`
	Persistence Persistence   `json:"persistence"`
	Limits      AdapterLimits `json:"limits"`
}

// Capabilities is a fixed description of the API. No host was contacted.
type Capabilities struct {
	Adapters            []AdapterCapabilities `json:"adapters"`
	UnsupportedAdapters []string              `json:"unsupportedAdapters"`
	HostReadiness       string                `json:"hostReadiness"`
}

// Typed views of the replies.
type (
	// SandboxResult is the reply of Get and Delete.
	SandboxResult struct {
		Sandbox Sandbox `json:"sandbox"`
	}
	// CreateResult is the reply of Create. Created is false for a repeated request ID.
	CreateResult struct {
		Sandbox Sandbox `json:"sandbox"`
		Created bool    `json:"created"`
	}
	// StopResult is the reply of Stop.
	StopResult struct {
		Sandbox    Sandbox        `json:"sandbox"`
		Accounting StopAccounting `json:"accounting"`
	}
	// SandboxPage is the reply of List.
	SandboxPage struct {
		Sandboxes  []Sandbox `json:"sandboxes"`
		NextCursor *string   `json:"nextCursor"`
	}
	// ProcessResult is the reply of Processes.Get and Processes.Cancel.
	ProcessResult struct {
		Process Process `json:"process"`
	}
	// StartResult is the reply of Start. Created is false for a repeated request ID.
	StartResult struct {
		Process Process `json:"process"`
		Created bool    `json:"created"`
	}
	// ProcessList is the reply of Processes.List.
	ProcessList struct {
		Processes []Process `json:"processes"`
		HasMore   bool      `json:"hasMore"`
	}
	// ConnectResult is the reply of Connect.
	ConnectResult struct {
		Process   Process `json:"process"`
		LogCursor string  `json:"logCursor"`
	}
	// LogsResult is the reply of Logs.
	LogsResult struct {
		Process Process   `json:"process"`
		Output  LogOutput `json:"output"`
	}
	// TerminalResult is the reply of WriteTerminal and ResizeTerminal.
	TerminalResult struct {
		Process   Process           `json:"process"`
		Operation TerminalOperation `json:"operation"`
	}
	// PipeResult is the reply of WriteStdin and CloseStdin. JSON retains the raw object.
	PipeResult struct {
		Process   Process       `json:"process"`
		Operation PipeOperation `json:"operation"`
	}
	// WaitResult is the reply of Wait. TimedOut is about the wait, not the process.
	WaitResult struct {
		Process  Process `json:"process"`
		TimedOut bool    `json:"timedOut"`
	}
)

// Inputs. A nil pointer or map means absent, which differs from an explicit
// zero. Reading an input from JSON refuses unknown fields and wrong types with
// a NotSentError; ranges are checked by the call that uses the input.
type (
	// CreateInput describes a sandbox.
	CreateInput struct {
		// RequestID is stable and caller-owned. Repeat it to recover the same sandbox.
		RequestID string
		Target    Target
		Mode      string // "host-workspace"
		Cwd       string // absolute
		// OSSandbox can only be absent or false: no enforcement is available.
		OSSandbox *bool
	}
	// StartInput describes a process.
	StartInput struct {
		// RequestID is stable and caller-owned. Repeat it to recover the same
		// process; a new ID can run the command twice.
		RequestID  string
		Generation int64
		// Argv is passed as written. No shell is involved.
		Argv []string
		Cwd  *string
		Env  map[string]string
		// TimeoutSeconds is the process's own deadline on the host.
		TimeoutSeconds *int
		// Terminal runs the process on a terminal of this initial size. Without
		// it the process runs on pipes.
		Terminal *TerminalSize
	}
	// TerminalSize is a size in character cells.
	TerminalSize struct {
		Cols int // 1 to 500
		Rows int // 1 to 300
	}
	// TerminalWriteInput is input for a process started with a terminal.
	TerminalWriteInput struct {
		Generation int64
		// OperationID is stable and caller-owned, with the form of a RequestID.
		// Writes and resizes of a process share these IDs. The same ID with other
		// content is a conflict; a new ID can apply the input twice.
		OperationID string
		// DataBase64 is 1 to 16384 raw bytes in canonical padded standard base64,
		// as base64.StdEncoding.EncodeToString writes it. There is no end of
		// input operation: 0x04 is a program-dependent control byte, not an EOF guarantee.
		DataBase64 string
	}
	// PipeWriteInput queues raw bytes to an existing ordinary pipe process.
	PipeWriteInput struct {
		Generation int64
		// OperationID is caller-owned. Bytes and EOF share one retained ID space;
		// changing content conflicts, and a new ID can duplicate an unknown write.
		OperationID string
		// Canonical padded standard base64 of 1 to 16384 bytes.
		DataBase64 string
	}
	// PipeCloseInput queues EOF after preceding bytes; it never cancels the process.
	PipeCloseInput struct {
		Generation  int64
		OperationID string
	}
	// TerminalResizeInput is a new current size for a process's terminal.
	TerminalResizeInput struct {
		Generation  int64
		OperationID string // see TerminalWriteInput
		Cols        int    // 1 to 500
		Rows        int    // 1 to 300
	}
	// ListQuery selects a page of sandboxes.
	ListQuery struct {
		Limit  *int
		Cursor *string
	}
	// LogsQuery selects output.
	LogsQuery struct {
		Cursor *string
		// WaitMs is how long the host may wait for new output.
		WaitMs *int
	}
	// WaitQuery bounds a wait.
	WaitQuery struct {
		// TimeoutMs is how long the server watches. 0 answers from the recorded state.
		TimeoutMs *int
	}
	// RequestOptions are client-side only: they are not sent and do not affect
	// the process.
	RequestOptions struct {
		// TransportTimeoutMs limits the whole HTTP request, 1 to 2147483647.
		// The default is 30000, plus the server-side wait of Logs and Wait.
		TransportTimeoutMs *int64
	}
)

// SandboxReference is a plain identifier. It carries no token or permission.
type SandboxReference struct {
	Namespace string `json:"namespace"`
	SandboxID string `json:"sandboxId"`
}

// ProcessReference is a plain identifier. It carries no token or permission.
type ProcessReference struct {
	Namespace string `json:"namespace"`
	SandboxID string `json:"sandboxId"`
	ProcessID string `json:"processId"`
}

// Validate checks the identifiers. It does not contact a server.
func (r SandboxReference) Validate() error {
	if strings.TrimSpace(r.Namespace) == "" || !utf8.ValidString(r.Namespace) {
		return refuse("reference namespace must be a non-empty string")
	}
	return checkRecordID(r.SandboxID, "sandboxId")
}

// Validate checks the identifiers. It does not contact a server.
func (r ProcessReference) Validate() error {
	if err := (SandboxReference{r.Namespace, r.SandboxID}).Validate(); err != nil {
		return err
	}
	return checkRecordID(r.ProcessID, "processId")
}

// Sandboxes is the sandbox family of one namespace. It holds no remote state.
type Sandboxes struct {
	client *Client
	root   string
	err    error
}

// Processes is the process family of one sandbox. It holds no remote state.
type Processes struct {
	client *Client
	base   string
	err    error
}

// Sandboxes selects a namespace; one leading "@" is ignored. An invalid
// namespace is refused by each call.
func (c *Client) Sandboxes(namespace string) *Sandboxes {
	name := strings.TrimPrefix(namespace, "@")
	// A dot segment would address a different route.
	if strings.TrimSpace(name) == "" || name == "." || name == ".." || !utf8.ValidString(name) {
		return &Sandboxes{client: c, err: refuse("namespace must be a non-empty namespace name")}
	}
	return &Sandboxes{client: c, root: "/namespaces/" + segment(name) + "/sandboxes"}
}

func (s *Sandboxes) at(sandboxID string) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	return s.root + "/" + sandboxID, checkRecordID(sandboxID, "sandboxId")
}

// Capabilities returns a fixed description of the API. It contacts no host.
func (s *Sandboxes) Capabilities(ctx context.Context, options *RequestOptions) (*Response[Capabilities], error) {
	return call[Capabilities](ctx, s.client, "GET", s.root+"/capabilities", s.err, options)
}

// Create creates a sandbox, or recovers the one with the same request ID.
func (s *Sandboxes) Create(ctx context.Context, input CreateInput, options *RequestOptions) (*Response[CreateResult], error) {
	if s.err != nil {
		return nil, s.err
	}
	body, err := input.body()
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[CreateResult](ctx, s.client, request{method: "POST", path: s.root, body: body, timeoutMs: timeout})
}

// Get returns one sandbox.
func (s *Sandboxes) Get(ctx context.Context, sandboxID string, options *RequestOptions) (*Response[SandboxResult], error) {
	path, err := s.at(sandboxID)
	return call[SandboxResult](ctx, s.client, "GET", path, err, options)
}

// List returns one page.
func (s *Sandboxes) List(ctx context.Context, query ListQuery, options *RequestOptions) (*Response[SandboxPage], error) {
	if s.err != nil {
		return nil, s.err
	}
	var encoded params
	if err := encoded.integer("limit", query.Limit, 1, maxPageSize); err != nil {
		return nil, err
	}
	if err := encoded.cursor(query.Cursor); err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[SandboxPage](ctx, s.client, request{method: "GET", path: s.root, query: encoded.String(), timeoutMs: timeout})
}

// Stop refuses new starts and asks to cancel unfinished processes. Call it
// again to check again.
func (s *Sandboxes) Stop(ctx context.Context, sandboxID string, options *RequestOptions) (*Response[StopResult], error) {
	path, err := s.at(sandboxID)
	return call[StopResult](ctx, s.client, "POST", path+"/stop", err, options)
}

// Delete marks a stopped sandbox deleted. It removes no files or host records.
func (s *Sandboxes) Delete(ctx context.Context, sandboxID string, options *RequestOptions) (*Response[SandboxResult], error) {
	path, err := s.at(sandboxID)
	return call[SandboxResult](ctx, s.client, "DELETE", path, err, options)
}

// Processes selects a sandbox. An invalid ID is refused by each call.
func (s *Sandboxes) Processes(sandboxID string) *Processes {
	path, err := s.at(sandboxID)
	return &Processes{client: s.client, base: path + "/processes", err: err}
}

func (p *Processes) at(processID string) (string, error) {
	if p.err != nil {
		return "", p.err
	}
	return p.base + "/" + processID, checkRecordID(processID, "processId")
}

// Start starts a process, or recovers the one with the same request ID.
func (p *Processes) Start(ctx context.Context, input StartInput, options *RequestOptions) (*Response[StartResult], error) {
	if p.err != nil {
		return nil, p.err
	}
	body, err := input.body()
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[StartResult](ctx, p.client, request{method: "POST", path: p.base, body: body, timeoutMs: timeout})
}

// Run starts once and observes sequential logs within required local limits.
// It sends no implicit EOF or cancellation and never retries a start. Existing
// transport/context semantics apply; joined cleanup may outlast the deadline.
func (p *Processes) Run(ctx context.Context, input StartInput, limits RunLimits, options *RequestOptions) (*RunResult, error) {
	return run(ctx, p, input, limits, options)
}

// Get returns one process.
func (p *Processes) Get(ctx context.Context, processID string, options *RequestOptions) (*Response[ProcessResult], error) {
	path, err := p.at(processID)
	return call[ProcessResult](ctx, p.client, "GET", path, err, options)
}

// List returns the last recorded state of every process. It contacts no host.
func (p *Processes) List(ctx context.Context, options *RequestOptions) (*Response[ProcessList], error) {
	return call[ProcessList](ctx, p.client, "GET", p.base, p.err, options)
}

// Connect finds a known process and the cursor of its first output. It starts
// nothing.
func (p *Processes) Connect(ctx context.Context, processID string, options *RequestOptions) (*Response[ConnectResult], error) {
	path, err := p.at(processID)
	return call[ConnectResult](ctx, p.client, "GET", path+"/connect", err, options)
}

// Logs reads output once.
func (p *Processes) Logs(ctx context.Context, processID string, query LogsQuery, options *RequestOptions) (*Response[LogsResult], error) {
	path, err := p.at(processID)
	if err != nil {
		return nil, err
	}
	var encoded params
	if err := encoded.cursor(query.Cursor); err != nil {
		return nil, err
	}
	if err := encoded.integer("waitMs", query.WaitMs, 0, maxLogWaitMs); err != nil {
		return nil, err
	}
	wait := 0
	if query.WaitMs != nil {
		wait = *query.WaitMs
	}
	timeout, err := options.timeout(wait)
	if err != nil {
		return nil, err
	}
	return send[LogsResult](ctx, p.client, request{method: "GET", path: path + "/logs", query: encoded.String(), timeoutMs: timeout})
}

// Wait only watches. Neither its end nor ending ctx cancels the process.
func (p *Processes) Wait(ctx context.Context, processID string, query WaitQuery, options *RequestOptions) (*Response[WaitResult], error) {
	path, err := p.at(processID)
	if err != nil {
		return nil, err
	}
	var encoded params
	if err := encoded.integer("timeoutMs", query.TimeoutMs, 0, maxWaitMs); err != nil {
		return nil, err
	}
	wait := defaultWaitMs
	if query.TimeoutMs != nil {
		wait = *query.TimeoutMs
	}
	timeout, err := options.timeout(wait)
	if err != nil {
		return nil, err
	}
	return send[WaitResult](ctx, p.client, request{method: "GET", path: path + "/wait", query: encoded.String(), timeoutMs: timeout})
}

// Cancel asks the host to end the process. Only a final state confirms that it
// ended.
func (p *Processes) Cancel(ctx context.Context, processID string, options *RequestOptions) (*Response[ProcessResult], error) {
	path, err := p.at(processID)
	return call[ProcessResult](ctx, p.client, "POST", path+"/cancel", err, options)
}

// WriteTerminal sends raw bytes to a process started with a Terminal. An
// accepted operation was admitted by the host, not necessarily read by the
// program. After an unknown outcome nothing is sent again or cancelled; only
// the same input with the same OperationID refers to the same operation.
func (p *Processes) WriteTerminal(ctx context.Context, processID string, input TerminalWriteInput, options *RequestOptions) (*Response[TerminalResult], error) {
	return p.terminal(ctx, processID, "write", input.body, options)
}

// WriteStdin queues bytes to an existing ordinary pipe process, never a PTY.
// One POST, no retry or ID generation. An unknown outcome must not be resent
// under a new identity. Acceptance is not proof that the bytes were consumed.
func (p *Processes) WriteStdin(ctx context.Context, processID string, input PipeWriteInput, options *RequestOptions) (*Response[PipeResult], error) {
	return p.pipeInput(ctx, processID, "write", input.body, options)
}

// CloseStdin queues EOF; await write acknowledgements first when order matters.
// It does not wait for exit, cancel remotely, or recover an unknown operation.
func (p *Processes) CloseStdin(ctx context.Context, processID string, input PipeCloseInput, options *RequestOptions) (*Response[PipeResult], error) {
	return p.pipeInput(ctx, processID, "close", input.body, options)
}

func (p *Processes) pipeInput(ctx context.Context, processID, action string, encode func() ([]byte, error), options *RequestOptions) (*Response[PipeResult], error) {
	path, err := p.at(processID)
	if err != nil {
		return nil, err
	}
	body, err := encode()
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[PipeResult](ctx, p.client, request{method: "POST", path: path + "/stdin/" + action, body: body, timeoutMs: timeout})
}

// ResizeTerminal changes the current terminal size. The process record keeps
// its initial size. Outcomes and operation IDs are as for WriteTerminal.
func (p *Processes) ResizeTerminal(ctx context.Context, processID string, input TerminalResizeInput, options *RequestOptions) (*Response[TerminalResult], error) {
	return p.terminal(ctx, processID, "resize", input.body, options)
}

func (p *Processes) terminal(ctx context.Context, processID, action string, encode func() ([]byte, error), options *RequestOptions) (*Response[TerminalResult], error) {
	path, err := p.at(processID)
	if err != nil {
		return nil, err
	}
	body, err := encode()
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[TerminalResult](ctx, p.client, request{method: "POST", path: path + "/terminal/" + action, body: body, timeoutMs: timeout})
}

// call sends a request that has neither a query nor a body. err is the result
// of building path.
func call[T any](ctx context.Context, c *Client, method, path string, err error, options *RequestOptions) (*Response[T], error) {
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[T](ctx, c, request{method: method, path: path, timeoutMs: timeout})
}

func (o *RequestOptions) timeout(serverWaitMs int) (int64, error) {
	if o != nil && o.TransportTimeoutMs != nil {
		return *o.TransportTimeoutMs, checkRange("transportTimeoutMs", *o.TransportTimeoutMs, 1, maxTransportMs)
	}
	if serverWaitMs > 0 {
		return int64(serverWaitMs) + waitOverheadMs, nil
	}
	return defaultTransportMs, nil
}

// params is an encoded query in insertion order.
type params []string

func (p params) String() string { return strings.Join(p, "&") }

func (p *params) integer(name string, value *int, low, high int64) error {
	if value == nil {
		return nil
	}
	*p = append(*p, name+"="+strconv.Itoa(*value))
	return checkRange(name, int64(*value), low, high)
}

func (p *params) cursor(value *string) error {
	if value == nil {
		return nil
	}
	units := 0
	for _, r := range *value {
		units += utf16.RuneLen(r)
	}
	if units == 0 || units > maxCursorUnits || !utf8.ValidString(*value) {
		return refuse("cursor must be a non-empty string of at most %d characters", maxCursorUnits)
	}
	*p = append(*p, "cursor="+url.QueryEscape(*value))
	return nil
}

var (
	recordID  = regexp.MustCompile(`^[a-f0-9]{64}$`)
	objectID  = regexp.MustCompile(`^[a-f0-9]{24}$`)
	requestID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	envName   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	fieldName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
)

func checkRecordID(value, label string) error {
	if !recordID.MatchString(value) {
		return refuse("%s must be 64 lowercase hexadecimal characters", label)
	}
	return nil
}

func checkObjectID(value, label string) error {
	if !objectID.MatchString(value) {
		return refuse("%s must be 24 lowercase hexadecimal characters", label)
	}
	return nil
}

func checkRequestID(value, label string) error {
	if !requestID.MatchString(value) {
		return refuse("%s must be 1-128 letters, digits, '.', '_', ':' or '-', starting with a letter or digit", label)
	}
	return nil
}

func checkRange(label string, value, low, high int64) error {
	if value < low || value > high {
		return refuse("%s must be an integer from %d to %d", label, low, high)
	}
	return nil
}

func checkText(value, label string, maxBytes int) error {
	switch {
	case strings.Contains(value, "\x00"):
		return refuse("%s must not contain a NUL character", label)
	case !utf8.ValidString(value):
		return refuse("%s must be valid UTF-8 text", label)
	case len(value) > maxBytes:
		return refuse("%s must be at most %d bytes", label, maxBytes)
	}
	return nil
}

// checkSize checks a terminal size. prefix is "terminal." for a nested one.
func checkSize(cols, rows int, prefix string) error {
	if err := checkRange(prefix+"cols", int64(cols), 1, maxTerminalCols); err != nil {
		return err
	}
	return checkRange(prefix+"rows", int64(rows), 1, maxTerminalRows)
}

func appendSize(b []byte, cols, rows int) []byte {
	b = strconv.AppendInt(append(b, `"cols":`...), int64(cols), 10)
	return strconv.AppendInt(append(b, `,"rows":`...), int64(rows), 10)
}

func checkTerminalData(value string) error {
	encoding := base64.StdEncoding.Strict()
	// The length bounds the work. Even a strict decoder skips line breaks.
	if value != "" && len(value) <= encoding.EncodedLen(maxTerminalInputBytes) && !strings.ContainsAny(value, "\r\n") {
		if data, err := encoding.DecodeString(value); err == nil && len(data) <= maxTerminalInputBytes {
			return nil
		}
	}
	return refuse("dataBase64 must be 1 to %d bytes as canonical padded standard base64", maxTerminalInputBytes)
}

func checkDirectory(value string) error {
	if err := checkText(value, "cwd", maxCwdBytes); err != nil {
		return err
	}
	if !strings.HasPrefix(value, "/") {
		return refuse("cwd must be an absolute path")
	}
	return nil
}

func (in CreateInput) body() ([]byte, error) {
	if in.Target.Adapter != "nymph-host" {
		return nil, refuse(`target.adapter must be "nymph-host"`)
	}
	if in.Mode != "host-workspace" {
		return nil, refuse(`mode must be "host-workspace"`)
	}
	if in.OSSandbox != nil && *in.OSSandbox {
		return nil, refuse("osSandbox can only be false: no sandbox enforcement is available")
	}
	if err := checkRequestID(in.RequestID, "requestId"); err != nil {
		return nil, err
	}
	if err := checkObjectID(in.Target.HostID, "target.hostId"); err != nil {
		return nil, err
	}
	if err := checkObjectID(in.Target.EnrollmentID, "target.enrollmentId"); err != nil {
		return nil, err
	}
	if err := checkDirectory(in.Cwd); err != nil {
		return nil, err
	}
	b := appendString([]byte(`{"requestId":`), in.RequestID)
	b = appendString(append(b, `,"target":{"adapter":"nymph-host","hostId":`...), in.Target.HostID)
	b = appendString(append(b, `,"enrollmentId":`...), in.Target.EnrollmentID)
	b = appendString(append(b, `},"mode":"host-workspace","cwd":`...), in.Cwd)
	if in.OSSandbox != nil {
		b = append(b, `,"osSandbox":false`...)
	}
	return append(b, '}'), nil
}

func (in StartInput) body() ([]byte, error) {
	if err := checkRequestID(in.RequestID, "requestId"); err != nil {
		return nil, err
	}
	if err := checkRange("generation", in.Generation, 1, maxSafeInteger); err != nil {
		return nil, err
	}
	if len(in.Argv) == 0 || len(in.Argv) > maxArgvItems {
		return nil, refuse("argv must have 1 to %d strings", maxArgvItems)
	}
	b := appendString([]byte(`{"requestId":`), in.RequestID)
	b = strconv.AppendInt(append(b, `,"generation":`...), in.Generation, 10)
	b = append(b, `,"argv":[`...)
	for i, item := range in.Argv {
		if err := checkText(item, "argv["+strconv.Itoa(i)+"]", maxItemBytes); err != nil {
			return nil, err
		}
		if i > 0 {
			b = append(b, ',')
		}
		b = appendString(b, item)
	}
	b = append(b, ']')
	if in.Argv[0] == "" {
		return nil, refuse("argv[0] must not be empty")
	}
	if in.Cwd != nil {
		if err := checkDirectory(*in.Cwd); err != nil {
			return nil, err
		}
		b = appendString(append(b, `,"cwd":`...), *in.Cwd)
	}
	if in.Env != nil {
		if len(in.Env) > maxEnvEntries {
			return nil, refuse("env must have at most %d entries", maxEnvEntries)
		}
		b = append(b, `,"env":{`...)
		for i, name := range slices.Sorted(maps.Keys(in.Env)) {
			if !envName.MatchString(name) {
				return nil, refuse("env names must use letters, digits and '_', and must not start with a digit")
			}
			if err := checkText(in.Env[name], "env."+name, maxItemBytes); err != nil {
				return nil, err
			}
			if i > 0 {
				b = append(b, ',')
			}
			b = appendString(append(appendString(b, name), ':'), in.Env[name])
		}
		b = append(b, '}')
	}
	// The server measures the input with its default deadline filled in.
	const deadline = `,"timeoutSeconds":`
	size := len(b) + len(deadline) + len(strconv.Itoa(defaultProcessSeconds)) + 1
	if in.TimeoutSeconds != nil {
		if err := checkRange("timeoutSeconds", int64(*in.TimeoutSeconds), 1, maxProcessSeconds); err != nil {
			return nil, err
		}
		b = strconv.AppendInt(append(b, deadline...), int64(*in.TimeoutSeconds), 10)
		size = len(b) + 1
	}
	if in.Terminal != nil {
		if err := checkSize(in.Terminal.Cols, in.Terminal.Rows, "terminal."); err != nil {
			return nil, err
		}
		before := len(b)
		b = append(appendSize(append(b, `,"terminal":{`...), in.Terminal.Cols, in.Terminal.Rows), '}')
		size += len(b) - before
	}
	if size > maxInputBytes {
		return nil, refuse("process input must be at most %d bytes", maxInputBytes)
	}
	return append(b, '}'), nil
}

// operation starts the body of a terminal write or resize.
func operation(generation int64, operationID string) ([]byte, error) {
	if err := checkRange("generation", generation, 1, maxSafeInteger); err != nil {
		return nil, err
	}
	if err := checkRequestID(operationID, "operationId"); err != nil {
		return nil, err
	}
	b := strconv.AppendInt([]byte(`{"generation":`), generation, 10)
	return append(appendString(append(b, `,"operationId":`...), operationID), ','), nil
}

func (in TerminalWriteInput) body() ([]byte, error) {
	b, err := operation(in.Generation, in.OperationID)
	if err != nil {
		return nil, err
	}
	if err := checkTerminalData(in.DataBase64); err != nil {
		return nil, err
	}
	return append(appendString(append(b, `"dataBase64":`...), in.DataBase64), '}'), nil
}

func (in PipeWriteInput) body() ([]byte, error) {
	// The ordinary pipe byte grammar is exactly the terminal byte grammar.
	return (TerminalWriteInput{Generation: in.Generation, OperationID: in.OperationID, DataBase64: in.DataBase64}).body()
}

func (in PipeCloseInput) body() ([]byte, error) {
	b, err := operation(in.Generation, in.OperationID)
	if err != nil {
		return nil, err
	}
	// operation leaves a comma for fields that follow; EOF has no data field.
	b[len(b)-1] = '}'
	return b, nil
}

func (in TerminalResizeInput) body() ([]byte, error) {
	b, err := operation(in.Generation, in.OperationID)
	if err != nil {
		return nil, err
	}
	if err := checkSize(in.Cols, in.Rows, ""); err != nil {
		return nil, err
	}
	return append(appendSize(b, in.Cols, in.Rows), '}'), nil
}

// appendString writes valid UTF-8 as JSON.stringify does. encoding/json escapes
// U+2028 and U+2029, which would change the measured size.
func appendString(b []byte, value string) []byte {
	const hex = "0123456789abcdef"
	b = append(b, '"')
	for i := range len(value) {
		switch c := value[i]; c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\b':
			b = append(b, `\b`...)
		case '\f':
			b = append(b, `\f`...)
		case '\n':
			b = append(b, `\n`...)
		case '\r':
			b = append(b, `\r`...)
		case '\t':
			b = append(b, `\t`...)
		default:
			if c < 0x20 {
				b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
			} else {
				b = append(b, c)
			}
		}
	}
	return append(b, '"')
}

// segment encodes a path segment as encodeURIComponent does.
func segment(value string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := range len(value) {
		c := value[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-_.!~*'()", c) >= 0 {
			b.WriteByte(c)
		} else {
			b.Write([]byte{'%', hex[c>>4], hex[c&15]})
		}
	}
	return b.String()
}

// object is a JSON object read strictly. The first failure is kept.
type object struct {
	fields map[string]json.RawMessage
	err    error
}

func readObject(data []byte, label string, known ...string) *object {
	o := &object{}
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' || !json.Valid(data) || json.Unmarshal(data, &o.fields) != nil {
		o.err = refuse("%s must be a JSON object", label)
		return o
	}
	// encoding/json would silently replace both with U+FFFD.
	if !utf8.Valid(data) || hasLoneSurrogate(data) {
		o.err = refuse("%s must be valid Unicode text", label)
		return o
	}
	for _, name := range slices.Sorted(maps.Keys(o.fields)) {
		if slices.Contains(known, name) {
			continue
		}
		if !fieldName.MatchString(name) {
			o.err = refuse("%s does not accept an unknown field", label)
		} else {
			o.err = refuse("%s does not accept %q", label, name)
		}
		return o
	}
	return o
}

// hasLoneSurrogate looks for an unpaired \uD800-\uDFFF escape in valid JSON.
func hasLoneSurrogate(data []byte) bool {
	unit := func(i int) rune {
		if i+6 > len(data) || data[i] != '\\' || data[i+1] != 'u' {
			return -1
		}
		value, err := strconv.ParseUint(string(data[i+2:i+6]), 16, 16)
		if err != nil {
			return -1
		}
		return rune(value)
	}
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			continue
		}
		first := unit(i)
		switch {
		case first < 0:
			i++ // a two-character escape
		case !utf16.IsSurrogate(first):
			i += 5
		case utf16.DecodeRune(first, unit(i+6)) == utf8.RuneError:
			return true
		default:
			i += 11
		}
	}
	return false
}

// read decodes a field if it is present. null is not accepted for any field.
func read[T any](o *object, name, label, kind string) *T {
	raw, ok := o.fields[name]
	if !ok || o.err != nil {
		return nil
	}
	value := new(T)
	// JSON numbers use the same IEEE-754 integer semantics as the portable
	// contract. Canonical requests serialize the resulting integer as decimal.
	if _, integer := any(value).(*int); integer {
		var number float64
		if string(raw) != "null" && json.Unmarshal(raw, &number) == nil && math.Trunc(number) == number && math.Abs(number) <= maxSafeInteger {
			n := int64(number)
			v := int(n)
			if int64(v) == n {
				*any(value).(*int) = v
				return value
			}
		}
		o.err = refuse("%s must be %s", label, kind)
		return nil
	}
	if integer, ok := any(value).(*int64); ok {
		var number float64
		if string(raw) != "null" && json.Unmarshal(raw, &number) == nil && math.Trunc(number) == number && math.Abs(number) <= maxSafeInteger {
			*integer = int64(number)
			return value
		}
		o.err = refuse("%s must be %s", label, kind)
		return nil
	}
	if string(raw) == "null" || json.Unmarshal(raw, value) != nil {
		o.err = refuse("%s must be %s", label, kind)
		return nil
	}
	return value
}

func text(o *object, name, label string) string {
	if value := read[string](o, name, label, "a string"); value != nil {
		return *value
	}
	return ""
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (in *CreateInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "sandbox input", "requestId", "target", "mode", "cwd", "osSandbox")
	value := CreateInput{
		RequestID: text(o, "requestId", "requestId"),
		Mode:      text(o, "mode", "mode"),
		Cwd:       text(o, "cwd", "cwd"),
		OSSandbox: read[bool](o, "osSandbox", "osSandbox", "a boolean"),
	}
	if raw, ok := o.fields["target"]; ok && o.err == nil {
		o = readObject(raw, "target", "adapter", "hostId", "enrollmentId")
		value.Target = Target{
			Adapter:      text(o, "adapter", "target.adapter"),
			HostID:       text(o, "hostId", "target.hostId"),
			EnrollmentID: text(o, "enrollmentId", "target.enrollmentId"),
		}
	}
	return store(o, in, value)
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (in *StartInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "process input", "requestId", "generation", "argv", "cwd", "env", "timeoutSeconds", "terminal")
	value := StartInput{
		RequestID:      text(o, "requestId", "requestId"),
		Cwd:            read[string](o, "cwd", "cwd", "a string"),
		TimeoutSeconds: read[int](o, "timeoutSeconds", "timeoutSeconds", "an integer"),
	}
	if generation := read[int64](o, "generation", "generation", "an integer"); generation != nil {
		value.Generation = *generation
	}
	// Pointers, because encoding/json would read a null item as "".
	if argv := read[[]*string](o, "argv", "argv", "a list of strings"); argv != nil {
		for i, item := range *argv {
			if item == nil {
				o.err = refuse("argv[%d] must be a string", i)
				break
			}
			value.Argv = append(value.Argv, *item)
		}
	}
	if env := read[map[string]*string](o, "env", "env", "an object of strings"); env != nil {
		value.Env = make(map[string]string, len(*env))
		for name, item := range *env {
			if item == nil {
				o.err = refuse("env must be an object of strings")
				break
			}
			value.Env[name] = *item
		}
	}
	if raw, ok := o.fields["terminal"]; ok && o.err == nil {
		value.Terminal = new(TerminalSize)
		o.err = value.Terminal.UnmarshalJSON(raw)
	}
	return store(o, in, value)
}

// whole reads an integer. An absent one is 0, which the call refuses.
func whole[T int | int64](o *object, name, label string) T {
	if value := read[T](o, name, label, "an integer"); value != nil {
		return *value
	}
	return 0
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (s *TerminalSize) UnmarshalJSON(data []byte) error {
	o := readObject(data, "terminal", "cols", "rows")
	return store(o, s, TerminalSize{
		Cols: whole[int](o, "cols", "terminal.cols"),
		Rows: whole[int](o, "rows", "terminal.rows"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (in *TerminalWriteInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "terminal write input", "generation", "operationId", "dataBase64")
	return store(o, in, TerminalWriteInput{
		Generation:  whole[int64](o, "generation", "generation"),
		OperationID: text(o, "operationId", "operationId"),
		DataBase64:  text(o, "dataBase64", "dataBase64"),
	})
}

// UnmarshalJSON refuses unknown fields, null and wrong types without partial replacement.
// Required zero/missing values and semantic bounds are refused by WriteStdin.
func (in *PipeWriteInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "pipe write input", "generation", "operationId", "dataBase64")
	return store(o, in, PipeWriteInput{
		Generation:  whole[int64](o, "generation", "generation"),
		OperationID: text(o, "operationId", "operationId"),
		DataBase64:  text(o, "dataBase64", "dataBase64"),
	})
}

// UnmarshalJSON refuses unknown fields, null and wrong types without partial replacement.
// Required zero/missing values and semantic bounds are refused by CloseStdin.
func (in *PipeCloseInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "pipe close input", "generation", "operationId")
	return store(o, in, PipeCloseInput{
		Generation:  whole[int64](o, "generation", "generation"),
		OperationID: text(o, "operationId", "operationId"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (in *TerminalResizeInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "terminal resize input", "generation", "operationId", "cols", "rows")
	return store(o, in, TerminalResizeInput{
		Generation:  whole[int64](o, "generation", "generation"),
		OperationID: text(o, "operationId", "operationId"),
		Cols:        whole[int](o, "cols", "cols"),
		Rows:        whole[int](o, "rows", "rows"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (q *ListQuery) UnmarshalJSON(data []byte) error {
	o := readObject(data, "list query", "limit", "cursor")
	return store(o, q, ListQuery{
		Limit:  read[int](o, "limit", "limit", "an integer"),
		Cursor: read[string](o, "cursor", "cursor", "a string"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (q *LogsQuery) UnmarshalJSON(data []byte) error {
	o := readObject(data, "logs query", "cursor", "waitMs")
	return store(o, q, LogsQuery{
		Cursor: read[string](o, "cursor", "cursor", "a string"),
		WaitMs: read[int](o, "waitMs", "waitMs", "an integer"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (q *WaitQuery) UnmarshalJSON(data []byte) error {
	o := readObject(data, "wait query", "timeoutMs")
	return store(o, q, WaitQuery{TimeoutMs: read[int](o, "timeoutMs", "timeoutMs", "an integer")})
}

// UnmarshalJSON refuses unknown fields and wrong types.
func (o *RequestOptions) UnmarshalJSON(data []byte) error {
	from := readObject(data, "request options", "transportTimeoutMs")
	return store(from, o, RequestOptions{
		TransportTimeoutMs: read[int64](from, "transportTimeoutMs", "transportTimeoutMs", "an integer"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types. Call Validate as well.
func (r *SandboxReference) UnmarshalJSON(data []byte) error {
	o := readObject(data, "sandbox reference", "namespace", "sandboxId")
	return store(o, r, SandboxReference{
		Namespace: text(o, "namespace", "reference namespace"),
		SandboxID: text(o, "sandboxId", "sandboxId"),
	})
}

// UnmarshalJSON refuses unknown fields and wrong types. Call Validate as well.
func (r *ProcessReference) UnmarshalJSON(data []byte) error {
	o := readObject(data, "process reference", "namespace", "sandboxId", "processId")
	return store(o, r, ProcessReference{
		Namespace: text(o, "namespace", "reference namespace"),
		SandboxID: text(o, "sandboxId", "sandboxId"),
		ProcessID: text(o, "processId", "processId"),
	})
}

func store[T any](o *object, to *T, value T) error {
	if o.err != nil {
		return o.err
	}
	*to = value
	return nil
}

// ResourceReference is an observation of an exported host resource, not an
// access grant or a filesystem snapshot. Revisions are opaque server tokens.
// Size is required, including an explicit zero. Validate before reusing a
// decoded reference; ReadResource does this automatically.
type ResourceReference struct {
	Version      int64  `json:"version"`
	SandboxID    string `json:"sandboxId"`
	Generation   int64  `json:"generation"`
	Path         string `json:"path"`
	RootID       string `json:"rootId"`
	RootRevision string `json:"rootRevision"`
	FileRevision string `json:"fileRevision"`
	Kind         string `json:"kind"`
	Size         *int64 `json:"size"`
}

// ResourceInput is a closed union. Kind "reference" requires Generation and
// Path only; kind "read" requires Reference, Offset and Length only. Pointers
// distinguish an absent field from an explicit empty path or zero offset.
// JSON decoding and method validation reject unknown, null and
// branch-inapplicable fields.
type ResourceInput struct {
	Kind       string             `json:"kind"`
	Generation *int64             `json:"generation,omitempty"`
	Path       *string            `json:"path,omitempty"`
	Reference  *ResourceReference `json:"reference,omitempty"`
	Offset     *int64             `json:"offset,omitempty"`
	Length     *int64             `json:"length,omitempty"`
}

// ResourceResult is a typed view, not a success-schema validator. Reference
// mode returns only Reference. Read mode also returns Offset, Length (actual
// bytes, possibly zero at EOF) and BytesBase64, unchanged from the server.
type ResourceResult struct {
	Reference   ResourceReference `json:"reference"`
	Offset      *int64            `json:"offset,omitempty"`
	Length      *int64            `json:"length,omitempty"`
	BytesBase64 *string           `json:"bytesBase64,omitempty"`
}

var resourceRootID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func resourcePath(path string) error {
	if !utf8.ValidString(path) || len(path) > 1024 || strings.ContainsFunc(path, func(r rune) bool {
		return r == '\\' || r < 0x20 || r >= 0x7f && r <= 0x9f
	}) {
		return refuse("resource path must be safe UTF-8 relative text of at most 1024 bytes")
	}
	if path != "" {
		for part := range strings.SplitSeq(path, "/") {
			if part == "" || part == "." || part == ".." || len(part) > 255 {
				return refuse("resource path components must be nonempty, at most 255 bytes and not dot segments")
			}
		}
	}
	return nil
}

// Validate checks the closed reference's values without contacting a server.
// It does not establish current authority or that the resource is unchanged.
func (r ResourceReference) Validate() error {
	if r.Version != 1 {
		return refuse("resource reference version must be 1")
	}
	if err := checkRecordID(r.SandboxID, "reference.sandboxId"); err != nil {
		return err
	}
	if err := checkRange("reference.generation", r.Generation, 1, maxSafeInteger); err != nil {
		return err
	}
	if err := resourcePath(r.Path); err != nil {
		return err
	}
	if !resourceRootID.MatchString(r.RootID) {
		return refuse("reference.rootId must be 1-64 letters, digits, '_' or '-'")
	}
	if !recordID.MatchString(r.RootRevision) || !recordID.MatchString(r.FileRevision) {
		return refuse("resource revisions must be 64 lowercase hexadecimal characters")
	}
	if r.Kind != "file" && r.Kind != "directory" {
		return refuse("reference.kind must be file or directory")
	}
	if r.Size == nil {
		return refuse("reference.size is required")
	}
	return checkRange("reference.size", *r.Size, 0, maxSafeInteger)
}

// Validate checks the selected union branch and reference/route identity. It
// does not refresh a stale reference or clamp a range to the observed size.
func (in ResourceInput) Validate(sandboxID string) error {
	if err := checkRecordID(sandboxID, "sandboxId"); err != nil {
		return err
	}
	switch in.Kind {
	case "reference":
		if in.Generation == nil || in.Path == nil || in.Reference != nil || in.Offset != nil || in.Length != nil {
			return refuse("reference input requires only kind, generation and path")
		}
		if err := checkRange("generation", *in.Generation, 1, maxSafeInteger); err != nil {
			return err
		}
		return resourcePath(*in.Path)
	case "read":
		if in.Reference == nil || in.Offset == nil || in.Length == nil || in.Generation != nil || in.Path != nil {
			return refuse("read input requires only kind, reference, offset and length")
		}
		if err := in.Reference.Validate(); err != nil {
			return err
		}
		if in.Reference.SandboxID != sandboxID {
			return refuse("reference.sandboxId must match the selected sandbox")
		}
		if err := checkRange("offset", *in.Offset, 0, maxSafeInteger); err != nil {
			return err
		}
		return checkRange("length", *in.Length, 1, 131072)
	default:
		return refuse("resource kind must be reference or read")
	}
}

// resourceBody serializes before dispatch, using the existing compact UTF-8
// writer: no HTML or U+2028/U+2029 escaping that would inflate the byte bound.
func (in ResourceInput) resourceBody(sandboxID string) ([]byte, error) {
	if err := in.Validate(sandboxID); err != nil {
		return nil, err
	}
	var b []byte
	if in.Kind == "reference" {
		b = strconv.AppendInt([]byte(`{"kind":"reference","generation":`), *in.Generation, 10)
		b = appendString(append(b, `,"path":`...), *in.Path)
	} else {
		r := *in.Reference
		b = appendString([]byte(`{"kind":"read","reference":{"version":1,"sandboxId":`), r.SandboxID)
		b = strconv.AppendInt(append(b, `,"generation":`...), r.Generation, 10)
		b = appendString(append(b, `,"path":`...), r.Path)
		b = appendString(append(b, `,"rootId":`...), r.RootID)
		b = appendString(append(b, `,"rootRevision":`...), r.RootRevision)
		b = appendString(append(b, `,"fileRevision":`...), r.FileRevision)
		b = appendString(append(b, `,"kind":`...), r.Kind)
		b = strconv.AppendInt(append(b, `,"size":`...), *r.Size, 10)
		b = strconv.AppendInt(append(b, `},"offset":`...), *in.Offset, 10)
		b = strconv.AppendInt(append(b, `,"length":`...), *in.Length, 10)
	}
	b = append(b, '}')
	if len(b) > 4096 {
		return nil, refuse("resource input must be at most 4096 UTF-8 bytes")
	}
	return b, nil
}

// ReadResource makes one read-only POST for a reference or range. No request ID,
// retry, polling, consent fallback or stale-reference refresh is exposed. A
// transport failure can leave a remote observation without a returned result.
// Cancellation ends the local request, not necessarily remote work.
func (s *Sandboxes) ReadResource(ctx context.Context, sandboxID string, input ResourceInput, options *RequestOptions) (*Response[ResourceResult], error) {
	path, err := s.at(sandboxID)
	if err != nil {
		return nil, err
	}
	body, err := input.resourceBody(sandboxID)
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[ResourceResult](ctx, s.client, request{method: "POST", path: path + "/resources/read", body: body, timeoutMs: timeout})
}

// UnmarshalJSON checks the exact input grammar, preserving required zeroes.
// Result.Decode remains the usual permissive typed response view; it does not
// use this input decoder or impose a new strict success schema.
func (in *ResourceInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "resource input", "kind", "generation", "path", "reference", "offset", "length")
	if o.err != nil {
		return refuse("resource input must be a valid closed JSON object")
	}
	value := ResourceInput{
		Kind:       text(o, "kind", "kind"),
		Generation: read[int64](o, "generation", "generation", "an integer"),
		Path:       read[string](o, "path", "path", "a string"),
		Offset:     read[int64](o, "offset", "offset", "an integer"),
		Length:     read[int64](o, "length", "length", "an integer"),
	}
	if raw, ok := o.fields["reference"]; ok && o.err == nil {
		r := readObject(raw, "resource reference", "version", "sandboxId", "generation", "path", "rootId", "rootRevision", "fileRevision", "kind", "size")
		if r.err != nil {
			return refuse("resource reference must be a valid closed JSON object")
		}
		for _, key := range []string{"version", "sandboxId", "generation", "path", "rootId", "rootRevision", "fileRevision", "kind", "size"} {
			if _, present := r.fields[key]; !present && r.err == nil {
				r.err = refuse("reference.%s is required", key)
			}
		}
		value.Reference = &ResourceReference{
			Version:      whole[int64](r, "version", "reference.version"),
			SandboxID:    text(r, "sandboxId", "reference.sandboxId"),
			Generation:   whole[int64](r, "generation", "reference.generation"),
			Path:         text(r, "path", "reference.path"),
			RootID:       text(r, "rootId", "reference.rootId"),
			RootRevision: text(r, "rootRevision", "reference.rootRevision"),
			FileRevision: text(r, "fileRevision", "reference.fileRevision"),
			Kind:         text(r, "kind", "reference.kind"),
			Size:         read[int64](r, "size", "reference.size", "an integer"),
		}
		o.err = r.err
	}
	return store(o, in, value)
}

// ResourceDirectory identifies one observed exported directory. It is not an
// access grant or a content snapshot; each page is reauthorized by the server.
type ResourceDirectory struct {
	Version      int64  `json:"version"`
	SandboxID    string `json:"sandboxId"`
	Generation   int64  `json:"generation"`
	Path         string `json:"path"`
	RootID       string `json:"rootId"`
	RootRevision string `json:"rootRevision"`
}

// ResourceListCursor is an opaque continuation bound to the exact selected
// sandbox, generation, path and server root. Its timestamp is not a local lease.
type ResourceListCursor struct {
	Version      int64  `json:"version"`
	SandboxID    string `json:"sandboxId"`
	Generation   int64  `json:"generation"`
	Path         string `json:"path"`
	RootID       string `json:"rootId"`
	RootRevision string `json:"rootRevision"`
	HostCursor   string `json:"hostCursor"`
}

// ResourceListInput selects one page. Cursor=nil explicitly sends null for the
// first page; JSON decoding requires all four fields, including path and cursor.
// Integer JSON fields use encoding/json's int64 grammar (not 1.0 or 1e0).
type ResourceListInput struct {
	Version    int64               `json:"version"`
	Generation int64               `json:"generation"`
	Path       string              `json:"path"`
	Cursor     *ResourceListCursor `json:"cursor"`
}

// ResourceListEntry is directory metadata, not a file reference. Unsupported
// entries do not grant symlink traversal. Nullable metadata stays nullable.
type ResourceListEntry struct {
	Name         string `json:"name"`
	Kind         string `json:"kind"` // "file", "directory" or "unsupported"
	Size         *int64 `json:"size"`
	ModifiedAtMs *int64 `json:"modifiedAtMs"`
}

// ResourceListResult is the usual permissive typed response view. JSON retains
// all original response bytes; Decode is not a new success-schema validator.
// A normal page has at most 200 entries in UTF-8 byte order. NextCursor=nil ends
// listing; callers explicitly request further pages without automatic retries.
type ResourceListResult struct {
	Directory  ResourceDirectory   `json:"directory"`
	Entries    []ResourceListEntry `json:"entries"`
	NextCursor *ResourceListCursor `json:"nextCursor"`
}

var resourceHostCursor = regexp.MustCompile(`^[0-9]{1,4}:[0-9]{13}:[a-f0-9]{64}$`)

// Validate checks input syntax and selected identity, not host state or authority.
func (in ResourceListInput) Validate(sandboxID string) error {
	if err := checkRecordID(sandboxID, "sandboxId"); err != nil {
		return err
	}
	if in.Version != 1 {
		return refuse("resource list version must be 1")
	}
	if err := checkRange("generation", in.Generation, 1, maxSafeInteger); err != nil {
		return err
	}
	if err := resourcePath(in.Path); err != nil {
		return err
	}
	if c := in.Cursor; c != nil {
		if c.Version != 1 || c.SandboxID != sandboxID || c.Generation != in.Generation || c.Path != in.Path {
			return refuse("resource list cursor must match the selected version, sandbox, generation and path")
		}
		if !resourceRootID.MatchString(c.RootID) || !recordID.MatchString(c.RootRevision) || !resourceHostCursor.MatchString(c.HostCursor) {
			return refuse("resource list cursor root or host token is invalid")
		}
	}
	return nil
}

// listBody snapshots the caller's cursor and serializes before transport await.
// Concurrent caller mutation during the call remains a caller data race.
func (in ResourceListInput) listBody(sandboxID string) ([]byte, error) {
	if in.Cursor != nil {
		cursor := *in.Cursor
		in.Cursor = &cursor
	}
	if err := in.Validate(sandboxID); err != nil {
		return nil, err
	}
	b := strconv.AppendInt([]byte(`{"version":1,"generation":`), in.Generation, 10)
	b = appendString(append(b, `,"path":`...), in.Path)
	b = append(b, `,"cursor":`...)
	if c := in.Cursor; c != nil {
		b = appendString(append(b, `{"version":1,"sandboxId":`...), c.SandboxID)
		b = strconv.AppendInt(append(b, `,"generation":`...), c.Generation, 10)
		b = appendString(append(b, `,"path":`...), c.Path)
		b = appendString(append(b, `,"rootId":`...), c.RootID)
		b = appendString(append(b, `,"rootRevision":`...), c.RootRevision)
		b = appendString(append(b, `,"hostCursor":`...), c.HostCursor)
		b = append(b, '}')
	} else {
		b = append(b, "null"...)
	}
	b = append(b, '}')
	if len(b) > 8192 {
		return nil, refuse("resource list input must be at most 8192 UTF-8 bytes")
	}
	return b, nil
}

// ListResources makes one read-only POST for one directory page. It never
// retries, resets a stale cursor, paginates or changes host/process state.
// Cancellation ends observation, not proof of remote work cancellation.
func (s *Sandboxes) ListResources(ctx context.Context, sandboxID string, input ResourceListInput, options *RequestOptions) (*Response[ResourceListResult], error) {
	path, err := s.at(sandboxID)
	if err != nil {
		return nil, err
	}
	body, err := input.listBody(sandboxID)
	if err != nil {
		return nil, err
	}
	timeout, err := options.timeout(0)
	if err != nil {
		return nil, err
	}
	return send[ResourceListResult](ctx, s.client, request{method: "POST", path: path + "/resources/list", body: body, timeoutMs: timeout})
}

// UnmarshalJSON requires the closed input and nested cursor, retaining the old
// value on refusal. It is input-only: response cursor decoding stays permissive.
func (in *ResourceListInput) UnmarshalJSON(data []byte) error {
	o := readObject(data, "resource list input", "version", "generation", "path", "cursor")
	if o.err != nil {
		return refuse("resource list input must be a valid closed object")
	}
	for _, key := range []string{"version", "generation", "path", "cursor"} {
		raw, ok := o.fields[key]
		if !ok || (key != "cursor" && bytes.Equal(bytes.TrimSpace(raw), []byte("null"))) {
			return refuse("resource list input requires version, generation, path and nullable cursor")
		}
	}
	if raw := o.fields["cursor"]; !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		keys := []string{"version", "sandboxId", "generation", "path", "rootId", "rootRevision", "hostCursor"}
		c := readObject(raw, "resource list cursor", keys...)
		if c.err != nil {
			return refuse("resource list cursor must be a valid closed object")
		}
		for _, key := range keys {
			value, ok := c.fields[key]
			if !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return refuse("resource list cursor requires every non-null field")
			}
		}
	}
	type inputView ResourceListInput
	var value inputView
	if json.Unmarshal(data, &value) != nil {
		return refuse("resource list input fields have invalid types")
	}
	*in = ResourceListInput(value)
	return nil
}
