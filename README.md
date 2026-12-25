# dreamlake-go

A Go client for DreamLake sandboxes. It covers the thirteen operations of the
`sandbox-pipe-v1` contract and uses only the standard library. Version `v0.2.0`
adds [terminal byte input and resize](#terminals), for fifteen operations.
The `v0.3.0` release adds [bounded log iteration](#bounded-log-iteration) over
the existing log operation. The `v0.4.0` tag adds
[file references and byte ranges](#resource-references-and-ranges-v040),
for sixteen wire operations. The `v0.5.0` release combines
[pipe byte input and EOF](#pipe-input-v050), for eighteen, with
[bounded `Run`](#bounded-run-v050) over existing start/log operations.
`Run` adds no wire operation. These three methods are not part of `v0.4.0`.
The `v0.6.0` release adds [directory pages](#directory-pages-v060), for
nineteen wire operations. A fresh public `v0.6.0` installation passed the
LIST checks with standard Go proxy and signed checksum verification. These
generated local checks are separate from live-host or provider qualification.

`host-workspace` adds no isolation: a process runs on the enrolled host with
that host's access.

```go
client, err := dreamlake.NewClient(dreamlake.Options{
	Origin: "https://api.dreamlake.ai",
	Token:  token, // always explicit; no login file or variable is read
})
if err != nil {
	return err
}
processes := client.Sandboxes("my-namespace").Processes(sandboxID)

reply, err := processes.Start(ctx, dreamlake.StartInput{
	RequestID:  "build-42", // keep it: repeating it recovers the same process
	Generation: 1,
	Argv:       []string{"npm", "test"}, // no shell
}, nil)
if err != nil {
	return err
}
started, err := reply.Decode()
```

## Operations

| Family | Methods |
| --- | --- |
| `client.Sandboxes(namespace)` | `Capabilities` `Create` `Get` `List` `Stop` `Delete` `ReadResource` (v0.4.0) `ListResources` (v0.6.0) |
| `.Processes(sandboxID)` | `Start` `Get` `List` `Connect` `Logs` `Wait` `Cancel` `WriteTerminal` `ResizeTerminal` `WriteStdin` (v0.5.0) `CloseStdin` (v0.5.0) `Run` (v0.5.0) |

Both families only hold identifiers. `SandboxReference` and `ProcessReference`
store them as JSON; call `Validate` after reading one.

- Optional inputs are pointers, because an explicit zero differs from an absent
  value: `dreamlake.WaitQuery{TimeoutMs: new(0)}`.
- `Decode` gives a typed view and `JSON` the reply as sent. The client requires
  only a UTF-8 JSON object, so `Decode` can fail with `ErrUnexpectedShape` after
  a call that succeeded.
- Each log chunk's `Data` is its own base64 value. Decode each chunk, then join
  the bytes per stream. The log statuses `gap` and `unavailable` do not mean
  empty output.
- Inputs can also be read from JSON. Unknown fields, wrong types and `null` are
  then refused.

## Terminals

Available in `v0.2.0`; `v0.1.0` remains pipe-only. The Go client has been tested
against simulated replies on localhost, not against a DreamLake server or host.
Separate backend and native CLI selected-host evidence is not a live Go SDK test.

`StartInput.Terminal` runs the process on a terminal (PTY). Without it the
process runs on pipes, and the request is the same as before.

```go
reply, err := processes.Start(ctx, dreamlake.StartInput{
	RequestID:  "shell-7",
	Generation: 1,
	Argv:       []string{"bash", "-l"},
	Terminal:   &dreamlake.TerminalSize{Cols: 80, Rows: 24},
}, nil)
if err != nil {
	return err
}
started, err := reply.Decode()
if err != nil {
	return err
}

_, err = processes.WriteTerminal(ctx, started.Process.ID, dreamlake.TerminalWriteInput{
	Generation:  1,
	OperationID: "input-1", // keep it, with the exact input
	DataBase64:  base64.StdEncoding.EncodeToString([]byte("ls\n")),
}, nil)
if err != nil {
	return err
}

_, err = processes.ResizeTerminal(ctx, started.Process.ID, dreamlake.TerminalResizeInput{
	Generation:  1,
	OperationID: "resize-1",
	Cols:        160,
	Rows:        50,
}, nil)
```

- A size is 1 to 500 columns and 1 to 300 rows. `Process.Terminal` keeps the
  **initial** size after a resize. It is nil for a process on pipes and also if
  the server sent no such field; `Response.JSON` shows which.
- `Logs` returns a terminal's output as the single stream `pty`, already merged.
  Decode each chunk and join the bytes before reading them as text.
- One write is 1 to 16,384 raw bytes, which can include NUL and invalid UTF-8.
  `DataBase64` must be canonical padded standard base64. There is no end of
  input operation. Byte `0x04` is a control byte whose meaning depends on the program, not an EOF guarantee.
- `accepted` means that the host admitted the operation, not that the program
  read the input.
- Writes and resizes of a process share operation IDs. Reusing one with other
  content is refused by the server with status 409 and the fixed
  `HTTPError.Code` `sandbox_terminal_operation_conflict`.
- After an `*OutcomeUnknownError` the input may have been applied. The client
  does not send it again, choose a new ID or cancel. A new ID can apply the input
  twice.

## Errors

| Type | Meaning |
| --- | --- |
| `*NotSentError` | Refused locally. Nothing was applied. |
| `*HTTPError` | Non-2xx status, or a 2xx body that is not a JSON object. `Code` is a known sandbox code, `request_failed` or `invalid_response`. |
| `*OutcomeUnknownError` | No complete reply. **A mutation may have been applied.** |

`errors.Is` finds `context.Canceled` or `context.DeadlineExceeded` where they
apply. Ending a context ends the HTTP request only. It does not roll anything
back or cancel the process; that takes `Processes.Cancel`, and only a final
state confirms it.

No error holds the token, URL, input, response body or transport error. A
refusal can name an unknown field or an env variable.

After an unknown outcome of `Create` or `Start`, repeat the call with the same
request ID. A new ID can run the command twice.

## Transport

- Each method makes one SDK transport call, with no SDK retry loop or redirect
  following. A redirect with a valid Location is an `HTTPError`. Standard-library
  GET retries are possible as described below; mutations are not replayed after
  possible delivery.
- `net/http` itself can send a request again in two cases:
  - over HTTP/1, a **GET** whose reused connection closed before any reply. A
    mutation is not sent again in that case.
  - over HTTP/2, a read that the server reported as not processed. Mutations
    use non-replayable readers even when their wire body is empty. A local
    HTTP/2 REFUSED_STREAM fixture tests the seven released mutation operations and both new pipe mutations.
- `HTTPClient` is borrowed. Its `Transport` and `Timeout` apply, and its cookie
  jar and redirect policy do not. Only nil or a standard `*http.Transport` is
  accepted; opaque RoundTrippers are refused before network access. The SDK
  pins the resolved standard transport without changing or closing its pool.
  Caller-configured dial/TLS hooks remain the caller's responsibility. Without
  `HTTPClient`, the current standard `http.DefaultTransport` is used, including
  its proxy variables.
- A request has 30 seconds in total, plus the server-side wait of `Logs` and
  `Wait`. `RequestOptions.TransportTimeoutMs` replaces that limit, and an earlier
  context deadline still applies.
- At most 65,536 bytes of an error body are examined; a longer one gives
  `request_failed`. **A 2xx body has no size limit**, as in the Python and
  TypeScript clients.

## Not covered

Runner bindings, automatic pagination outside
`StreamLogs`, and every other DreamLake API.

## Install and golden loop

For the current release, use `go get github.com/dreamlake-ai/dreamlake-go@v0.6.0`
with normal Go proxy and checksum verification enabled. Its fresh public
installation matched all 24 module files to release source
[`35dbc479`](https://github.com/dreamlake-ai/dreamlake-go/commit/35dbc47928167c2eb7b2680bf78ebdd2da9035d6)
(tag object `381317ac4063c6dbd100dcad6e7e41364609b06f`). The installed LIST
suite passed 234 distinct cases (208 portable and 26 native) in both normal
and race modes; the modes are not additive. Each portable replay made 55 POSTs
and refused 153 inputs locally, including six Go numeric-lexical projections.

Earlier `v0.6.0` proxy/checksum 404 attempts remain closed. A fresh successor
passed after those public records became available, with standard signed
checksum verification and no source fallback. These checks used generated
local HTTP fixtures; they did not rerun the historical stdin/Run checks below.
The older release commands and results below are retained as historical evidence.

The `v0.4.0` tag includes `ReadResource` and bounded log iteration. A fresh
public-module installation passed on December 25, 2026, with standard Go proxy
and checksum verification enabled. Its 174 resource cases passed under the race
detector in an isolated external consumer:

```sh
go get github.com/dreamlake-ai/dreamlake-go@v0.4.0
go list -m github.com/dreamlake-ai/dreamlake-go
```

Keep normal Go checksum verification enabled. The first `v0.4.0` install
resolved the tag through Git but failed checksum verification with an
unknown-revision 404 before any installed tests. That attempt remains closed;
a fresh successor passed after public proxy and checksum records became
available. The earlier `v0.3.0` public installation remains unqualified after
404 responses. Tag existence alone does not establish public availability.

### v0.5.0: historical public installation and Gold Loop

A fresh private consumer installed public `v0.5.0` on December 25, 2026, using
the standard Go proxy and signed checksum database. All 22 module files matched
release source [`8b635681`](https://github.com/dreamlake-ai/dreamlake-go/commit/8b635681335ce16e9325fce00fb145b8ab49e940).
The installed stdin/Run suite passed 181 selected cases under the race detector;
the three Gold Loop checks include one overlap, for 183 distinct cases overall.

The initial proxy/checksum readiness check returned 404 and stopped before
installation. That closed attempt is retained; a fresh successor passed after
the public records became available. Use a fresh consumer directory and fresh
module/build caches for the commands below. Keep standard checksum verification
enabled; do not use a `replace`, vendor tree, private module bypass or a source
checkout fallback. The installed module must match the reviewed release source.

```sh
go mod init example.invalid/dreamlake-v050-check
export GOPROXY=https://proxy.golang.org,direct GOSUMDB=sum.golang.org
export GONOSUMDB= GOPRIVATE= GONOPROXY= GOENV=off GOWORK=off GOTOOLCHAIN=local
export GOPATH="$PWD/go" GOMODCACHE="$PWD/modcache" GOCACHE="$PWD/buildcache"
go get github.com/dreamlake-ai/dreamlake-go@v0.5.0
go list -m -json github.com/dreamlake-ai/dreamlake-go
go mod verify
go test -race -count=1 -timeout=30s -run '^(TestGoldenLoop|TestPipeInputWriteAcknowledgementBeforeEOFAndExplicitRepeat|TestRunSnapshotBeforeDispatch)$' github.com/dreamlake-ai/dreamlake-go
```

Require `Version` to be `v0.5.0`, no `Replace`, and verified module/go.mod
checksums before the tests. This credential-free installed Gold Loop first
checks an invalid ID with zero HTTP, then local capability discovery. It also
checks write acknowledgement before EOF, an explicit identical write repeat,
and one `Run` start followed by terminal logs with an invocation snapshot.
All HTTP is served by localhost fixtures; argv strings are never executed.
The fixtures join their clients and servers. A passing loop establishes these
installed SDK behaviors, not host execution or provider qualification.

The release gate separately retains the unchanged 84-case stdin and 64-case
Run corpora and their native controls. Source evidence includes 118 stdin
cases and 196 Run/neighbor cases, retained as separate evidence sets rather
than a new combined run.
Normal and race runs of the same cases are not distinct coverage. A failed
download or unknown result closes that attempt; do not bypass checksums or
repeat an installation automatically.

For local development, use `go mod edit -replace=github.com/dreamlake-ai/dreamlake-go=/absolute/path/to/dreamlake-go`.

From the SDK checkout, run the credential-free golden loop:

```sh
go test -run '^TestGoldenLoop$' -count=1 -v .
```

The test starts a localhost HTTP fixture, refuses an invalid sandbox ID with
zero requests, then calls `client.Sandboxes("lab").Capabilities(ctx, nil)` and
checks exactly one GET. It never contacts DreamLake or a provider. To check the
**fail → fix → repeat** loop, temporarily change the expected `"GET"` to `"POST"`
in `TestGoldenLoop`: the test fails. Restore `"GET"` and rerun to return to green.
Full conformance uses the same local-only approach.

## Development

```sh
gofmt -l . && go vet ./... && go test ./... && go test -race ./...
```

`go.mod` requires Go 1.26. Local checks used Go 1.27.5 on linux/amd64; the initial public
source passed normal CI on Go 1.26 and 1.27.

`testdata/sandbox-pipe-v1.json` is a byte copy of the shared corpus, checked by
SHA-256. The tests replay its 99 cases against a localhost server. In 13 of the
refusal cases the input cannot be written as a Go value, so it is refused while
it is read from JSON, before a method is called. Every case is mocked: this shows
what the client sends and returns, not what a server or host does. To write
evidence that is comparable with the TypeScript replay:

```sh
DREAMLAKE_CONFORMANCE_EVIDENCE=go-evidence.jsonl go test -run TestConformance .
```

`testdata/sandbox-pty-v1.json` is a byte copy of the shared terminal corpus, also
checked by SHA-256. `TestPTYConformance` replays its 111 cases in the same way.
In 7 of them the outcome differs from the TypeScript client; the requests do not.
Each is listed and asserted in `pty_conformance_test.go`:

| Reply | TypeScript | Go |
| --- | --- | --- |
| 2xx that is empty, HTML or truncated JSON (3) | returned as nothing or text | `invalid_response` |
| `terminal` with a string for a number (1) | returned | returned by `JSON`; `Decode` gives `ErrUnexpectedShape` |
| Non-2xx that is not JSON (1) | `api_error` | `request_failed` |
| Error code nested in an object (2) | code and retry hint exposed | `request_failed` |

Like the TypeScript client, this one does not check that a reply has the operation
ID that was sent.

## License

[MIT](LICENSE)

A malformed redirect Location can instead produce an `OutcomeUnknownError` before the SDK receives the response; it is never followed or retried. JSON input integers accept whole-number decimal and exponent spellings (such as `1.0` and `1e3`) within JavaScript’s safe integer range; outgoing bodies use canonical integer notation.

## Bounded log iteration

`Processes.StreamLogs` adds a local pull iterator over the existing `Logs` GET.
It is not a sixteenth wire operation. The exact source installation above
includes it; `v0.2.0` does not. No process is started or cancelled by iteration.

```go
stream, err := processes.StreamLogs(ctx, processID, dreamlake.LogStreamQuery{
    TotalTimeoutMs: 60_000, MaxPages: 100,
}, nil)
if err != nil { return err }
defer stream.Close()
for stream.Next() {
    rawPage := stream.Page().JSON() // unchanged JSON bytes; decode chunks separately
    _ = rawPage
}
if err := stream.Err(); err != nil { return err }
end := stream.End() // nil after an early Close or an error
_ = end
```

Construction checks and copies controls without HTTP. The monotonic budget
starts on the first `Next` and includes consumer pauses. `TotalTimeoutMs` is
1–300000, `MaxPages` is 1–1000, and optional `Cursor` is opaque, nonempty and at
most 256 UTF-16 units. Portable JSON input uses `totalTimeoutMs`, `maxPages` and
`cursor`; unknown fields are refused. `RequestOptions` is unchanged.

Each `Next` makes at most one SDK `Logs` call. There is no prefetch, output
accumulation, channel producer, SDK retry or cursor reset. It drains `hasMore`
with zero server wait, then uses at most 10 seconds of server wait within the
remaining budget and usual transport allowance. Immediate drained responses
are paced to 100ms, counting request and consumer time.

Unlike ordinary `Logs`, this iterator checks the exact process/sandbox,
stable generation, state and closed output/chunk envelope before yielding.
Other process metadata remains forward-compatible. Malformed control fields
give `ErrLogStreamResponseInvalid`; HTTP and transport errors keep their existing
types and sanitized values. The raw response and binary PTY chunk boundaries
are preserved. Changing decoded data or returned summary pointers cannot change
future reads.

`End` reports `terminal`, `page_limit`, `deadline`, `gap` or `unavailable`, with
pages, cursor and last state. Terminal output is drained first. Gap/unavailable
is yielded once and stops without reset. Empty output, literal `unknown` state
or a repeated cursor alone does not mean EOF. A page/time limit does not mean
the process completed, and a terminal leader does not prove its descendants
ended. An error or early `Close` does not fabricate a successful end summary.

The iterator is single-consumer. Cancel its supplied context to interrupt a
held `Next`, then wait for `Next` to return. Call `Close` between advances;
concurrent `Close`/`Next` is unsupported. Caller cancellation or an earlier
caller/request deadline remains an error. A failed read gives
`End.Reason == "deadline"` only when the transport preserves the iterator's
exact private deadline cause; intrinsic or obscured failures remain errors,
even when cleanup outlasts the total budget. Late successful output is discarded.
This does not recover an unknowable first cause from arbitrary transport hooks.
Local cancellation never
sends remote cancel. Existing net/http GET retry behavior and caller dial/TLS
hook limitations still apply: this is not a hard wall-time or pooled-transport
shutdown guarantee. Successful HTTP bodies remain unbounded as documented above.

`testdata/sandbox-log-stream-v1.json` is the exact 34-case portable corpus,
SHA-256 `6793372c4954e025b4505c3ac153a0f0c51e39631e8c2cfc2d4a24cdda26b394`.
`TestLogStreamPortableCorpus` exercises the public iterator over localhost HTTP
and retains one inherited error-dialect difference: HTTP403 string code
`sandbox_access_denied` is outside Go's existing allowlist and becomes
`request_failed`; TypeScript retains the original code. All request/page/end
expectations are unchanged. The actual Go transcript is therefore **not** the
TypeScript transcript hash. Set `DREAMLAKE_LOG_STREAM_EVIDENCE` to a task-local
path to write actual case hashes and a separate `.trace.json` of generated
requests, replies, pages and outcomes. Additional local tests cover held-body
cancellation, deadline distinctions, consumer pauses, input snapshots and early
close. These tests do not establish deployed host/provider behavior.


## Resource references and ranges (v0.4.0)

`Sandboxes.ReadResource` adds one read-only POST operation in the
`v0.4.0` tag. Its fresh public-module resource qualification passed. It observes an exported host
resource relative to the selected sandbox's current cwd; it does not start a
process, grant access, change consent or establish a clean/private filesystem.
The backend checks current owner, generation, host and export authority on each
call. A reference is neither an access grant nor a content snapshot.

```go
sandboxes := client.Sandboxes("my-namespace")
observed, err := sandboxes.ReadResource(ctx, sandboxID, dreamlake.ResourceInput{
    Kind: "reference", Generation: new(int64(1)), Path: new("output/report.txt"),
}, nil)
if err != nil { return err }
metadata, err := observed.Decode()
if err != nil { return err }
reply, err := sandboxes.ReadResource(ctx, sandboxID, dreamlake.ResourceInput{
    Kind: "read", Reference: &metadata.Reference,
    Offset: new(int64(0)), Length: new(int64(4096)),
}, nil)
if err != nil { return err }
part, err := reply.Decode()
if err != nil { return err }
_ = part.BytesBase64 // unchanged base64; no guessed text encoding or file write
```

The two input branches are closed. JSON input must have exactly `kind`,
`generation`, `path` or exactly `kind`, `reference`, `offset`, `length`; nested
references require every documented field. Unknown, null and inapplicable
fields are refused. Typed inputs use pointers where absence differs from an
explicit zero or empty string. `ResourceInput.Validate(sandboxID)` checks the
same values and matching sandbox identity without HTTP. Strings are not
normalized, URL-decoded or treated as filesystem paths on the client.

- Paths are relative UTF-8, at most 1024 bytes total and 255 bytes per component.
  Empty string means cwd. Absolute/dot/empty components, backslashes and C0/C1
  control characters refuse. Spaces, percent signs and ordinary Unicode remain.
- Generation is 1..2^53−1; offset and size are 0..2^53−1; length is 1..131072.
  Required zeroes must be present. Root IDs are 1–64 ASCII letters, digits,
  underscore or hyphen; revision tokens remain exact 64 lowercase hex strings.
- The request is validated and serialized before transport, using compact UTF-8
  without Go's default HTML escaping. The body has a 4096-byte defensive bound;
  valid closed inputs currently fit below it. Do not concurrently mutate inputs
  during validation; changes after transport starts cannot change sent bytes.
- Read replies contain the unchanged reference, offset, actual length and
  base64 bytes. Partial tails and zero-byte EOF are valid. Directory reads and
  beyond-size offsets are server refusals; the client never clamps a range.
- `JSON` retains the raw object. `Decode` remains a permissive typed view, not a
  new strict success-schema validator: missing fields stay zero/nil, unknown
  fields are ignored and incompatible types return `ErrUnexpectedShape`.

Seven additional fixed codes are preserved: `invalid_sandbox_resource_request`,
`invalid_sandbox_resource_range`, `sandbox_resource_changed`,
`sandbox_resources_unsupported`, `sandbox_resource_unavailable`,
`sandbox_resource_deadline` and `sandbox_resource_budget`. Existing 403
`sandbox_access_denied` still becomes `request_failed`; unknown codes remain
redacted. These are observations, so the create/start replay advice does **not**
apply. There is no public request ID or lookup, retry, polling, auto-refresh,
consent fallback or alternative host selection. After a lost reply a remote
read may have happened; an explicit later call is a new observation, not
idempotent recovery. Context cancellation and the existing request timeout
bound local HTTP work, not remote completion or a hard wall-clock cleanup bound.

`testdata/sandbox-resources-v1.json` is the unchanged 155-case shared corpus
(SHA-256 `3d3fd2d0226b7324aae92b2bfb31a7ed5eb868eeb2cee079f7ef15a8309818ae`).
`TestResourcePortableCorpus` uses the public API and local HTTP to check exact
POST/path/body/byte bounds, zero-request input refusals, responses and native
error dialects. Native controls cover held-body cancellation, caller/request
deadlines, snapshotting before dial, lost responses, redirects and ordinary
response decoding. All 155 corpus cases and 19 native cases also passed under
`-race` against a fresh public `v0.4.0` installation, with all 17 module file
pins matching the tagged source. These generated local fixtures establish
installed resource behavior, not live host/provider qualification.


## Pipe input (v0.5.0)

`Processes.WriteStdin` and `Processes.CloseStdin` target an existing piped
process. They use the reviewed backend PR [3130](https://github.com/dreamlake-ai/dreamlake-workspace/pull/3130)
contract at `8b820054f504c7cf826e95bc214d5edd113f2430`. These methods are published
in `v0.5.0` and passed fresh installed qualification against generated local HTTP
fixtures. This does not establish live Go SDK host/provider support or replace
checking the selected server and host capabilities. The historical `v0.4.0`
installation above remains unchanged.

```go
write, err := processes.WriteStdin(ctx, processID, dreamlake.PipeWriteInput{
    Generation: 1,
    OperationID: "input-1",
    DataBase64: "aGVsbG8K", // hello followed by LF
}, nil)
if err != nil {
    return err // do not proceed to EOF after an unknown write outcome
}
_ = write.JSON() // inspect the queued acknowledgement
_, err = processes.CloseStdin(ctx, processID, dreamlake.PipeCloseInput{
    Generation: 1,
    OperationID: "eof-1",
}, nil)
```

Await the write acknowledgement before requesting EOF if ordering matters.
An accepted write means queued bytes, and accepted close means queued EOF;
neither proves consumption, process exit, nor durable storage. These methods
never create a process or generation, infer IDs, fall back to terminal input,
retry, or cancel a process. An explicit same-ID repeat is only useful while
the original daemon retains that operation. An unknown outcome must not be
retried with a new ID. A conflicting payload under the same ID is refused.

Both IDs are lowercase 64-character hexadecimal. Generation is an integer
from 1 through 9007199254740991. Operation IDs match
`[A-Za-z0-9][A-Za-z0-9._:-]{0,127}`. A write contains 1–16384 decoded bytes
using canonical padded standard base64; CR, LF, whitespace, URL-safe and
noncanonical encodings are refused. There is no text encoding or newline
conversion. Portable input decoders reject extra fields, nulls and wrong
types; finite integral JSON numbers such as `1.0` and `1e0` are accepted.
Missing required fields and invalid native zero values are refused before HTTP.
A decoder failure leaves an existing input value unchanged.

Each call uses the existing one-POST transport. Cancellation before dispatch
is `NotSentError`; after dispatch, cancellation, timeout or a lost reply is
`OutcomeUnknownError`. `errors.Is` retains known context cancellation/deadline
causes. There is no rollback or automatic resend, including HTTP/2
REFUSED_STREAM. Existing fixed error codes and the eight reviewed stdin codes
are preserved; arbitrary or nested error text is sanitized to `request_failed`.

`Response[PipeResult].JSON()` preserves the successful JSON object exactly.
`Decode()` remains the existing optional typed view, not closed validation:
unknown/missing fields are tolerated and incompatible types return
`ErrUnexpectedShape`. In the two corpus responses containing generation
`1.0`, raw success is preserved while the optional `int64` view rejects that
spelling. Input whole-number normalization still succeeds.

`testdata/sandbox-pipe-input-v1.json` is the byte-identical 84-case portable
corpus (SHA-256 `2e962a105722598de167dc2c63c1ccfc58ab2dd26679bb75a472c32b7d6eff69`).
Public local HTTP replay checks exact request fields/identities, byte limits,
refusals, cancellation and unknown outcomes. Native controls exercise raw and
typed response views, all eight fixed codes, explicit repeats, ACK-before-EOF,
caller deadlines and HTTP/2 no-replay. These generated local checks do not
qualify a real provider or host. All earlier corpus files remain unchanged.

## Bounded Run (v0.5.0)

`Run` sends one explicit start, then observes sequential logs. Pass literal argv,
not a shell command string. All three local limits are required:

```go
result, err := processes.Run(ctx, dreamlake.StartInput{
    RequestID: "build-observe-42", Generation: 1,
    Argv: []string{"go", "test", "./..."},
}, dreamlake.RunLimits{
    TotalTimeoutMs: 60000, MaxPages: 100, MaxOutputBytes: 1048576,
}, nil)
if err != nil {
    var failed *dreamlake.RunError
    if errors.As(err, &failed) {
        // failed.Phase, Kind, optional Status and Progress are safe projections.
        // A nil Process means no validated ACK, not no remote effect.
    }
    return err
}
for _, chunk := range result.Output.Chunks {
    data, err := base64.StdEncoding.DecodeString(chunk.Data)
    if err != nil { return err }
    _ = data // preserve Stream and bytes; do not concatenate encoded strings
}
```

`RunLimits` accepts total milliseconds 1–300000, pages 1–1000 and retained
bytes 1–8388608. Its closed JSON decoder accepts whole literals such as `1.0`
and `1e0`, refusing booleans, fractions, null and extra keys. Existing input
integer decoders are unchanged. Inputs/options are snapshotted at call execution
before the first request; concurrent mutation during that initial copy is a Go
data race and is unsupported.

Reasons are `terminal`, `deadline`, `page_limit`, `output_limit`, `unknown`,
`gap` and `unavailable`. A nonzero exit is a terminal result. Complete means
terminal and drained with no truncation on any observed page. Unknown is not
terminal. Output remains ordered base64 chunks; it need not be UTF-8. A fetched
page counts toward the page limit, but is retained only as a whole if it fits.
On overflow the prior chunks/cursor remain unchanged; truncation stays sticky.
At most 128 chunks per page are accepted. These are retained-output bounds,
not bounds on the existing transport's JSON allocation.

The monotonic local budget includes start, reads and quiet-page pauses; it does
not replace `StartInput.TimeoutSeconds` on the host. Cleanup is joined and can
outlast the budget. Earlier request/client timeouts and caller cancellation
remain errors with safe context sentinel matching. Only positive own-deadline
provenance can turn a transport failure into a `deadline` result; an intrinsic
or obscured failure stays an error. Existing transport normalization can obscure
its original cause, so no universal first-cause or hard-wall guarantee is made.
Before a valid ACK, even own-budget expiry is a `RunError` with unknown start
outcome. Fixed error diagnostics never retain raw causes, URL, response body,
argv or env. Preflight failures use `NotSentError`.

There is no SDK retry, implicit stdin/EOF, wait/cancel/delete call or background
producer. Standard Go `http.Transport` can replay a headerless GET on a reused
connection: the Go 1.27.5 local corpus observed one such extra GET, separately
from the SDK dispatch count. Page limits bound SDK dispatches, not every physical
request made by a borrowed standard transport. The partial-body loss control
has one GET; neither loss case replays the start POST.

After unknown start, keep the exact request ID and input; `Run` neither derives
an ID nor retries. Explicit recovery via the same unchanged start is a separate
caller action. With known identity use existing observation or cancellation
methods explicitly. Local limits/errors never prove remote completion or child
cleanup and never terminate the remote process. These installed SDK APIs were
tested with local generated HTTP fixtures, not a live host/provider.


## Directory pages (v0.6.0)

`Sandboxes.ListResources` adds one read-only POST to the reviewed
`/namespaces/:namespace/sandboxes/:sandboxId/resources/list` contract. This is
available in the qualified public `v0.6.0` installation and absent from
`v0.5.0`. The installed LIST checks use local fixtures. Separate selected-host
backend acceptance passed an 18-call generated-file loop (three READs and five
LISTs, including stale-cursor refusal and cleanup); that loop did not use this
Go SDK and is not live Go SDK or provider qualification.

```go
sandboxes := client.Sandboxes("my-namespace")
input := dreamlake.ResourceListInput{
    Version: 1, Generation: 1, Path: "output", Cursor: nil,
}
reply, err := sandboxes.ListResources(ctx, sandboxID, input, nil)
if err != nil { return err }
page, err := reply.Decode()
if err != nil { return err }
if page.NextCursor != nil {
    input.Cursor = page.NextCursor // keep the exact returned tuple
    reply, err = sandboxes.ListResources(ctx, sandboxID, input, nil)
    if err != nil { return err }
    _ = reply.JSON() // another page; no automatic pagination
}
```

Each invocation validates and serializes one page before the transport call.
JSON input requires exactly `version`, `generation`, `path` and `cursor`;
`cursor` is explicitly null for the first page. A non-null cursor requires all
seven fields: `version`, `sandboxId`, `generation`, `path`, `rootId`,
`rootRevision` and `hostCursor`. Unknown, missing, wrong-null and mistyped fields
refuse before HTTP. `ResourceListInput.Validate(sandboxID)` also checks the
selected sandbox/generation/path tuple. Direct structs use `Cursor: nil` for
null and must set `Version: 1`; an empty path explicitly selects cwd.

The existing relative resource path rules and safe-integer generation limits
apply. The opaque host token matches ASCII
`[0-9]{1,4}:[0-9]{13}:[a-f0-9]{64}`; no expiry or authority is inferred from its
fields. List's typed `int64` JSON decoder refuses decimal/exponent spellings
such as `1.0` and `1e0`. The six corresponding portable cases are explicit Go
lexical projections, not skipped checks or server parser refusals. Other
operations retain their existing numeric decoders.

The nested cursor is copied before dispatch. Concurrent writes during this
initial copy are unsupported Go data races; mutations after dispatch cannot
change the sent body. Compact UTF-8 encoding avoids default HTML escaping.
JSON encoding counts toward the list-only 8192-byte bound; accepted closed
continuations fit below it, including escaped long paths. `ReadResource` keeps
its separate 4096-byte bound.

A normal page has at most 200 entries in UTF-8 byte order, unchanged by the
client. Size and modification time retain null as pointers, unsupported kinds
remain visible, and a null next cursor ends pagination. Names-based continuation
does not detect every metadata/content change. The directory and cursor are
neither access grants nor snapshots: the backend rechecks current authority and
root identity on every page. Unsupported entries grant no symlink traversal.
Obtain a fresh `ReadResource` reference before reading bytes; listing metadata
cannot be used to fabricate a file revision.

Three additional fixed error codes are preserved:
`sandbox_resource_cursor_invalid`, `sandbox_resource_directory_changed` and
`sandbox_resource_directory_too_large`. Unknown codes and the existing 403
mapping retain their safe transport behavior. There is no retry, cursor reset,
lookup, polling, consent fallback, process launch or alternative host selection.
A later explicit null-cursor request is a new observation. Cancellation or a
lost response may follow remote read work; neither proves remote cancellation.
Existing local context/request deadlines and joined cleanup give no hard-wall
or remote completion guarantee.

`Response.JSON()` preserves the successful object bytes. Optional `Decode()`
remains permissive: missing fields become zero/nil, unknown fields are ignored,
and incompatible types (including whole-float spellings for `int64` response
fields) return `ErrUnexpectedShape`. No stricter success validator is added.
The unchanged 208-case corpus is stored at
`testdata/sandbox-resource-list-v1.json` (SHA-256
`68c09ff9f88b83ecce29bf05ccbc1559b75230980cc44dff7818be3df1d492ed`).
Public local HTTP controls cover separate pages and fresh restart, exact compact
bodies, zero-request refusals, input snapshots, context/request deadlines,
partial-body loss, safe errors and deterministic early-abandon cleanup. Earlier
corpora and public installation evidence are unchanged.
