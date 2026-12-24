# dreamlake-go

A Go client for DreamLake sandboxes. It covers the thirteen operations of the
`sandbox-pipe-v1` contract and uses only the standard library. Public source is
available; the first version tag, `v0.1.0`, is pending.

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
| `client.Sandboxes(namespace)` | `Capabilities` `Create` `Get` `List` `Stop` `Delete` |
| `.Processes(sandboxID)` | `Start` `Get` `List` `Connect` `Logs` `Wait` `Cancel` |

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
    HTTP/2 REFUSED_STREAM fixture tests all five mutation operations.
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

PTY, terminal size, stdin, runner bindings, automatic polling or pagination, and
every other DreamLake API.

## Install and golden loop

In an existing Go module, install the reviewed public source by exact revision:

```sh
go get github.com/dreamlake-ai/dreamlake-go@77f1269383939771899aca5867c800f4c4dcbb3d
go list -m github.com/dreamlake-ai/dreamlake-go
```

The first command resolves that revision to a Go pseudo-version. Once the
`v0.1.0` tag is published, the versioned command will be:

```sh
go get github.com/dreamlake-ai/dreamlake-go@v0.1.0
```

The tag is pending; do not treat the versioned command as available yet. For
local development, use `go mod edit -replace=github.com/dreamlake-ai/dreamlake-go=/absolute/path/to/dreamlake-go`.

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

## License

[MIT](LICENSE)

A malformed redirect Location can instead produce an `OutcomeUnknownError` before the SDK receives the response; it is never followed or retried. JSON input integers accept whole-number decimal and exponent spellings (such as `1.0` and `1e3`) within JavaScript’s safe integer range; outgoing bodies use canonical integer notation.
