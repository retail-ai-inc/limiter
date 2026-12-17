# limiter

Rate-limit server and Go SDK using persistent TCP and binary protocol v1. Rendezvous hashing assigns each canonical client ID to one owner's in-memory token bucket. The SDK batches checks and falls back to a conservative local mode during availability failures.

## Run

Requires Go 1.26.10 or newer.

```sh
make build
./bin/limiter -config env.json
```

```json
{
  "limiter": ":9090",
  "admin": ":9091",
  "rate": 100,
  "burst": 20
}
```

Each admitted check consumes one token. `rate` is tokens/second per client ID; `burst` is the maximum balance. Both must be positive and rate finite. Unknown configuration fields are rejected.

Upgrading from v0.1.0: rename `listenAddress` to `limiter` and `adminAddress` to `admin`. The TCP protocol remains v1.

TCP checks use port 9090; HTTP probes use port 9091 (`/healthz`, `/readyz`). SIGINT/SIGTERM stops checks and joins handlers before closing storage.

Build with `docker build -t limiter:local .`. [examples/k8s.yaml](examples/k8s.yaml) includes the Deployment, Service, and discovery RBAC; replace the image before deploying.

## SDK and discovery

```sh
go get github.com/retail-ai-inc/limiter@v0.3.0
```

Import `github.com/retail-ai-inc/limiter/client` and `github.com/retail-ai-inc/limiter/discovery`.

```go
cfg := client.Config{
    Rate: 100,
    Burst: 20,
    Discovery: discovery.Config{
        Type: "static",
        Timeout: "5ms",
        Targets: []string{"127.0.0.1:9090"},
    },
}
cfg.LocalFallback.MaxPossibleReplicas = 20 // Maximum simultaneous API/SDK instances.

lim, err := client.New(cfg)
if err != nil {
    return err
}
defer lim.Close()

decision, err := lim.Allow(ctx, canonicalClientID)
```

Reuse one client per API instance, match server/client rate and burst, and close the client after handlers drain. `Decision` contains `Allowed`, `Remaining`, `RetryAfterMs` and `Source` (`remote` or `localFallback`); `Stats()` provides aggregate counters. `Config.On` is an integration flag; `client.New` always creates an active client.

`discovery.timeout` is a Go duration string (for example, `"10ms"`), exposed as `Config.Discovery.Timeout` in Go. Omitted/empty uses **5 ms** per check, including queueing, batching and network I/O. It must be positive and greater than the batch wait (default 250 µs). Earlier caller deadlines still apply. `WithRequestTimeout` overrides a valid configuration in code. EndpointSlice API/watch timeouts are separate.

Upgrading from v0.2.1: move `requestTimeout` into `discovery` and rename it to `timeout`; in Go, use `cfg.Discovery.Timeout`.

- **Static:** individual instance addresses (`host:port`, `tcp://` or `tls://`). Every API needs the same membership; changes require a restart. Connect directly to owners.
- **Kubernetes:** `{"type":"k8s","targets":["api/bean-limiter"]}`. Run in-cluster with the example's `bean-gateway` service account and namespace EndpointSlice `get/list/watch` permissions. The Service port must be named `limiter`. The SDK watches ready, nonterminating pod endpoints, retains membership during API outages, and uses fallback before its initial list succeeds.

Kubernetes discovery uses plain TCP. Use trusted private networking and access controls; the server has no caller authentication. For static TLS, configure server `tlsCertFile`/`tlsKeyFile` and `tls://` targets. The SDK verifies certificates and hostnames; `client.WithTLSConfig` supplies custom trust.

## Defaults and failure behavior

| Setting | Default |
|---|---:|
| Decision budget, including queueing | 5 ms |
| Batch wait / maximum checks | 250 µs / 128 |
| Pending checks / connections per owner | 4,096 / 8 |
| Server connections / concurrent batches | 4,096 / 256 |
| Server / local bucket capacity | 1,000,000 / 100,000 |

Connections reuse one outstanding batch per socket. Availability failures trigger circuit breaking and non-consuming recovery probes. Failed or ambiguous checks are never replayed: the owner may already have consumed tokens.

Fallback refills at `rate / localFallback.maxPossibleReplicas`, with a burst of one per ID per SDK. Set that bound to all simultaneous **API/SDK instances**, including rolling-update overlap. Quota denials, malformed replies, rejected requests and caller cancellation do not grant fallback permission. Local bucket capacity exhaustion returns an error.

Buckets have no replication or persistence. Restarts, ownership changes, inconsistent membership and mixed remote/fallback operation can over-admit; this does not provide a strict global quota guarantee.

Server `maxConnections` overrides its connection cap. SDK options include `WithRequestTimeout`, `WithBatchWait`, `WithFallbackCapacity`, `WithProvider` and `WithDialContext`. The SDK owns supplied providers/connections; custom dialers must honor cancellation.

## Protocol v1

Integers are big-endian. Frames have an eight-byte header:

| Field | Bytes | Value |
|---|---:|---|
| Magic | 2 | ASCII `LM` |
| Version | 1 | `1` |
| Operation | 1 | Check `0x01`, ping `0x02`, replies `0x81`/`0x82` |
| Payload length | 4 | Excludes header; schema limits and a 1 MiB outer cap apply |

Checks contain a `uint16` count (1–128), then each UTF-8 identity as `uint16` byte length plus bytes (nonblank, at most 256 bytes). Repeated IDs consume separate tokens; the entire request is validated first.

Successful replies contain status `0`, a `uint16` count, and ordered entries: echoed identity, one-byte allowed flag, `uint64` remaining, `uint64` retry milliseconds. Allowed entries have zero retry delay; denials have a positive delay. Error replies contain only status `1` (invalid) or `2` (unavailable). Ping requests are empty; replies contain a status byte.

Unsupported versions or malformed headers close the connection. There is no downgrade, replay, or rollback of partially consumed batches. Keep server and SDK versions compatible.

## Development

```sh
make test
make vet
make bench
# Optional loopback TCP benchmark:
LIMITER_BENCH_TCP=1 go test -run '^$' -bench '^BenchmarkSDKTCP$' -benchmem ./client
```

## Contributing

We encourage all contributions to this repository! Please fork the repository or open an issue, make changes, and submit a pull request.
Note: All interactions here should conform to the [Code of Conduct](https://github.com/retail-ai-inc/sync/blob/main/CODE_OF_CONDUCT.md).

## Give a Star! ⭐

If you like or are using this project, please give it a **star**. Thanks!

License: [MIT](LICENSE).
