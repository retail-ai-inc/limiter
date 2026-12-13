# limiter

Go rate-limit server and SDK using persistent TCP and binary protocol v1. Each client ID has a token bucket on one owner, selected by rendezvous hashing. The SDK batches checks and uses conservative local fallback when the owner is unavailable.

## Run

Requires Go 1.26.10 or newer.

```sh
make build
./bin/limiter -config env.json
```

Server configuration:

```json
{
  "listenAddress": ":9090",
  "adminAddress": ":9091",
  "rate": 100,
  "burst": 20
}
```

`rate` is tokens per second per client ID. `burst` is the maximum accumulated tokens. Both must be positive, and rate must be finite. Every check consumes one token when available. Unknown server configuration fields are rejected.

TCP checks use port 9090. HTTP health probes use port 9091: `GET /healthz` for liveness and `GET /readyz` for readiness. SIGINT/SIGTERM stops checks, closes connections, and joins handlers before closing storage.

Build a container with `docker build -t limiter:local .`. [examples/k8s.yaml](examples/k8s.yaml) provides the Deployment, Service, and discovery RBAC. Assign the `bean-gateway` service account to your gateway Deployment. Kubernetes discovery uses the Service port named `limiter`; probes use the separate `admin` container port.

## SDK

```sh
go get github.com/retail-ai-inc/limiter@v0.1.0
```

Import `github.com/retail-ai-inc/limiter/client` and `github.com/retail-ai-inc/limiter/discovery`.

```go
cfg := client.Config{
    Rate: 100,
    Burst: 20,
    Discovery: discovery.Config{
        Type: "static",
        Targets: []string{"127.0.0.1:9090"},
    },
}
cfg.LocalFallback.MaxPossibleReplicas = 20

lim, err := client.New(cfg)
if err != nil {
    return err
}
defer lim.Close()

decision, err := lim.Allow(ctx, canonicalClientID)
```

Reuse one SDK client per gateway instance. Use matching rate/burst settings on server and gateways. `Decision` contains `Allowed`, `Remaining`, `RetryAfterMs`, and `Source` (`remote` or `localFallback`). `Stats()` provides aggregate decisions, denials, and errors. Close the SDK after application handlers drain. `Config.On` is an integration flag; calling `client.New` always constructs an active client.

Static targets are individual instance addresses, using `host:port`, `tcp://host:port`, or `tls://host:port`. Use the same membership in every gateway, without a load balancer between SDK and owners. Static membership changes require a client restart.

For Kubernetes, set discovery to `{"type":"k8s","targets":["api/bean-limiter"]}`. The SDK watches EndpointSlices, ignores unready/terminating endpoints, and retains the last good membership during API outages. Before the initial list completes, checks use fallback. Kubernetes discovery publishes plain TCP endpoints.

## Limits and fallback

| Default | Value |
|---|---:|
| Decision budget, including queueing | 5 ms |
| Batch wait / maximum checks | 250 µs / 128 |
| Pending checks / pooled connections per owner | 4,096 / 8 |
| Server connections / concurrent batches | 4,096 / 256 |
| Server / local bucket capacity | 1,000,000 / 100,000 |

Connections open only as concurrency requires; sequential traffic reuses one socket. Each connection has one outstanding batch. Three consecutive availability failures open the owner's circuit; non-consuming binary pings restore remote checks. Failed or ambiguous exchanges discard the socket and are never automatically replayed, since tokens may already have been consumed.

During availability failures, the local refill rate is `rate / localFallback.maxPossibleReplicas`, with a burst of one token per client ID per SDK. Include all simultaneous SDK instances and rolling-update overlap in that replica bound. Normal quota denials, malformed responses, rejected requests, and caller cancellation do not grant fallback permission. Capacity exhaustion returns an error instead of evicting active buckets.

Buckets are in memory, without replication or durable counters. Restart, changed ownership, inconsistent membership, and mixed remote/fallback operation can over-admit. This is a token bucket, not a strict global or rolling-window guarantee.

## TLS and configuration options

For static TLS targets, set `tlsCertFile` and `tlsKeyFile` on the server and use `tls://` addresses. The SDK verifies certificates and hostnames with system roots by default. `client.WithTLSConfig` supplies custom trust. Plain TCP requires a trusted private network with access controls; the server has no built-in caller authentication.

Server `maxConnections` overrides the connection cap. SDK options include `WithRequestTimeout`, `WithBatchWait`, `WithFallbackCapacity`, `WithProvider`, and `WithDialContext`. The SDK owns supplied providers and connections. Custom dialers must honor context cancellation. Keep server and SDK protocol versions compatible during deployment.

## Binary protocol v1

All integers are big endian. Every frame has an eight-byte header:

| Field | Bytes | Value |
|---|---:|---|
| Magic | 2 | ASCII `LM` |
| Version | 1 | `1` |
| Operation | 1 | Check `0x01`, ping `0x02`, check reply `0x81`, ping reply `0x82` |
| Payload length | 4 | Excludes header, capped by the v1 schema and a 1 MiB outer limit |

A check payload is a `uint16` count followed by identities encoded as `uint16` byte length and UTF-8 bytes. Batches contain 1–128 checks; IDs must be nonblank and at most 256 bytes. Repeated IDs are separate checks. The complete batch is validated before token consumption.

A successful check reply contains status `0`, a `uint16` count, then each echoed identity, a one-byte allowed flag, `uint64` remaining tokens, and `uint64` retry delay in milliseconds. Decisions follow request order. Allowed decisions have zero retry delay; denials have a positive delay. Error payloads contain only status `1` (invalid request) or `2` (unavailable). Ping has an empty request payload and a one-byte response status.

Unsupported versions and malformed headers close the connection. There is no version downgrade, replay, or transactional rollback after partial batch consumption.

## Development

```sh
make test
make vet
make bench
```

Tests include protocol fuzz seeds, TLS, failure recovery, lifecycle, discovery, and shared quotas. For real loopback TCP benchmarks:

```sh
LIMITER_BENCH_TCP=1 go test -run '^$' -bench '^BenchmarkSDKTCP$' -benchmem ./client
```

License: [MIT](LICENSE).
