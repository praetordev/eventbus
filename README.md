# eventbus

The durable message bus that moves Praetor's domain events between services.

`eventbus` is the transport counterpart to [`events`](https://github.com/praetordev/events):
`events` defines the message *types* (execution requests, job events, log chunks);
`eventbus` is the bus that publishes and consumes them. It is backed by NATS
JetStream, but that broker choice is an implementation detail — callers depend
only on the publish/consume surface and the `events.*` types.

```go
bus, err := eventbus.NewBus(os.Getenv("NATS_URL")) // or eventbus.DefaultURL
if err != nil {
    log.Fatal(err)
}
defer bus.Close()

// Producers
bus.PublishExecutionRequest(req)
bus.PublishJobEvent(evt)
bus.PublishLogChunk(chunk)

// Consumers
launches, _ := bus.SubscribeToExecutionRequests()   // durable pull consumer
bus.ConsumeJobEvents(func(e events.JobEvent) error { ... })   // ack-after-commit
bus.ConsumeLogChunks(func(c events.LogChunk) error { ... })
```

## Durability guarantees

Two file-backed JetStream streams underpin the resilience contract:

- **`PRAETOR_REQUESTS`** (work-queue, dedup window) — a job launch published while
  no executor is connected is retained until one consumes and acks it; a
  re-published launch is stored once. The executor binds a durable **pull**
  consumer so a saturated worker pool never triggers redelivery (no
  double-bootstrap), with in-flight work bounded by the worker count.
- **`PRAETOR_EVENTS`** (limits, 72h retention) — job events and log chunks survive
  a consumer or database outage: the durable consumer resumes from its last
  acknowledged message once the downstream recovers. Handlers ack only after the
  commit succeeds, so a DB outage is replayed rather than lost.

## Tests

The integration and load tests drive a real JetStream server and are gated on
`TEST_NATS_URL`; without it they skip.

```
TEST_NATS_URL=nats://127.0.0.1:4222 go test ./...
```

## Releasing

Versioned via the branch-prefix release workflow (same convention as the other
`praetordev/*` libraries):

| Branch prefix | Bump  | For |
|---------------|-------|-----|
| `debug/*`     | patch | bug fixes, no API change |
| `feature/*`   | minor | backward-compatible additions |
| `breaking/*`  | major | backward-incompatible API changes |

Merging such a branch into `main` cuts the tag automatically. Consumers pin the
tag via the Go module proxy.
