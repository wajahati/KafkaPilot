# Application metrics

Kafka's APIs do not report how an application processes messages. KafkaPilot reads these from
Prometheus; any consumer that publishes them with the same names can be analysed.

| Instrument (OpenTelemetry) | Prometheus name | Labels | Meaning |
|---|---|---|---|
| `kafkapilot.messages.produced` | `kafkapilot_messages_produced_total` | `topic` | records acknowledged |
| `kafkapilot.messages.consumed` | `kafkapilot_messages_consumed_total` | `consumer_group`, `topic` | records processed successfully |
| `kafkapilot.processing.duration` (s) | `kafkapilot_processing_duration_seconds` | `consumer_group`, `topic` | one processing attempt |
| `kafkapilot.dependency.duration` (s) | `kafkapilot_dependency_duration_seconds` | `consumer_group`, `topic` | downstream call during processing |
| `kafkapilot.processing.failures` | `kafkapilot_processing_failures_total` | `consumer_group`, `topic`, `error_type` | failed attempts |
| `kafkapilot.processing.retries` | `kafkapilot_processing_retries_total` | `consumer_group`, `topic` | attempts repeated |
| `kafkapilot.rebalances` | `kafkapilot_rebalances_total` | `consumer_group`, `topic` | partition assignments received |
| `kafkapilot.consumer.lag` | `kafkapilot_consumer_lag` | `consumer_group`, `topic`, `partition` | from the history collector; unknown lag emits nothing |

Publish counters with an initial `Add(0)` so that "no failures" differs from "not instrumented".

Applications push over OTLP to Prometheus (`--web.enable-otlp-receiver`). Set
`OTEL_EXPORTER_OTLP_ENDPOINT=http://<prometheus>/api/v1/otlp` and `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`.

## Not collected yet

- Broker JMX metrics (throughput, ISR shrink rate, partition size).
- Poll interval and commit latency.
- Traces.

## Reading the dashboard

- **Lag steps up and down.** Lag is measured from committed offsets. A consumer that processed records but has not
  committed yet still shows them as lag, so a healthy consumer's lag can swing by about one commit interval of
  traffic (the lab consumers commit every 5 s, so a 4 msg/s topic swings by about 20). A trend over several
  snapshots, as the rules use, smooths this.
- **p95 latency is interpolated inside histogram buckets.** The demo consumers do about 10 ms of work and the
  dashboard shows about 24 ms because the true value falls in the 10-25 ms bucket. Narrow the bucket boundaries in
  the application if you need finer values.
- **Flat zero panels are correct** for a healthy lab (failures, retries, rebalances).
