# 4. Applications push metrics over OTLP to Prometheus

Status: accepted

**Context.** Kafka's APIs do not report how an application processes messages. The .NET Prometheus exporter for
OpenTelemetry has no stable release, and scraping requires every application to expose an endpoint.

**Decision.** Applications use the stable OpenTelemetry OTLP exporter to push to Prometheus' OTLP receiver
(`--web.enable-otlp-receiver`). KafkaPilot queries the Prometheus HTTP API. The instrument names are a documented
contract ([metrics](../metrics.md)), so any application publishing them can be analysed.

**Consequences.** No scrape configuration per application. Counters must publish an initial zero so that "no
failures" differs from "not instrumented". Broker metrics are not covered; they need a JMX exporter, planned.
