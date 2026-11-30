# D2. Log lines today, OTLP export later

Part of the [design decisions](README.md).

**Decision.** The starter writes the telemetry as log lines, through SLF4J, with the logger
`com.example.batch.observation.logging.BatchObservationLoggingHandler`. Each job and step
gets a line when it starts and a line when it ends, made of `key=value` pairs, at a level
that follows how it ended. The starter exports nothing else.

**Why logs.** They need no collector, no agent and no new infrastructure: any log stack reads
them today. The correlation ids ([D3](d3-correlation-ids.md)) are MDC
values, which Spring Boot's structured logging (`ecs`, `logstash`, `gelf`) writes as fields.

**Why OTLP stays open.** An observation is reported to each observation handler registered
on the `ObservationRegistry` that supports it, and the starter's handler is one of them.
Adding Micrometer Tracing registers a tracing handler next to it, which turns the same
observations into spans. The jobs, the application's instrumentation and
the starter don't change. The switch is a dependency and configuration:

```xml
<dependency>
	<groupId>org.springframework.boot</groupId>
	<artifactId>spring-boot-starter-opentelemetry</artifactId>
</dependency>
```

```properties
management.opentelemetry.tracing.export.otlp.endpoint=http://localhost:4318/v1/traces
# Spring Boot keeps 10% of the traces by default
management.tracing.sampling.probability=1.0
```

| | Today | With OTLP export of traces |
| --- | --- | --- |
| A job | A start line and an end line | The same lines, and a span |
| A step | A start line and an end line | The same lines, and a span, child of the job's |
| An item read or processed, a chunk written | Added up on the step's end line | The same, and a span each |
| An observation of the application in a job | A `Batch observation ended` line | The same line, which can be turned off, and a span |
| Correlation | `jobCorrelationId` and `stepCorrelationId` in the MDC | The same, and Spring Boot's `traceId` and `spanId` |

The span side was checked by an experiment, not by a test of this repository: the sample run
with `spring-boot-starter-opentelemetry` and an in-memory span exporter. The span tree is in
the README, [Using Micrometer's Observation API](../observation-api.md).

**Costs and limits.**

- **The log lines themselves aren't exported in OTLP.** Spring Boot's OpenTelemetry modules
  export traces, metrics and logs, but sending Logback's lines through them needs an
  OpenTelemetry appender that Spring Boot doesn't provide. Not tried in this repository.
- **Sampling.** Spring Boot keeps 10% of the traces by default; the log lines are always
  written.
- **Log pattern.** An application that sets `logging.pattern.correlation`, as the sample does
  for the correlation ids, replaces the pattern Spring Boot uses for `traceId` and `spanId`. It
  must print both, see [How to see them](../correlation-ids.md#how-to-see-them).
- **Volume.** Once traces are exported, Spring Batch's item observations become one span per
  read, per processed item and per chunk written: 13 + 12 + 3 spans for the 12 items of the
  sample's import step. The log lines stay at two per job and step.
