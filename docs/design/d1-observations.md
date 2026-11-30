# D1. Build on the observations Spring Batch emits

Part of the [design decisions](README.md).

**Decision.** The starter is a Micrometer `ObservationHandler`. Spring Batch instruments its
jobs and steps with Micrometer's Observation API, and Spring Boot auto-configures the
`ObservationRegistry` they report to. The starter adds its handler to that registry and logs
from what it receives:

| Observation | Used for |
| --- | --- |
| `spring.batch.job` | The job's start and end lines |
| `spring.batch.step` | The step's start and end lines |
| `spring.batch.item.read`, `spring.batch.item.process`, `spring.batch.chunk.write` | The read, process and write times on the step's end line |
| `spring.batch.job.launch.count` | The job correlation id ([D3](d3-correlation-ids.md)) |
| Any other observation running in a job | One `Batch observation ended` line ([D4](d4-programmatic-instrumentation.md)) |

The item counts and statuses come from Spring Batch's `StepExecution` and `JobExecution`: the
in-memory objects of the running job, which the handler finds through Spring Batch's step and
job synchronization managers. The starter never queries the job repository or its tables.

**Why.**

- **A documented interface, not an implementation detail.** Spring Batch's reference lists
  these names, including the item-level ones, in
  [Micrometer support](https://docs.spring.io/spring-batch/reference/spring-batch-observability/micrometer.html).
  The table schema comes with migration scripts; the observation names are what Spring Batch
  publishes for monitoring.
- **One instrumentation for every signal.** The same observations become log lines through
  this starter, timers through Micrometer's metrics, and spans through Micrometer Tracing.
  That is what keeps OTLP export open ([D2](d2-logs-then-otlp.md)).
- **No change to the jobs (C3).** The handler only listens. Spring Batch's
  `BatchObservabilityBeanPostProcessor` gives the registry to the job and step beans, and to
  the `TaskExecutorJobOperator` bean, whose launch observation gives the job correlation id.
- **Any job repository.** Tables or not, JDBC or in-memory.

**Options set aside.**

| Option | Why not |
| --- | --- |
| Read the `BATCH_*` tables, or query the job repository | C1. And there are no tables with Spring Boot's default in-memory repository |
| Spring Batch's JFR events | C4. JFR recordings aren't logs, and need a recording to be set up |
| Register listeners (`JobExecutionListener`, `StepExecutionListener`, item listeners) on every job and step at startup | Spring Batch's public API allows it, but the starter would modify every job and step bean, duplicating the instrumentation Spring Batch already has, and its data would only reach the logs, not metrics or traces |
| Instrument the steps that aren't beans through Spring Batch's internals | C4. It was built with reflection, then removed, see [D5](d5-other-decisions.md) |

**Costs.**

- **Only the jobs and steps that Spring Batch observes get start and end lines:** job and step
  beans that extend `AbstractJob` or `AbstractStep`, with the exceptions listed in the README.
  A step built inline in a job definition gets none, unless built with
  `.observationRegistry(...)`. The application's own observations are the exception: their
  lines are logged in any job. See
  [What is instrumented, and what isn't](../instrumentation.md).
- **No item times for legacy steps.** Item-level observations only exist in the chunk-oriented
  step of Spring Batch 6. Steps built with the deprecated `chunk(size, transactionManager)`
  API get their counts but no times.
- **Spring Batch's observations must stay on.** With
  `management.observations.enable.spring.batch=false`, no job or step line is logged, and no
  correlation id is set, since the launch observation shares the prefix. Only the
  `Batch observation ended` lines of the application's own observations remain, without ids
  or `parent`. To drop Spring Batch's meters and keep the logs, use
  `management.metrics.enable.spring.batch=false`.
- **The observation names and key-values are a contract.** They are less likely to change
  than the tables, but they aren't frozen. The tests run on Spring Batch 6.0.6 and 6.1.0, so a
  change shows up as a failing test when the version is raised.
