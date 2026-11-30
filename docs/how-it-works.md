# How it works

Part of the [batch observation logging](../README.md) documentation.

- **Handler.** The starter registers a `BatchObservationLoggingHandler` bean. Spring Boot adds
  it to the `ObservationRegistry`. It logs from the five Spring Batch observations:
  `spring.batch.job`, `spring.batch.step`, `spring.batch.item.read`,
  `spring.batch.item.process` and `spring.batch.chunk.write`. For the correlation ids, it
  also handles `spring.batch.job.launch.count`.
- **Start lines.** The handler logs them when the job or step observation starts.
  - All the ids come from the observation itself, except the `jobExecutionId` of a step:
    Spring Batch starts the step observation before it registers the step on the thread.
  - That id comes from the enclosing job observation, else from the job registered on the
    current thread, else from the only running execution of that job. The last case covers
    partition workers and split steps started on other threads.
- **Timing.** The handler measures each observation from start to stop.
- **Counts and statuses.** The observations carry the names, ids, exit code and error. The
  item counts, statuses and failures come from the `StepExecution` and `JobExecution`. The
  handler finds them through Spring Batch's step and job synchronization managers, which are
  still registered when the observation stops.
- **Your observations.** The handler also receives the observations whose names don't start
  with `spring.batch.`, and those with no name yet, which an `ObservationConvention` names
  when they start. When one starts, the handler checks its name against `include` and looks
  for the job and step it runs in:
  - in its closest enclosing Spring Batch observation. For a step observation, a different
    step of the same job registered on the thread wins: it is a step running inside that
    one, whose own observation scope is already closed (`afterStep`, `close()`);
  - in an `afterJob` listener, in the launch observation: the handler records on it the job
    that it launched;
  - else in Spring Batch's step and job scopes of the current thread.

  One that runs in no job is ignored. The others get their line when they stop, with the
  correlation ids of the thread they started on.
- **Item timings.** An item-level observation is added to the closest enclosing
  `spring.batch.step` observation that has the same step name. When items are processed on
  other threads, the handler uses the step registered on the current thread.
- **Wiring.** The starter depends on `spring-boot-micrometer-observation`, so an
  `ObservationRegistry` exists even without Actuator. Spring Batch's
  `BatchObservabilityBeanPostProcessor` gives that registry to the job and step beans. It is
  registered by Spring Boot's batch module, by `@EnableBatchProcessing`, by
  `DefaultBatchConfiguration`, or else by the starter.
- **Correlation ids.** The handler puts the ids in the SLF4J MDC when a job launch, a job or
  a step observation starts, and restores the previous values when it stops, right after
  logging the end line. Nothing is left on pooled threads once the observations have
  stopped, and a child job's ids give way to its parent's afterwards. Items processed on other threads get their step's ids while they
  run.
- **No job runner.** The starter depends on `spring-batch-core`, not on Spring Boot's batch
  module, so adding it never brings in Spring Boot's `JobLauncherApplicationRunner`, which
  runs jobs at startup.

## Behaviour to know about

- **Exit code changed in `afterJob`.** Spring Batch stops the job observation before it calls
  the `afterJob` listeners. If such a listener changes the job's status or exit status, the job
  line shows the values from before that change, and its level follows the status from before
  that change. Step lines aren't affected: `afterStep` changes are applied before the step
  observation stops.
- **Calls and retries.** `*Calls` counts observations, not items:
  - a retry happens inside one observation;
  - when a chunk fails to write with a skippable error, Spring Batch processes its items again
    and writes them one by one. The processing is counted in `processCalls`. The single-item
    writes aren't observed by Spring Batch, so `writeTime` and `writeCalls` leave them out.
- **Same id for steps running in parallel.** The in-memory job repository that Spring Boot 4
  uses with `spring-boot-starter-batch` isn't meant for concurrent steps. Two steps of a split that start at the same
  moment can get the same `stepExecutionId`. The lines still show each step's own name,
  counts and timings. With a JDBC repository, each step execution has its own id.
- **Disabled observations.** With `management.observations.enable.spring.batch=false`, or with
  an explicit `ObservationRegistry.NOOP` on a job or step, Spring Batch emits nothing for it,
  so no job or step line is logged. The first one also turns off the correlation ids. The
  observations your own code creates still get their `Batch observation ended` lines. To
  remove the Spring Batch meters but keep the logs, use
  `management.metrics.enable.spring.batch=false` instead.
