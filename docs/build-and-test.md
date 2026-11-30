# Build and test

Part of the [batch observation logging](../README.md) documentation.

```shell
mvn verify                                                                                    # both modules, Spring Boot 4.2.0 / Spring Batch 6.1.0
mvn -f batch-observation-logging-spring-boot-starter verify -Dspring-boot.version=4.0.10      # the starter on Spring Batch 6.0.x
```

The override only applies to the starter. The sample keeps the Spring Boot version of its
parent.

The starter's tests run jobs that don't reference the starter. Each test asserts every line
logged and its level. They cover:

- the start and end lines of each job and step
- the correlation ids: on Spring Batch's lines (including the error line of a failing step),
  the application's lines (reader, processor, writer, step listener; an item stream's
  `close()` gets the job id only) and the starter's lines; on other threads; in splits,
  partitions and job steps; `beforeJob` and `afterJob`; a job chained from another job's
  `afterJob` getting its own id; nothing left in the MDC after a run; turning them off; and
  keeping them with the starter's lines turned off
- a step that fails before its work starts (its `beforeStep` throws, or its reader fails to
  open): the job end line is still logged
- Micrometer's Observation API used by the application: a line for each of its observations
  in a job (job and step listeners, tasklet, reader, processor, nested, other threads, named
  by a convention, stopped on another thread, a job that isn't a bean, a partition worker,
  the step of a `FlowStep`, the child job of a `JobStep`), none outside jobs, `ERROR` for a
  failed one, the current observation in each kind of code, no change to the job and step
  lines, the time included in the item time, the correlation ids, and the
  `application-observations` properties
- a successful and a failing step
- a legacy `chunk(size, transactionManager)` step and a tasklet step
- skipped items, a stopped job, concurrent processing, a partitioned step, a split, a flow
  step and a job step
- what isn't logged: steps that aren't beans, a step with a `NOOP` registry, a custom `Step`,
  and a launch rejected before the job runs
- the fix for a step that isn't a bean: `.observationRegistry(...)` in its builder
- the `enabled` property, disabled item observations, and `@EnableBatchProcessing` without
  Spring Boot's batch module
- error isolation

The sample's tests run `personImportJob`:

- With one successful step (`INFO`) and one failing step (`ERROR`). The test asserts the six
  log lines: the start and the end of the job and of each step.
- Successfully. The test asserts the six log lines.
- Successfully. The test asserts that Spring Batch's lines, the application's lines
  (`ExportWriter`) and the starter's lines carry the correlation ids.
- Successfully. The test asserts the `Batch observation ended` lines of the sample's
  `person.store` observations (`PersonStoreWriter`), what other observation handlers receive
  (`PersonStoreWriter`, `ImportStepListener`), and that the job and step lines don't change.

Run the sample after `mvn verify`:

```shell
java -jar sample-batch/target/sample-batch-0.1.0-SNAPSHOT.jar                         # completes
java -jar sample-batch/target/sample-batch-0.1.0-SNAPSHOT.jar simulateFailure=true    # exportPersons fails, exit code 5
java -jar sample-batch/target/sample-batch-0.1.0-SNAPSHOT.jar --batch.observation-logging.enabled=false
```
