# Examples

Part of the [batch observation logging](../README.md) documentation.

These are real lines from the tests and the sample in this repository; the timestamp, thread
and logger are removed. Each line starts with its level. The first example shows a complete
run. To keep the others short, they only show the end lines, but every job and step also
has its start line.

## A complete run: starts and ends

The sample's `personImportJob`, run with `simulateFailure=true`. Its first step completes and
its second step fails:

```
INFO  Batch job started: job=personImportJob jobInstanceId=1 jobExecutionId=1 jobCorrelationId=34916e5cb74cbf27
INFO  Batch step started: job=personImportJob step=importPersons jobExecutionId=1 stepExecutionId=1 stepCorrelationId=72f104089b7de7fe
INFO  Batch step ended: job=personImportJob step=importPersons jobExecutionId=1 stepExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=25.409ms readCount=12 filterCount=3 writeCount=9 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=3 rollbackCount=0 readTime=7.758ms readCalls=13 processTime=0.250ms processCalls=12 writeTime=0.585ms writeCalls=3
INFO  Batch step started: job=personImportJob step=exportPersons jobExecutionId=1 stepExecutionId=2 stepCorrelationId=38d237f811649d1b
ERROR Batch step ended: job=personImportJob step=exportPersons jobExecutionId=1 stepExecutionId=2 status=FAILED exitCode=FAILED duration=41.880ms readCount=6 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=1 itemTimings=n/a reason="chunk step built with the deprecated chunk(size, transactionManager) API, which emits no item-level observations" failure="java.lang.IllegalStateException: Export target unavailable"
ERROR Batch job ended: job=personImportJob jobInstanceId=1 jobExecutionId=1 status=FAILED exitCode=FAILED duration=71.995ms steps=2 failedStep=exportPersons failure="java.lang.IllegalStateException: Export target unavailable"
```

The start lines are always `INFO` and have only names and ids: when a job or step starts,
nothing else is known yet. They also map the [correlation ids](correlation-ids.md) to Spring
Batch's execution ids.

| Key of `Batch job started` | Meaning |
| --- | --- |
| `job` | Job name |
| `jobInstanceId`, `jobExecutionId` | Job instance and execution ids |
| `jobCorrelationId` | The job's [correlation id](correlation-ids.md). Absent when correlation ids are turned off |

| Key of `Batch step started` | Meaning |
| --- | --- |
| `job`, `step` | Job and step names |
| `jobExecutionId`, `stepExecutionId` | Execution ids. `stepExecutionId` is also on the step's end line, which links the two lines |
| `stepCorrelationId` | The step's [correlation id](correlation-ids.md). Absent when correlation ids are turned off |

The start and end lines of a step can be far apart. Other steps' lines can come in between:
in a split, a partition or a job step, and whenever several jobs run at the same time. Use
`stepExecutionId` (or `jobExecutionId` for a job) to match them.

## Successful step

A chunk-oriented step built with the Spring Batch 6 API (`chunk(size)`). It emits one
observation per item read, per item processed and per chunk written. This step read 5
items, filtered 1 out, and wrote 4 in chunks of 2.

```
INFO  Batch step ended: job=sampleJob step=importStep jobExecutionId=1 stepExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=4.201ms readCount=5 filterCount=1 writeCount=4 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=3 rollbackCount=0 readTime=0.086ms readCalls=6 processTime=0.044ms processCalls=5 writeTime=0.033ms writeCalls=3
```

| Key | Comes from | Meaning |
| --- | --- | --- |
| `job`, `step` | Observation | Job and step names |
| `jobExecutionId`, `stepExecutionId` | `StepExecution`, observation | Execution ids |
| `status` | `StepExecution` | `BatchStatus`. It also sets the log level |
| `exitCode` | Observation | Exit code, including what `afterStep` listeners returned |
| `duration` | Observation | Time from the start to the end of the step observation |
| `readCount`, `filterCount`, `writeCount` | `StepExecution` | Items read, filtered out by the processor, written |
| `readSkipCount`, `processSkipCount`, `writeSkipCount` | `StepExecution` | Items skipped in each phase |
| `commitCount`, `rollbackCount` | `StepExecution` | Chunk transactions committed and rolled back |
| `readTime`, `processTime`, `writeTime` | Observations | Total time of the step's `spring.batch.item.read`, `spring.batch.item.process` and `spring.batch.chunk.write` observations |
| `readCalls`, `processCalls`, `writeCalls` | Observations | Number of those observations: reader calls, processor calls, chunk writes |
| `readErrors`, `processErrors`, `writeErrors` | Observations | Only when greater than 0: calls that failed, skipped or fatal |
| `itemTimings`, `reason` | | Only for steps without item-level observations: `n/a` and why |
| `failure` | `StepExecution` | Only when the step failed: the failure and its root cause |

`readCalls` is one more than `readCount`: the last read returns `null`, which ends the input.

## Successful job

```
INFO  Batch job ended: job=concurrentJob jobInstanceId=1 jobExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=4.799ms steps=1
```

| Key | Comes from | Meaning |
| --- | --- | --- |
| `job` | Observation | Job name |
| `jobInstanceId`, `jobExecutionId` | Observation | Job instance and execution ids |
| `status` | `JobExecution` | `BatchStatus`. It also sets the log level |
| `exitCode` | Observation | Exit code of the job |
| `duration` | Observation | Time from the start to the end of the job observation |
| `steps` | `JobExecution` | Number of step executions |
| `failedStep` | `JobExecution` | Only when the job failed: the step that failed |
| `stoppedStep` | `JobExecution` | Only when the job was stopped: the step that was stopped |
| `failure` | `JobExecution` | Only when the job failed: the failure and its root cause |

## Failing step: `ERROR`

The processor of `failingStep` throws on the third item. The first chunk was committed and
the second one rolled back.

```
ERROR Batch step ended: job=sampleJob step=failingStep jobExecutionId=1 stepExecutionId=2 status=FAILED exitCode=FAILED duration=3.041ms readCount=4 filterCount=0 writeCount=2 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=1 readTime=0.054ms readCalls=4 processTime=0.073ms processCalls=3 processErrors=1 writeTime=0.020ms writeCalls=1 failure="org.springframework.batch.core.step.FatalStepExecutionException: Unable to process chunk; root cause: java.lang.IllegalStateException: Boom on item-3"
```

`failure` shows the first failure and, when it wraps another exception, its root cause. When
there are several failures, it ends with `(+N more)`.

## Failed job: `ERROR`

```
ERROR Batch job ended: job=sampleJob jobInstanceId=1 jobExecutionId=1 status=FAILED exitCode=FAILED duration=12.652ms steps=2 failedStep=failingStep failure="org.springframework.batch.core.step.FatalStepExecutionException: Unable to process chunk; root cause: java.lang.IllegalStateException: Boom on item-3"
```

`failedStep` is the first step that failed, in execution order. A partition or flow step that
only reports the failure of one of its steps comes after the step that actually failed.
`failure` is the first failure of that step.

## Skipped items: `INFO`

A fault-tolerant step whose processor rejects `bad-1` with a skippable exception. The step
still completes, so the line is `INFO`; the skip shows in `processSkipCount` and
`processErrors`.

```
INFO  Batch step ended: job=skippingJob step=skippingStep jobExecutionId=1 stepExecutionId=13 status=COMPLETED exitCode=COMPLETED duration=5.368ms readCount=4 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=1 writeSkipCount=0 commitCount=1 rollbackCount=0 readTime=1.321ms readCalls=5 processTime=2.689ms processCalls=4 processErrors=1 writeTime=0.254ms writeCalls=1
```

## Stopped job: `WARN`

The job was stopped with `JobOperator.stop()` while `slowStep` was running. A stop is not a
failure, so the lines are `WARN`, there is no `failure` key, and the step is reported as
`stoppedStep`.

```
WARN  Batch step ended: job=stoppableJob step=slowStep jobExecutionId=1 stepExecutionId=16 status=STOPPED exitCode=STOPPED duration=19.087ms readCount=1 filterCount=0 writeCount=1 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=0 readTime=16.609ms readCalls=1 processTime=0.025ms processCalls=1 writeTime=0.026ms writeCalls=1
WARN  Batch job ended: job=stoppableJob jobInstanceId=1 jobExecutionId=1 status=STOPPED exitCode=STOPPED duration=28.280ms steps=1 stoppedStep=slowStep
```

## Step built with the deprecated `chunk(size, transactionManager)` API

That API builds a legacy `TaskletStep`, which emits no item-level observations. The line keeps
the counts from the `StepExecution` and gives the reason why there are no timings.

```
INFO  Batch step ended: job=legacyChunkJob step=legacyChunkStep jobExecutionId=1 stepExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=12.296ms readCount=3 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=2 rollbackCount=0 itemTimings=n/a reason="chunk step built with the deprecated chunk(size, transactionManager) API, which emits no item-level observations"
```

When such a step fails, the line is `ERROR` and ends with the failure. This example comes from
the sample application:

```
ERROR Batch step ended: job=personImportJob step=exportPersons jobExecutionId=1 stepExecutionId=2 status=FAILED exitCode=FAILED duration=11.560ms readCount=6 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=1 itemTimings=n/a reason="chunk step built with the deprecated chunk(size, transactionManager) API, which emits no item-level observations" failure="java.lang.IllegalStateException: Export target unavailable"
```

## Tasklet step

```
INFO  Batch step ended: job=reportJob step=publishReport jobExecutionId=1 stepExecutionId=2 status=COMPLETED exitCode=COMPLETED duration=0.719ms readCount=0 filterCount=0 writeCount=0 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=0 itemTimings=n/a reason="tasklet step, which emits no item-level observations"
```

## Partitioned step

Each worker step gets its own line and timings. The manager step's line shows the counts
that Spring Batch adds up from the workers, but no timings.

```
INFO  Batch step ended: job=partitionedJob step=partitionWorker:partition1 jobExecutionId=1 stepExecutionId=7 status=COMPLETED exitCode=COMPLETED duration=18.649ms readCount=3 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=2 rollbackCount=0 readTime=17.392ms readCalls=4 processTime=0.015ms processCalls=3 writeTime=0.016ms writeCalls=2
INFO  Batch step ended: job=partitionedJob step=partitionWorker:partition0 jobExecutionId=1 stepExecutionId=8 status=COMPLETED exitCode=COMPLETED duration=0.909ms readCount=3 filterCount=0 writeCount=3 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=2 rollbackCount=0 readTime=0.309ms readCalls=4 processTime=0.036ms processCalls=3 writeTime=0.011ms writeCalls=2
INFO  Batch step ended: job=partitionedJob step=partitionManager jobExecutionId=1 stepExecutionId=6 status=COMPLETED exitCode=COMPLETED duration=24.329ms readCount=6 filterCount=0 writeCount=6 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=4 rollbackCount=0 itemTimings=n/a reason="PartitionStep emits no item-level observations"
INFO  Batch job ended: job=partitionedJob jobInstanceId=1 jobExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=24.938ms steps=3
```

## Steps running in parallel (split)

Two steps in the two flows of a split run at the same time. The timings of each item go to
the step that read, processed or wrote it.

```
INFO  Batch step ended: job=splitJob step=splitStepB jobExecutionId=1 stepExecutionId=9 status=COMPLETED exitCode=COMPLETED duration=1.668ms readCount=2 filterCount=0 writeCount=2 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=0 readTime=0.038ms readCalls=3 processTime=0.011ms processCalls=2 writeTime=0.010ms writeCalls=1
INFO  Batch step ended: job=splitJob step=splitStepA jobExecutionId=1 stepExecutionId=10 status=COMPLETED exitCode=COMPLETED duration=2.032ms readCount=4 filterCount=0 writeCount=4 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=0 readTime=0.027ms readCalls=5 processTime=0.013ms processCalls=4 writeTime=0.007ms writeCalls=1
INFO  Batch job ended: job=splitJob jobInstanceId=1 jobExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=4.742ms steps=2
```

## Concurrent item processing

A chunk-oriented step with a task executor processes the items of each chunk on other
threads. Those items are still added to the step's line.

```
INFO  Batch step ended: job=concurrentJob step=concurrentStep jobExecutionId=1 stepExecutionId=3 status=COMPLETED exitCode=COMPLETED duration=3.931ms readCount=7 filterCount=0 writeCount=7 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=3 rollbackCount=0 readTime=0.108ms readCalls=8 processTime=0.094ms processCalls=7 writeTime=0.056ms writeCalls=3
```

`processTime` is the sum of the processing times on all threads. It can be longer than the
step's duration.

## Job running another job (`JobStep`)

The child job gets its own lines, inside its parent's step:

```
INFO  Batch step ended: job=childJob step=childStep jobExecutionId=1 stepExecutionId=15 status=COMPLETED exitCode=COMPLETED duration=4.725ms readCount=2 filterCount=0 writeCount=2 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=1 rollbackCount=0 readTime=0.028ms readCalls=3 processTime=0.024ms processCalls=2 writeTime=0.009ms writeCalls=1
INFO  Batch job ended: job=childJob jobInstanceId=1 jobExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=6.849ms steps=1
INFO  Batch step ended: job=parentJob step=childJobStep jobExecutionId=1 stepExecutionId=14 status=COMPLETED exitCode=COMPLETED duration=11.071ms readCount=0 filterCount=0 writeCount=0 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=0 rollbackCount=0 itemTimings=n/a reason="JobStep emits no item-level observations"
INFO  Batch job ended: job=parentJob jobInstanceId=1 jobExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=11.658ms steps=1
```

Both jobs show `jobExecutionId=1`. The in-memory job repository that Spring Boot 4 uses with
`spring-boot-starter-batch` gives that id to every job execution. With a JDBC repository
(`spring-boot-starter-batch-jdbc` and a `DataSource`), each execution has its own id.

## Item observations disabled

With `management.observations.enable.spring.batch.item=false`, Spring Batch no longer emits
`spring.batch.item.read` and `spring.batch.item.process`; it still emits
`spring.batch.chunk.write`. A phase with no observation shows `n/a` instead of a time.

```
INFO  Batch step ended: job=sampleJob step=importStep jobExecutionId=1 stepExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=0.948ms readCount=5 filterCount=1 writeCount=4 readSkipCount=0 processSkipCount=0 writeSkipCount=0 commitCount=3 rollbackCount=0 readTime=n/a readCalls=0 processTime=n/a processCalls=0 writeTime=0.032ms writeCalls=3
```

## Steps that are not beans

Spring Batch only gives the observation registry to the jobs and steps that are beans. A
step built inline in a job definition emits no observation, so only the job's start and end
lines are logged:

```java
@Bean
Job inlineStepsJob(JobRepository jobRepository) {
	Step chunkStep = new StepBuilder("inlineChunkStep", jobRepository)...build();   // not a bean
	Step taskletStep = new StepBuilder("inlineTaskletStep", jobRepository)...build(); // not a bean
	return new JobBuilder("inlineStepsJob", jobRepository).start(chunkStep).next(taskletStep).build();
}
```

```
INFO  Batch job started: job=inlineStepsJob jobInstanceId=1 jobExecutionId=1 jobCorrelationId=ef3366866876286b
INFO  Batch job ended: job=inlineStepsJob jobInstanceId=1 jobExecutionId=1 status=COMPLETED exitCode=COMPLETED duration=2.668ms steps=2
```

To get the step lines, declare the step as a bean or add `.observationRegistry(...)` to its
builder: see [Not logged: steps built inline in a job](instrumentation.md#not-logged-steps-built-inline-in-a-job).

## Your own observations: `INFO`, `ERROR` when failed

From the starter's tests: an observation in a `beforeJob` listener (no step), one in a
processor with two key-values, one in an `afterStep` listener, and one whose code threw an
exception that the tasklet then handled. See
[Using Micrometer's Observation API](observation-api.md).

```
INFO  Batch observation ended: job=observationApiJob observation=test.prepare parent=spring.batch.job duration=0.020ms
INFO  Batch observation ended: job=observationApiJob step=observationApiChunk observation=test.render parent=spring.batch.item.process duration=35.152ms format=pdf item=a
INFO  Batch observation ended: job=observationApiJob step=observationApiChunk observation=test.verify parent=spring.batch.job duration=0.014ms
ERROR Batch observation ended: job=observationApiJob step=observationApiTasklet observation=test.notify parent=spring.batch.step duration=0.037ms failure="java.lang.IllegalStateException: Mail server down"
```

## Logging failure: `WARN`

The starter never fails a batch. If logging fails, it reports the problem once at `WARN`,
with the stack trace, and later ones at `DEBUG`. The job runs as usual.

```
WARN  Unable to log Spring Batch observation 'spring.batch.item.read' (further errors are logged at DEBUG level)
java.lang.ClassCastException: ...
```
