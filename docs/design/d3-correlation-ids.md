# D3. Correlation ids: generated, in the MDC

Part of the [design decisions](README.md). Answers constraint C2: correlation ids on the
batch logs.

**In short.** While a job or a step runs, the starter puts two generated ids,
`jobCorrelationId` and `stepCorrelationId`, in the SLF4J MDC of the thread that runs it.
Every line logged on that thread meanwhile carries them, whoever logs it: Spring Batch, the
application or the starter. This page explains the decisions behind that, one by one. For
how the ids behave and how to see them, see [Correlation ids](../correlation-ids.md).

```
INFO [34916e5cb74cbf27,]                 TaskExecutorJobLauncher        : Job: [SimpleJob: [name=personImportJob]] launched with the following parameters: [...]
INFO [34916e5cb74cbf27,]                 BatchObservationLoggingHandler : Batch job started: job=personImportJob jobInstanceId=1 jobExecutionId=1 jobCorrelationId=34916e5cb74cbf27
INFO [34916e5cb74cbf27,38d237f811649d1b] ExportWriter                   : Exported 3 persons
ERROR [34916e5cb74cbf27,38d237f811649d1b] AbstractStep                  : Encountered an error executing step exportPersons in job personImportJob
```

## The decisions at a glance

| | Decision | Rather than |
| --- | --- | --- |
| [1](#1-in-the-mdc-so-that-every-line-carries-them) | Carry the ids in the MDC | Printing them on the starter's lines only |
| [2](#2-two-ids-one-for-the-job-one-for-the-step) | Two ids: one for the job, one for the step | A single id |
| [3](#3-generated-ids) | Generated random ids | Spring Batch's execution ids, or tracing's ids |
| [4](#4-set-when-an-observation-starts-restored-when-it-stops) | Set them when an observation starts, restore the previous values when it stops | Setting them once, or clearing them |
| [5](#5-the-job-id-is-created-at-launch) | Create the job id at launch | Creating it when the job starts |
| [6](#6-follow-the-work-onto-spring-batchs-other-threads) | Follow the work onto Spring Batch's other threads | The launching thread only |
| [7](#7-print-each-id-next-to-the-execution-ids) | Print each id once, next to Spring Batch's execution ids | Leaving no link between them |
| [8](#8-leave-the-log-pattern-to-the-application) | Leave the log pattern to the application | Changing it from the starter |
| [9](#9-independent-of-the-starters-lines-and-can-be-turned-off) | Keep the ids independent of the starter's lines | Tying them to the logger's level |
| [10](#10-alongside-tracing-not-instead-of-it) | Keep them alongside tracing's ids | Replacing them, or deriving them from a trace |

## 1. In the MDC, so that every line carries them

**Decision.** The ids go into SLF4J's MDC (Mapped Diagnostic Context): a map attached to the
current thread, which Logback and Log4j2 can add to every line they write.

**Why.** C2 asks to correlate all the lines of a run, not only the starter's. Spring Batch's
lines and the application's lines are logged by code the starter doesn't control, and the MDC
is the one thing they all go through. It is also how Micrometer Tracing puts `traceId` and
`spanId` on log lines, so Spring Boot supports it out of the box: the console pattern has a
slot for it, `logging.pattern.correlation`, and the structured formats (`ecs`, `logstash`,
`gelf`) write MDC values as fields.

**Cost.** The MDC belongs to a thread. A line logged on another thread carries the ids only if
they are set there too ([6](#6-follow-the-work-onto-spring-batchs-other-threads)). And the
console shows them only if the pattern prints them ([8](#8-leave-the-log-pattern-to-the-application)).

## 2. Two ids, one for the job, one for the step

**Decision.** `jobCorrelationId` identifies a job execution, `stepCorrelationId` a step
execution. Lines inside a step carry both.

**Why.** The job id groups everything from one run, across its steps and threads. The step id
isolates one step execution, including each partition of a partitioned step: without it, the
lines of steps that run at the same time (splits, partitions, multi-threaded steps)
interleave and can't be told apart. Two separate keys, rather than one combined `job-step`
value, let a log tool filter at either level with a plain equality.

**Cost.** Two keys to print. Lines outside any step, such as job listeners and Spring Batch's
launch lines, only have the job id.

## 3. Generated ids

**Decision.** Each id is 16 hexadecimal characters: 64 random bits, new for each job or step
execution. A restart is a new execution, so it gets a new id.

| Option | For | Against |
| --- | --- | --- |
| A. Spring Batch's execution ids | They match the `BATCH_*_EXECUTION` tables; no new id | With the in-memory job repository that Spring Boot 4 uses with `spring-boot-starter-batch`, every job execution has id 1, and concurrent steps can share an id. They aren't unique across applications. The starter only learns them when the job's observation starts, after Spring Batch's launch line |
| **B. Generated ids (chosen)** | Unique whatever the repository, tables or not (C1). Can be created before the job execution exists ([5](#5-the-job-id-is-created-at-launch)). No dependency | A new id, mapped to the execution ids by the start lines ([7](#7-print-each-id-next-to-the-execution-ids)) |
| C. Micrometer Tracing's `traceId` and `spanId` | Standard, and they cross services | A tracing dependency, while the goal is logs first (G1). The span id changes for every item observation, so it is no step id. The trace can belong to whatever triggered the job |

**Why 16 hexadecimal characters.** Short on a log line, the same size as a span id, and with
64 random bits, two executions getting the same id is negligible at the scale of logs.

**Cost.** One more id to know about. To group the executions of the same job instance, such
as a failed run and its restart, use the `jobInstanceId` of the start lines.

## 4. Set when an observation starts, restored when it stops

**Decision.** When a job or step observation starts, the handler saves the thread's two MDC
values and sets its own. When the observation stops, right after logging the end line, it
puts the saved values back; a value that wasn't there is removed.

**Why.**

- **Pooled threads.** Spring Batch and executors reuse threads. Restoring the values when the
  observation stops leaves nothing behind, so a thread can't carry a finished step's ids into
  unrelated work.
- **Nesting.** The child job of a `JobStep` gets its own job id, and the parent's comes back
  when it ends. A partition worker running on the manager's thread gets its own step id, and
  the manager's comes back.
- **The end line carries the ids.** They are restored after it is logged.
- Restoring, rather than clearing, keeps whatever the thread had before.

**Cost.** This relies on the observation stopping.

- If Spring Batch fails to save a step execution right after starting its observation, that
  observation never stops, and the step's ids stay on the thread. See
  [If Spring Batch fails to save a step](../correlation-ids.md#if-spring-batch-fails-to-save-a-step).
- Spring Batch closes the item streams after the step observation stops. So `close()` gets
  only the job id on the job's thread, and no id at all in a step running on another thread.

## 5. The job id is created at launch

**Decision.** `JobOperator.start(job, parameters)` wraps the launch in an observation,
`spring.batch.job.launch.count`, before Spring Batch logs its "launched" line. The handler
creates the job id there and puts it in the MDC. The job observation that then starts under
that launch claims the id. A launch is claimed only once.

**Why.** The launch and completion lines of Spring Batch, and the `afterJob` listeners, run
outside the job's observation. Creating the id at launch is what lets them carry it, which
option A could not do. Claiming the launch once matters when a job starts another job from its
`afterJob` listener with `startNextInstance(...)`: that second job runs while the first launch
is still open, and it gets its own id.

**Cost.** Only `JobOperator.start(job, parameters)` opens a launch observation, and Spring
Batch logs the launch lines on its task executor's thread. With `restart(...)`,
`startNextInstance(...)`, the deprecated `JobLauncher.run(...)` or an asynchronous task
executor, the id is created when the job's observation starts, and those lines don't carry
it. Spring Boot's default, `JobOperator.start(...)` with a synchronous executor, does.

## 6. Follow the work onto Spring Batch's other threads

**Decision.** The ids are set wherever Spring Batch runs an observation, not only on the
launching thread:

- the steps of a split and the partition workers get their own step id on their thread;
- items processed on other threads, by a chunk step with a `taskExecutor`, get their step's
  ids while each item is processed;
- an observation of the application that stops on another thread than the one it started on
  logs its line with the ids of the thread it started on.

**Why.** Concurrent work is where the lines of different steps interleave the most, so it is
where the ids are needed the most.

**Cost.** Some threads have no Spring Batch observation, so no ids:

- the threads the application starts itself, unless the MDC is copied to them, e.g. with a
  `TaskDecorator`, see [Threads without ids](../correlation-ids.md#threads-without-ids);
- the worker threads of a step built with the deprecated `chunk(size, transactionManager)`
  and a `taskExecutor`.

## 7. Print each id next to the execution ids

**Decision.** The start lines print each correlation id next to the matching execution ids:

```
Batch job started: job=personImportJob jobInstanceId=1 jobExecutionId=1 jobCorrelationId=34916e5cb74cbf27
Batch step started: job=personImportJob step=exportPersons jobExecutionId=1 stepExecutionId=2 stepCorrelationId=38d237f811649d1b
```

**Why.** To go from a correlation id to the execution in the job repository, and back, even
when the log pattern doesn't print the MDC.

## 8. Leave the log pattern to the application

**Decision.** The starter doesn't change the logging configuration. The application shows the
ids with structured logging, which includes them with nothing to configure, or by setting
`logging.pattern.correlation` for the console.

**Why.** The log format belongs to the application, and that slot may already print tracing's
ids. A logging dependency that changes the format of every line would be a surprise.

**Cost.** One property to set for the console, whose value ends with a space. See
[How to see them](../correlation-ids.md#how-to-see-them).

## 9. Independent of the starter's lines, and can be turned off

**Decision.** The ids are set even when the starter's logger is turned off
(`logging.level.com.example.batch.observation.logging=OFF`).
`batch.observation-logging.correlation-ids.enabled=false` turns the ids off and keeps the
lines. `batch.observation-logging.enabled=false` turns both off.

**Why.** The ids serve Spring Batch's lines and the application's lines, which matter even
when the starter's own lines are filtered out. See
[Turning them off](../correlation-ids.md#turning-them-off).

## 10. Alongside tracing, not instead of it

**Decision.** The ids don't come from Micrometer Tracing and don't replace `traceId` and
`spanId`. Once tracing is on, a line can carry both kinds.

**Why.** Logs come first (G1): the ids must work without any tracing dependency. And tracing's
ids can't play the role of a step id ([3](#3-generated-ids)).

**Cost.** Two kinds of ids once tracing is on, and an application that sets
`logging.pattern.correlation` must print both. See
[How to see them](../correlation-ids.md#how-to-see-them).
