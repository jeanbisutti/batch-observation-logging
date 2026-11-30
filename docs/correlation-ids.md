# Correlation ids

Part of the [batch observation logging](../README.md) documentation. Why the ids are designed this way: [D3. Correlation ids](design/d3-correlation-ids.md).

While a job or a step runs, the starter puts two ids in the SLF4J MDC of the thread that runs
it. Every line logged meanwhile on that thread carries them: Spring Batch's lines, your
application's lines and the starter's lines. That lets you pull out all the lines of one job
run, or of one step, from any of these sources.

| MDC key | Value | Set |
| --- | --- | --- |
| `jobCorrelationId` | 16 random hexadecimal characters, new for each job execution | From the moment `JobOperator.start(job, parameters)` launches the job until it returns. For a job launched another way (`restart(...)`, `startNextInstance(...)`, the deprecated `JobLauncher.run(...)`, or on another thread), from the start to the end of the job observation only |
| `stepCorrelationId` | 16 random hexadecimal characters, new for each step execution, so each partition has its own | From the start to the end of the step observation. Spring Batch closes the item streams after it |

The ids are random, so they're unique for every run, whatever the job repository. Spring
Boot's default in-memory repository, by contrast, gives the execution id 1 to every job.
The starter's start lines print each correlation id next to the matching execution id, so
you can go from one to the other.

## A run with the correlation ids

The sample's `personImportJob` with `simulateFailure=true`, shown with the console pattern
below. Lines are shortened; the stack trace is removed.

```
INFO  [34916e5cb74cbf27,]                 TaskExecutorJobLauncher        : Job: [SimpleJob: [name=personImportJob]] launched with the following parameters: [...]
INFO  [34916e5cb74cbf27,]                 BatchObservationLoggingHandler : Batch job started: job=personImportJob jobInstanceId=1 jobExecutionId=1 jobCorrelationId=34916e5cb74cbf27
INFO  [34916e5cb74cbf27,72f104089b7de7fe] BatchObservationLoggingHandler : Batch step started: job=personImportJob step=importPersons jobExecutionId=1 stepExecutionId=1 stepCorrelationId=72f104089b7de7fe
INFO  [34916e5cb74cbf27,72f104089b7de7fe] AbstractStep                   : Executing step: [importPersons]
INFO  [34916e5cb74cbf27,72f104089b7de7fe] AbstractStep                   : Step: [importPersons] executed in 20ms
INFO  [34916e5cb74cbf27,72f104089b7de7fe] BatchObservationLoggingHandler : Batch step ended: job=personImportJob step=importPersons ... status=COMPLETED ...
INFO  [34916e5cb74cbf27,38d237f811649d1b] BatchObservationLoggingHandler : Batch step started: job=personImportJob step=exportPersons jobExecutionId=1 stepExecutionId=2 stepCorrelationId=38d237f811649d1b
INFO  [34916e5cb74cbf27,38d237f811649d1b] AbstractStep                   : Executing step: [exportPersons]
INFO  [34916e5cb74cbf27,38d237f811649d1b] ExportWriter                   : Exported 3 persons
ERROR [34916e5cb74cbf27,38d237f811649d1b] AbstractStep                   : Encountered an error executing step exportPersons in job personImportJob
INFO  [34916e5cb74cbf27,38d237f811649d1b] AbstractStep                   : Step: [exportPersons] executed in 47ms
ERROR [34916e5cb74cbf27,38d237f811649d1b] BatchObservationLoggingHandler : Batch step ended: job=personImportJob step=exportPersons ... status=FAILED ... failure="java.lang.IllegalStateException: Export target unavailable"
ERROR [34916e5cb74cbf27,]                 BatchObservationLoggingHandler : Batch job ended: job=personImportJob ... status=FAILED ... failedStep=exportPersons failure="..."
INFO  [34916e5cb74cbf27,]                 TaskExecutorJobLauncher        : Job: [SimpleJob: [name=personImportJob]] completed with the following parameters: [...] and the following status: [FAILED] in 71ms
```

| Logger | Written by | Ids |
| --- | --- | --- |
| `TaskExecutorJobLauncher`, `AbstractStep` | Spring Batch | Job id on the launch and completion lines; job and step ids on the step lines, including the `ERROR` line with the stack trace |
| `ExportWriter` | The application (the sample's writer) | Job and step ids |
| `BatchObservationLoggingHandler` | The starter | Job id on job lines; job and step ids on step lines |

## Which lines carry them

| Lines | `jobCorrelationId` | `stepCorrelationId` | Tested |
| --- | --- | --- | --- |
| Spring Batch's launch and completion lines | **Yes** when the job is launched with `JobOperator.start(job, parameters)` and runs on the launching thread (Spring Boot's default). **No** with `restart(...)`, `startNextInstance(...)`, the deprecated `JobLauncher.run(...)` or an asynchronous launch | No | Yes for `JobOperator.start`; checked by experiment for the others |
| The starter's job lines, and `beforeJob` listeners | **Yes** | No | Yes |
| `afterJob` listeners | **Yes** with `JobOperator.start(job, parameters)` on the launching thread. **No** otherwise: Spring Batch calls them after the job observation stops | No | Yes for `JobOperator.start`; checked by experiment for the others |
| Spring Batch's step lines: `Executing step`, `Step: [...] executed in`, `Encountered an error executing step` and its stack trace | **Yes** | **Yes** | Yes |
| The starter's step lines | **Yes** | **Yes** | Yes |
| The starter's `Batch observation ended` lines | **Yes**, except in the `afterJob` listeners of a job that isn't launched with `JobOperator.start(job, parameters)` | **Yes** when the observation runs in a step, in an `afterStep` listener too | Yes |
| The `Batch observation ended` line of an observation that stops on another thread than the one it started on | The ids of the thread it **started** on | The ids of the thread it **started** on | Yes |
| Your readers, processors, writers, tasklets and step listeners | **Yes** | **Yes** | Yes |
| Your item streams' `close()`, and Spring Batch's errors while closing them | **Yes** | **No**: Spring Batch closes the streams after the step observation stops | Yes |
| Items processed on other threads by a step built with `chunk(size)` and a `taskExecutor` | **Yes** | **Yes**, their step's, while each item is processed | Yes |
| The worker threads of a step built with the deprecated `chunk(size, transactionManager)` and a `taskExecutor`, of a tasklet step with a `taskExecutor`, or of any multi-threaded step whose item observations are turned off (`management.observations.enable.spring.batch.item=false`) | **No**: there is no observation on those threads. See [Threads without ids](#threads-without-ids) | **No** | Checked by experiment |
| Steps of a split, on other threads | **Yes** | **Yes**, their own | Yes |
| Partition workers | **Yes**. On other threads, only while no other execution of the same job runs in the JVM | **Yes**, their own; the manager's comes back afterwards | Yes, on the same thread |
| The same job running twice at the same time with Spring Boot's default in-memory repository, which Spring Batch doesn't support | Split steps and partition workers on other threads can carry the **other** execution's id | Their own | Checked by experiment |
| A job started from another job's `afterJob` listener, e.g. with `startNextInstance(...)` | **Its own**, on its lines and its steps' lines. Spring Batch's launch and completion lines for it carry the first job's id | Its steps' own | Yes |
| The child job of a `JobStep` | **Its own**; the parent's comes back afterwards | Its steps' own | Yes |
| The launching thread, after the run | Nothing left | Nothing left | Yes |
| A step that isn't a bean (it emits no observation) | **Yes**, the job's | No | No, by design |
| A job launched on another thread, with an asynchronous task executor | Its lines and its steps' lines: **yes**, an id created when the job starts. Spring Batch's launch and completion lines, and `afterJob`: no. With Spring's `ContextPropagatingTaskDecorator` on that executor (it needs `io.micrometer:context-propagation`), the job reuses the launch's id | | Checked by experiment |
| Threads your own code starts, e.g. an executor you create or an `@Async` method | No, unless you propagate the MDC to them | No | No, by design |
| `management.observations.enable.spring.batch.job=false` | **No**: it also turns off the launch observation, which shares the prefix | **Yes** | Checked by experiment |
| `management.observations.enable.spring.batch.step=false` | **Yes** on the step's own thread. **No** for items processed on other threads | **No** | Checked by experiment |

## Threads without ids

The ids are put on the threads where Spring Batch runs an observation. To give them to other
threads that run work for a step, such as the worker threads of a legacy multi-threaded
step or your own executors, copy the MDC when the work is submitted, with a `TaskDecorator`:

```java
SimpleAsyncTaskExecutor executor = new SimpleAsyncTaskExecutor("step-");
executor.setTaskDecorator((task) -> {
	Map<String, String> submitter = MDC.getCopyOfContextMap();   // the submitting thread's ids
	return () -> {
		Map<String, String> previous = MDC.getCopyOfContextMap();
		set(submitter);
		try {
			task.run();
		}
		finally {
			set(previous);   // leave nothing on the pooled thread
		}
	};
});

// with: static void set(Map<String, String> mdc) { if (mdc != null) MDC.setContextMap(mdc); else MDC.clear(); }
```

This is a standard Spring approach. It isn't tested in this repository.

Don't put this decorator on the job operator's task executor (the `@BatchTaskExecutor` one,
used for asynchronous launches). Spring Batch's launch lines would carry the launch's id and
the job's lines another one. Use Spring's `ContextPropagatingTaskDecorator` there instead,
so that the job reuses the launch's id.

## If Spring Batch fails to save a step

Spring Batch starts the step observation, then saves the step execution, outside the code
that stops the observation. If that save fails, for example because the job repository's
database is down, the step observation never stops, and the starter never restores the
MDC of that thread:

- On the job's own thread, nothing is left: the job observation restores the MDC when it
  stops.
- On a pooled thread, such as a partition worker, the step's ids stay. Lines that thread
  logs outside any job or step keep carrying them.

A `TaskDecorator` that restores the MDC after each task, like the one above, keeps pooled
threads clean even then. Checked by experiment.

## How to see them

- **Structured logs.** With `logging.structured.format.console=ecs` (or `logstash`, `gelf`),
  Spring Boot adds the MDC values as fields, with nothing to configure. A real line from the
  sample:

  ```json
  {"@timestamp":"2026-11-30T15:21:36.813989400Z","log":{"level":"INFO","logger":"com.example.batch.sample.ExportWriter"},"process":{"pid":28856,"thread":{"name":"main"}},"service":{"name":"sample-batch","version":"0.1.0-SNAPSHOT"},"message":"Exported 3 persons","jobCorrelationId":"cd129d8a1daa9908","stepCorrelationId":"e43b9bd112f7769b","ecs":{"version":"8.11"}}
  ```

- **Console.** Spring Boot's default pattern has a slot for correlation data. Fill it in
  `application.properties`, as the sample does:

  ```properties
  logging.pattern.correlation=[%X{jobCorrelationId:-},%X{stepCorrelationId:-}]\u0020
  ```

  The value ends with a space, written `\u0020`. A plain trailing space works too, but
  it's invisible and editors that strip trailing whitespace remove it, which glues the ids
  to the logger name: `[34916e5cb74cbf27,]o.s.b.c.l.s.TaskExecutorJobLauncher`. In a YAML
  file, quote the value instead.

- **With Micrometer Tracing.** Spring Boot fills `logging.pattern.correlation` with `traceId`
  and `spanId`, unless you set it yourself. To show both kinds of ids, include the tracing keys
  in your value:

  ```properties
  logging.pattern.correlation=[%X{traceId:-},%X{spanId:-}] [%X{jobCorrelationId:-},%X{stepCorrelationId:-}]\u0020
  ```

  Checked by experiment, not tested in this repository: see
  [Once you export with OTLP](observation-api.md#once-you-export-with-otlp).

## Turning them off

Set `batch.observation-logging.correlation-ids.enabled=false`. The job and step lines are
still logged, without `jobCorrelationId` and `stepCorrelationId`.
`batch.observation-logging.enabled=false` turns off the whole starter, correlation ids
included.

The reverse also works: with the starter's lines turned off through the logger level
(`logging.level.com.example.batch.observation.logging=OFF`), the correlation ids are still put
in the MDC for the other lines.
