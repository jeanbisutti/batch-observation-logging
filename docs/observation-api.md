# Using Micrometer's Observation API

Part of the [batch observation logging](../README.md) documentation. Why: [D4. Programmatic instrumentation](design/d4-programmatic-instrumentation.md).

With Micrometer, your code doesn't create spans directly. It creates **observations**, with
Micrometer's Observation API, and each observation handler of the application turns them into
its own signal: Micrometer Tracing into spans, Micrometer's metrics into timers, and this
starter into log lines. So you instrument your code once:

- **today**, without tracing, the starter logs one line for each of your observations that
  runs in a job: `Batch observation ended`;
- **once you add Micrometer Tracing**, e.g. to export with OTLP, the same code produces spans,
  with no change.

| Your code | Today: the starter's logs | With Micrometer Tracing | Tested |
| --- | --- | --- | --- |
| Creates an observation while a job runs, e.g. `Observation.createNotStarted("person.store", registry).observe(...)` | **One line** when it ends: `Batch observation ended`, with its job, step, parent and duration | A span, child of the span of the enclosing observation | Yes. The span: checked by experiment |
| Adds key-values to it | Printed on its line, as `key=value` | Span attributes | Yes. The attributes: checked by experiment |
| Throws inside it | Its line is logged at `ERROR`, with the `failure` | The span's error | Yes |
| Logs lines inside it | Your lines carry the job and step [correlation ids](correlation-ids.md) | | Yes |
| Adds a key-value to Spring Batch's step or job observation | **Not printed** | An attribute of the step or job span | Yes. The attribute: checked by experiment |

The job and step lines don't change. The time of your observation is still part of the
`readTime`, `processTime` or `writeTime` of the item observation it runs in.

## Code example: creating a span

The sample's [`PersonStoreWriter`](../sample-batch/src/main/java/com/example/batch/sample/PersonStoreWriter.java)
stores each chunk inside an observation named `person.store`:

```java
@Override
public void write(Chunk<? extends Person> chunk) {
	Observation.createNotStarted("person.store", this.observationRegistry)
		// low cardinality: a few possible values; becomes a metric tag
		.lowCardinalityKeyValue("store", "in-memory")
		// high cardinality: any value; on spans only, never a metric tag
		.highCardinalityKeyValue("persons", String.valueOf(chunk.size()))
		// starts the observation, runs the code in its scope, records an error if the
		// code throws, and stops it
		.observe(() -> {
			this.store.saveAll(chunk.getItems());
			logger.info("Stored {} persons", chunk.size());
		});
}
```

The registry is the application's `ObservationRegistry` bean, which the starter guarantees
exists. The step's `@Bean` method passes it on:

```java
@Bean
Step importPersons(JobRepository jobRepository, PersonStore store, ObservationRegistry observationRegistry) {
	return new StepBuilder("importPersons", jobRepository).<Person, Person>chunk(5)
		...
		.writer(new PersonStoreWriter(store, observationRegistry))
		.build();
}
```

**Today**, a run of the sample logs this for the `importPersons` step
(`java -jar sample-batch/target/sample-batch-0.1.0-SNAPSHOT.jar`; loggers shortened, start
line and part of the end line removed). Each `Stored ... persons` line is the writer's,
logged inside `person.store`; each `Batch observation ended` line is the starter's, logged
when `person.store` ends:

```
INFO [c0916948c4677268,dda85266a00db6a0] PersonStoreWriter              : Stored 4 persons
INFO [c0916948c4677268,dda85266a00db6a0] BatchObservationLoggingHandler : Batch observation ended: job=personImportJob step=importPersons observation=person.store parent=spring.batch.chunk.write duration=0.521ms store=in-memory persons=4
INFO [c0916948c4677268,dda85266a00db6a0] PersonStoreWriter              : Stored 4 persons
INFO [c0916948c4677268,dda85266a00db6a0] BatchObservationLoggingHandler : Batch observation ended: job=personImportJob step=importPersons observation=person.store parent=spring.batch.chunk.write duration=0.201ms store=in-memory persons=4
INFO [c0916948c4677268,dda85266a00db6a0] PersonStoreWriter              : Stored 1 persons
INFO [c0916948c4677268,dda85266a00db6a0] BatchObservationLoggingHandler : Batch observation ended: job=personImportJob step=importPersons observation=person.store parent=spring.batch.chunk.write duration=0.082ms store=in-memory persons=1
INFO [c0916948c4677268,dda85266a00db6a0] BatchObservationLoggingHandler : Batch step ended: job=personImportJob step=importPersons ... status=COMPLETED ... writeTime=4.873ms writeCalls=3
```

**With Micrometer Tracing**, the same run produces these spans for that step, in one trace
(checked by experiment, see [Once you export with OTLP](#once-you-export-with-otlp)):

```
spring.batch.job.launch.count
└── spring.batch.job                  personImportJob
    └── spring.batch.step             importPersons, attribute person.file=persons.csv
        ├── spring.batch.item.read    one per read
        ├── spring.batch.item.process one per item
        └── spring.batch.chunk.write  one per chunk
            └── person.store          attributes store=in-memory, persons=4
```

## The line

| Field | Content | In the span |
| --- | --- | --- |
| `job` | The job the observation runs in | |
| `step` | The step it runs in. Absent outside steps, e.g. in a `beforeJob` listener | |
| `observation` | Its name | The span name |
| `contextualName` | Its contextual name, only when set and different from its name | The span name, when set |
| `parent` | The name of the observation it's a child of: one of Spring Batch's, or one of yours. Absent when it has none | The parent span |
| `duration` | From its start to its stop | The span's duration |
| Its key-values | The low-cardinality ones, then the high-cardinality ones. A key named like one of the line's fields gets an `attr.` prefix, e.g. `attr.job` | The span's attributes |
| `failure` | The error recorded on it: class and message, with the root cause. Always last | The span's error |

The line is logged at `INFO`, or at `ERROR` when the observation recorded an error, even if
your code then handled it and the step went on.

## Which observations get a line

| Observation | Line | Tested |
| --- | --- | --- |
| Yours, created anywhere in a job: job and step listeners, tasklets, readers, processors, writers, or nested in another of yours | **Yes** | Yes |
| Yours, named by an `ObservationConvention`, e.g. created with `Observation.createNotStarted(convention, contextSupplier, registry)` or an `ObservationDocumentation` | **Yes**. `include` is matched against the name the convention gives | Yes |
| Yours, on the threads of a multi-threaded chunk step | **Yes**, with its step | Yes |
| Yours, in a step that runs inside another step on the same thread: a partition worker with the default task executor, the step of a `FlowStep`. In its listeners and item streams too, `afterStep` and `close()` included | **Yes**, with that step, not the one containing it | Yes |
| Yours, in the `afterJob` listener of a job run by a `JobStep`, or launched with `JobOperator.start(job, parameters)` from another job | **Yes**, with that job | Yes |
| Yours, in the `afterJob` listener of a job chained with `startNextInstance(...)` from another job's `afterJob` | **Yes**, but named after the **first** job: `startNextInstance` opens no launch observation, so the first job's launch is the current observation there. Use `JobOperator.start(job, parameters)` to chain jobs instead | Yes |
| Yours, started on one thread and stopped on another | **Yes**, with the job, step and correlation ids of the thread it started on | Yes |
| Yours, in a job or step that isn't a bean | **Yes**: the starter finds the job and step through Spring Batch's step scope. The line has no `parent`, and the job and step get no lines of their own | Yes |
| Yours, on a thread your own code starts | **No**, unless the observation context is propagated to that thread, so that its parent is an observation of the job | No, by design |
| Yours, outside any job, e.g. in a web request of the same application | **No** | Yes |
| Those of the instrumented libraries your code calls in a job, e.g. Spring's `RestClient` (`http.client.requests`) | **Yes**, like yours: the starter can't tell them apart. Use `include` below to keep only yours | Checked by experiment for `RestClient` |
| Spring Batch's own (`spring.batch.*`) | **No** line each: they make the job and step lines | Yes |
| One that is never stopped | **No** | No, by design |

To choose which ones are logged:

```properties
# only the observations whose names match, comma-separated, with * wildcards
batch.observation-logging.application-observations.include=person.*
# none; the job and step lines are still logged
batch.observation-logging.application-observations.enabled=false
```

The logger level applies too: at `ERROR`, only the lines of failed observations are kept.

## Where your code runs: the current observation

What `observationRegistry.getCurrentObservation()` returns depends on where your code runs.
An observation you create becomes its child, which gives the `parent` of its line, and a
key-value you add goes to it.

| Your code | Current observation: the `parent` of yours | `step` on the line of yours | Tested |
| --- | --- | --- | --- |
| A `beforeJob` listener | `spring.batch.job`: the job's | None | Yes |
| A tasklet | `spring.batch.step`: the step's | The step | Yes |
| A `beforeStep` listener | `spring.batch.step`: the step's | The step | Yes |
| An item reader | `spring.batch.item.read`: the read's | The step | Yes |
| An item processor | `spring.batch.item.process`: the item's | The step | Yes |
| An item writer | `spring.batch.chunk.write`: the chunk's | The step | Yes |
| An `afterStep` listener | `spring.batch.job`: the **job's**. Spring Batch has already closed the scope of the step's observation | The step: the starter takes it from Spring Batch's step scope, which is still open | Yes |
| An `afterJob` listener | `spring.batch.job.launch.count`, the launch's, when the job is launched with `JobOperator.start(job, parameters)`. The job's observation has already stopped | None | Yes |

So, to add a key-value to the step's own observation, do it in a tasklet or a `beforeStep`
listener, not in `afterStep`.

## Adding a key-value to Spring Batch's step observation

The sample's [`ImportStepListener`](../sample-batch/src/main/java/com/example/batch/sample/ImportStepListener.java)
adds the imported file to the step's observation, in `beforeStep`, where it is the current
observation:

```java
@Override
public void beforeStep(StepExecution stepExecution) {
	Observation step = this.observationRegistry.getCurrentObservation();   // spring.batch.step here
	if (step != null) {
		step.highCardinalityKeyValue("person.file", this.file);
	}
}
```

Today, the starter **doesn't print** it: the job and step lines don't change. With Micrometer
Tracing, it is an attribute of the step's span. Add it as a high-cardinality key-value: a
low-cardinality one would also become a tag of Spring Batch's step timer.

### Limitations

**Not printed.** The starter prints none of the key-values added to Spring Batch's step or job
observations, on the end lines or on the start lines. Only the other observation handlers get
them: span attributes with tracing, and timer tags with metrics for the low-cardinality ones.
Whether to print them is an open question, see
[Open questions](design/README.md#open-questions).

**Where a key-value lands depends on where your code runs.** It goes to the current
observation, which isn't always the step's:

| Your code | The key-value goes to | With tracing, an attribute of |
| --- | --- | --- |
| A tasklet, a `beforeStep` listener | The step's observation | The step's span |
| A `beforeJob` listener | The job's observation | The job's span |
| An item reader, processor or writer | The observation of that read, processed item or chunk write | That item's span, **not the step's** |
| An `afterStep` listener | The **job's** observation | The **job's** span, not the step's |
| An `afterJob` listener | The launch's observation, when the job is launched with `JobOperator.start(job, parameters)` | The launch's span |

Tested: the current observation in each case, see the table above; where the key-value goes
follows from it. The span attribute was checked by experiment, for `beforeStep` only.

**A value known only at the end of a step,** e.g. a number of rejected lines computed in
`afterStep`, can't reach the step's observation through `getCurrentObservation()`. Two ways
today:

- create an observation of your own, which gets its own line with the step's name, and
  becomes a span:

  ```java
  @Override
  public ExitStatus afterStep(StepExecution stepExecution) {
  	Observation.createNotStarted("person.import.summary", this.observationRegistry)
  		.highCardinalityKeyValue("rejected", String.valueOf(this.rejected))
  		.observe(() -> {
  		});
  	return null;
  }
  ```

  ```
  INFO Batch observation ended: job=personImportJob step=importPersons observation=person.import.summary parent=spring.batch.job duration=0.014ms rejected=3
  ```

  An observation created in `afterStep` is attributed to its step: tested. The line above is
  an illustration, not real output;
- or log the value yourself: your line carries the job and step correlation ids.

**`getCurrentObservation()` can return `null`** when no observation is current on the thread.
Always check, as the sample does. It happens:

- in a step that isn't a bean, run by a job that isn't a bean either: tested;
- in an `afterJob` listener of a job not launched with `JobOperator.start(job, parameters)`:
  the current observation is then whatever was current when the job was launched, often none.
  No, by design;
- on a thread your own code starts, unless the observation context is propagated to it. No,
  by design.

## Tests

- The starter's test `logsTheObservationsOfTheApplicationThatRunInAJob` runs a job that
  creates observations in each kind of code of the table above, on other threads, nested,
  named by a convention, stopped on another thread, failing, and outside the job. It asserts
  each line, the current observations, the correlation ids, the item times, and that the job
  and step lines don't change.
  `attributesTheObservationsOfNestedStepsAndJobsToThem` covers a partition worker, the step
  of a `FlowStep` and the child job of a `JobStep`;
  `logsTheObservationsOfTheApplicationInJobsAndStepsThatAreNotBeans` a job built in code;
  two other tests the `application-observations` properties.
- The sample's test `showsHowAnApplicationUsesTheObservationApi` asserts the three
  `Batch observation ended` lines of `person.store`, what another observation handler, such
  as a tracing one, receives (`person.store` under `spring.batch.chunk.write`, `person.file`
  on the step), and that the job and step lines don't change.
- The spans were checked by an experiment, not by a test of this repository.

## Good practices

- **Names.** Give your observations a common prefix, e.g. `person.`, so that `include` can
  keep them and only them.
- **Cardinality.** Use `highCardinalityKeyValue` for values that vary per run or per item: ids,
  counts, file names. Use `lowCardinalityKeyValue` only for values with a few possible values:
  they become metric tags. On Spring Batch's own observations, prefer high cardinality: a tag
  key that only some steps have is a problem for metric backends such as Prometheus.
- **Granularity.** An observation per item means a line per item today, and a span per item
  once exported. Observe a chunk, a file or a call to another system rather than each item,
  or filter with `include`.
- **Threads.** An observation started on a thread your own code creates has no parent, unless
  the observation context is propagated to that thread. The same goes for the correlation
  ids.

## Once you export with OTLP

1. Add `spring-boot-starter-opentelemetry`, and set where to send the spans:

   ```properties
   management.opentelemetry.tracing.export.otlp.endpoint=http://localhost:4318/v1/traces
   # Spring Boot keeps 10% of the traces by default
   management.tracing.sampling.probability=1.0
   ```

2. Your observations are exported as spans, and their key-values as span attributes, with no
   change to your code: see the tree above.
3. The starter's lines don't change, the `Batch observation ended` lines included. They then
   repeat what the spans hold. To drop them and keep the job and step lines, set
   `batch.observation-logging.application-observations.enabled=false`.
4. Spring Boot puts `traceId` and `spanId` in the MDC, and its default
   `logging.pattern.correlation` prints them. If you set that property to print the starter's
   ids, as the sample does, print both:

   ```properties
   logging.pattern.correlation=[%X{traceId:-},%X{spanId:-}] [%X{jobCorrelationId:-},%X{stepCorrelationId:-}]\u0020
   ```

   ```
   INFO [a860986b18d8dd41500dbb833c192452,778cb2e97608eb75] [80a7c0d875e6c382,acac63133db97621] PersonStoreWriter : Stored 4 persons
   ```

   A `Batch observation ended` line is logged after the scope of its observation has closed,
   so its `spanId` is the parent span's, not the observation's own span.

All of this was checked by an experiment: the sample with `spring-boot-starter-opentelemetry`
and an in-memory span exporter in place of OTLP. It checked the spans of a run, their
parents and attributes, the starter's unchanged lines, and the console pattern above. There
is no test for it in this repository.
