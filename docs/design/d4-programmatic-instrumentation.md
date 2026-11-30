# D4. Programmatic instrumentation: Micrometer's Observation API

Part of the [design decisions](README.md).

**Decision.** An application adds monitoring information with Micrometer's Observation API,
not with an API of the starter:

- each observation it creates in a job's code, on Spring Batch's threads or with the
  observation context propagated, gets one `Batch observation ended` line when it stops,
  unless the properties below filter it out. The line has its job, its step when it runs in
  one, its parent when it has one, its duration and its key-values. The observation becomes
  a span once tracing is on;
- the key-values of that observation are printed on its line, and become span attributes;
- key-values it adds to Spring Batch's own step or job observation aren't printed today, and
  become attributes of the step or job span. Which observation they reach depends on where
  the code runs, see [Limitations](../observation-api.md#limitations); whether to print them
  is an [open question](README.md#open-questions).

From the sample's
[`PersonStoreWriter`](../../sample-batch/src/main/java/com/example/batch/sample/PersonStoreWriter.java):

```java
Observation.createNotStarted("person.store", this.observationRegistry)
	.lowCardinalityKeyValue("store", "in-memory")
	.highCardinalityKeyValue("persons", String.valueOf(chunk.size()))
	.observe(() -> this.store.saveAll(chunk.getItems()));
```

```
INFO Batch observation ended: job=personImportJob step=importPersons observation=person.store parent=spring.batch.chunk.write duration=0.521ms store=in-memory persons=4
```

**Why.** The Observation API is the instrumentation standard of the Spring portfolio: Spring
Batch, Spring's HTTP clients and many libraries already use it. Code written against it
doesn't depend on the starter, and the same instrumentation feeds the logs today and spans
and metrics later (G1).

**Options set aside.**

| Option | Why not |
| --- | --- |
| An API of the starter, `BatchLogFields.addToStep(...)` and `addToJob(...)`, that appended fields to the end lines | It was built, then removed in favour of the Observation API. Code using it depends on the starter, and its fields only reach the logs, never spans or metrics |
| Add up the application's observations by name on the step's end line, e.g. `invoice.send.calls=12 invoice.send.time=340.215ms` | Fewer lines, but they don't match what the spans will show |
| Ignore the application's observations | Then the instrumentation shows nothing until tracing is on |

One line per observation was chosen because it mirrors a span: what the logs show today is
what the traces will show. Its cost is volume: an observation per item means a line per item.
The `batch.observation-logging.application-observations.include` and `.enabled` properties
select the observations to log, or none.

**Documentation.**

| Topic | Where |
| --- | --- |
| What the starter does with the Observation API, where code runs, the line, which observations get one, OTLP | README, [Using Micrometer's Observation API](../observation-api.md) |
| A documented example | The sample's [`PersonStoreWriter`](../../sample-batch/src/main/java/com/example/batch/sample/PersonStoreWriter.java) and [`ImportStepListener`](../../sample-batch/src/main/java/com/example/batch/sample/ImportStepListener.java) |
| The Observation API | Micrometer, [Observation](https://docs.micrometer.io/micrometer/reference/observation.html) and its [Introduction](https://docs.micrometer.io/micrometer/reference/observation/introduction.html) |
| Observations in Spring Boot: creating your own, turning some off | Spring Boot, [Observability](https://docs.spring.io/spring-boot/reference/actuator/observability.html) |
| Tracing, OTLP export, sampling, log correlation | Spring Boot, [Tracing](https://docs.spring.io/spring-boot/reference/actuator/tracing.html), and [Micrometer Tracing](https://docs.micrometer.io/tracing/reference/) |
| Spring Batch's observations | Spring Batch, [Micrometer support](https://docs.spring.io/spring-batch/reference/spring-batch-observability/micrometer.html) |
