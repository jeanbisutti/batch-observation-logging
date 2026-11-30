# What is instrumented, and what isn't

Part of the [batch observation logging](../README.md) documentation.

**The rule: the starter logs exactly what Spring Batch observes.** Spring Batch emits
observations only from jobs that extend `AbstractJob` and steps that extend `AbstractStep`,
and only when they have an observation registry. Spring gives that registry to the jobs and
steps that are **beans**. The starter adds no instrumentation of its own: it doesn't wrap your
jobs, steps, readers, processors or writers, and it uses no reflection.

The "Tested" column of the tables below uses three values:

| Value | Meaning |
| --- | --- |
| Yes | A test in this repository runs the case and asserts its lines |
| Checked by experiment | A one-off experiment ran the case on Spring Batch 6.0 and 6.1, but the repository has no test for it |
| No, by design | The behaviour follows from how Spring Batch works, and nothing runs the case |

The [code examples](#code-examples) after the tables show each case in code.

## Jobs

| Job | Start and end lines | Tested |
| --- | --- | --- |
| A job bean built with `JobBuilder` (`SimpleJob`, or `FlowJob` with flows, splits or conditional transitions) | **Yes** | Yes |
| A job bean that is a custom subclass of `SimpleJob` | **Yes** | Checked by experiment |
| A `@Lazy` job bean, or with `spring.main.lazy-initialization=true` | **Yes** | Checked by experiment |
| A job that isn't a bean, built and launched in code, or registered by hand in a `JobRegistry` | **No**, unless built with `.observationRegistry(registry)`. Its step beans are still logged | Yes |
| The child job of a `JobStep`, built inline | **No**. Its step beans are still logged | Checked by experiment |
| A job bean built with `.observationRegistry(ObservationRegistry.NOOP)` | **No** on Spring Batch 6.1. Spring Batch 6.0 replaces the registry of job beans, so it is logged there | Checked by experiment |
| A custom `Job` implementation that doesn't extend `AbstractJob` | **No**: Spring Batch emits no observation for it | No, by design |
| A `GroupAwareJob` bean wrapping a job that isn't a bean | **No**. If the wrapped job is a bean, it is logged under the name `group.job` | Checked by experiment |
| A launch rejected before the job runs (`JobInstanceAlreadyCompleteException`, invalid parameters...) | **No**: no job execution runs | Yes |

## Jobs and steps: bean setups that aren't logged

| Setup | Start and end lines | Tested |
| --- | --- | --- |
| Several `ObservationRegistry` beans, none of them `@Primary` | **No**, for every job and step. Spring Batch 6.1 logs a warning; 6.0 logs nothing | Checked by experiment |
| Jobs and steps declared in a child application context, e.g. `SpringApplicationBuilder.child(...)` | **No**, unless the child context declares its own `BatchObservabilityBeanPostProcessor` bean | Checked by experiment |
| Jobs and steps declared in the deprecated modular contexts of Spring Batch (`GenericApplicationContextFactory`) | **Yes**: Spring Batch copies the post-processors into them | Checked by experiment |
| A job or step bean created before the bean post-processors (Spring logs "is not eligible for getting processed by all BeanPostProcessors") | **No** | Checked by experiment |
| A job or step added with `registerSingleton(...)` | **No** | Checked by experiment |
| `management.observations.enable.spring.batch=false` | **No**, for every job and step | Checked by experiment |
| `management.observations.enable.spring.batch.step=false` | Job lines only | Checked by experiment |
| `management.observations.enable.spring.batch.job=false` | Step lines only, and no `jobCorrelationId` anywhere: it also turns off the launch observation | Checked by experiment |

## Steps

All the rows assume the step is a bean, except where stated.

| Step | Start and end lines | Item counts | Read/process/write times | Tested |
| --- | --- | --- | --- | --- |
| Chunk-oriented step, Spring Batch 6 API `chunk(size)` | **Yes** | **Yes** | **Yes** | Yes |
| Same, fault-tolerant (`skip`, `retry`) | **Yes** | **Yes** | **Yes**, except the single-item writes of a chunk scan (see [What the times include](#what-the-times-include)) | Skips: yes. Retries, chunk scan: no |
| Same, processing items on other threads (`taskExecutor`) | **Yes** | **Yes** | **Yes**; `processTime` adds up all threads | Yes |
| Chunk step built with the deprecated `chunk(size, transactionManager)` | **Yes** | **Yes** | **No**: `itemTimings=n/a` | Yes |
| Tasklet step | **Yes** | **Yes** (usually 0 items) | **No**: `itemTimings=n/a` | Yes |
| Partition manager step | **Yes** | **Yes**: the workers' counts added up | **No**: `itemTimings=n/a` | Yes |
| Partition worker step | **Yes**, one line pair per partition | **Yes** | **Yes** if chunk-oriented | Yes |
| Flow step (`FlowStep`) | **Yes** | **Yes** (usually 0 items) | **No**: `itemTimings=n/a` | Yes |
| Steps inside a flow step, a flow or a split | **Yes** | **Yes** | **Yes** if chunk-oriented | Yes |
| Job step (`JobStep`) | **Yes**, and the child job gets its own lines | **Yes** (0 items) | **No**: `itemTimings=n/a` | Yes |
| A step bean run by a job that isn't a bean | **Yes**, but there are no job lines | **Yes** | **Yes** if chunk-oriented | Yes |
| A `@JobScope` step bean, its `@Bean` method declaring `Step` | **Yes** | **Yes** | **Yes** if chunk-oriented | Checked by experiment |
| A `@JobScope` step bean, its `@Bean` method declaring a concrete class such as `TaskletStep` | The application **fails to start**, see the warning at the top | | | Checked by experiment |
| A step bean produced by a `FactoryBean`, or a prototype-scoped step bean | **Yes** | **Yes** | **Yes** if chunk-oriented | Checked by experiment |
| **A step that isn't a bean**: built inline in a job | **No**, see [Steps that are not beans](examples.md#steps-that-are-not-beans) | No | No | Yes |
| **A step that isn't a bean**: an inline partition worker, a step of an inline flow or split, the inner step of an inline `FlowStep`, a step built at runtime | **No** | No | No | Checked by experiment |
| **A step called through its `@Bean` method** in a `@Configuration(proxyBeanMethods = false)` class, e.g. `.start(importStep(jobRepository))` | **No**: the job runs a new instance, which isn't the bean | No | No | Yes |
| The same call in a `@Configuration` class with `proxyBeanMethods = true` (the default) | **Yes**: the call returns the bean | **Yes** | **Yes** if chunk-oriented | Checked by experiment |
| A step that isn't a bean, built with `.observationRegistry(observationRegistry)` | **Yes** | **Yes** | **Yes** if chunk-oriented | Yes |
| A step bean built with `.observationRegistry(ObservationRegistry.NOOP)` | **No** on Spring Batch 6.1. Spring Batch 6.0 replaces the registry of step beans, so it is logged there | No | No | Yes, on both versions |
| A custom `Step` implementation that doesn't extend `AbstractStep` | **No**: Spring Batch emits no observation for it | No | No | Yes |
| A step that a restart doesn't run because it already completed | **No**: Spring Batch doesn't execute it | No | No | No, by design |
| Remote partitioning or remote chunking | Each JVM logs the steps it runs, if it has the starter and the steps are beans | | | No |

## Code examples

In these examples, `reader`, `processor`, `writer`, `partitioner` and `transactionManager`
stand for your own beans.

### Logged: a job and its steps declared as beans

```java
@Bean
Job importJob(JobRepository jobRepository, Step importStep, Step reportStep) {
	return new JobBuilder("importJob", jobRepository).start(importStep).next(reportStep).build();
}

@Bean
Step importStep(JobRepository jobRepository) {
	return new StepBuilder("importStep", jobRepository).<Person, Person>chunk(100)
		.transactionManager(transactionManager)
		.reader(reader)
		.processor(processor)
		.writer(writer)
		.build();
}

@Bean
Step reportStep(JobRepository jobRepository) {
	return new StepBuilder("reportStep", jobRepository)
		.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, transactionManager)
		.build();
}
```

- `importJob`: start and end lines.
- `importStep`: start and end lines, with item counts and read/process/write times.
- `reportStep`: start and end lines, with item counts and `itemTimings=n/a`, because a tasklet
  step emits no item-level observations.

Tested: yes.

### Logged: fault-tolerant and multi-threaded chunk steps

```java
@Bean
Step importStep(JobRepository jobRepository) {
	return new StepBuilder("importStep", jobRepository).<Person, Person>chunk(100)
		.transactionManager(transactionManager)
		.reader(reader)
		.processor(processor)
		.writer(writer)
		.faultTolerant()
		.skip(IllegalArgumentException.class)          // skips are counted: *SkipCount and *Errors
		.skipLimit(10)
		.taskExecutor(new SimpleAsyncTaskExecutor())   // items processed on other threads are still counted
		.build();
}
```

- Start and end lines, with item counts and read/process/write times.

Tested: skips, and processing on other threads, in separate tests.

### Logged without item times: the deprecated `chunk(size, transactionManager)` API

```java
@Bean
@SuppressWarnings("removal")
Step legacyStep(JobRepository jobRepository) {
	return new StepBuilder("legacyStep", jobRepository).<Person, Person>chunk(100, transactionManager) // deprecated
		.reader(reader)
		.processor(processor)
		.writer(writer)
		.build();
}
```

- Start and end lines, with item counts, and `itemTimings=n/a reason="chunk step built with the
  deprecated chunk(size, transactionManager) API, which emits no item-level observations"`.
- To get the times, use the Spring Batch 6 API:
  `.chunk(100).transactionManager(transactionManager)`.

Tested: yes.

### Logged: a partitioned step whose worker is a bean

```java
@Bean
Step managerStep(JobRepository jobRepository, Step workerStep) {
	return new StepBuilder("managerStep", jobRepository)
		.partitioner("workerStep", partitioner)
		.step(workerStep)   // a bean
		.gridSize(4)
		.build();
}

@Bean
Step workerStep(JobRepository jobRepository) {
	return new StepBuilder("workerStep", jobRepository).<Person, Person>chunk(100)
		.transactionManager(transactionManager)
		.reader(reader)
		.writer(writer)
		.build();
}
```

- `managerStep`: start and end lines, with the workers' counts added up, and
  `itemTimings=n/a`.
- Each partition (`workerStep:partition0`, `workerStep:partition1`...): start and end lines,
  with item counts and times.

Tested: yes.

### Not logged: a partition worker built inline

```java
@Bean
Step managerStep(JobRepository jobRepository) {
	return new StepBuilder("managerStep", jobRepository)
		.partitioner("workerStep", partitioner)
		.step(new StepBuilder("workerStep", jobRepository).<Person, Person>chunk(100)
			.transactionManager(transactionManager)
			.reader(reader)
			.writer(writer)
			.build())       // not a bean
		.gridSize(4)
		.build();
}
```

- `managerStep` is logged. The partitions are **not**.
- Fix: declare the worker as a bean, as in the previous example.

Tested: no, by design. It's the same mechanism as the inline steps below.

### Logged: splits, flows and flow steps made of step beans

```java
@Bean
Job splitJob(JobRepository jobRepository, Step stepA, Step stepB) {
	Flow flowA = new FlowBuilder<Flow>("flowA").start(stepA).build();
	Flow flowB = new FlowBuilder<Flow>("flowB").start(stepB).build();
	return new JobBuilder("splitJob", jobRepository).start(flowA)
		.split(new SimpleAsyncTaskExecutor())
		.add(flowB)
		.end()
		.build();
}

@Bean
Step outerFlowStep(JobRepository jobRepository, Step innerStep) {
	Flow innerFlow = new FlowBuilder<Flow>("innerFlow").start(innerStep).build();
	return new StepBuilder("outerFlowStep", jobRepository).flow(innerFlow).build();
}
```

- `stepA`, `stepB` and `innerStep`: start and end lines, with counts and times. The flows
  don't need to be beans; the steps do.
- `outerFlowStep`: start and end lines, with `itemTimings=n/a`.

Tested: yes.

### Logged: a job running another job (`JobStep`)

```java
@Bean
Step childJobStep(JobRepository jobRepository, Job childJob, JobOperator jobOperator) {
	return new StepBuilder("childJobStep", jobRepository).job(childJob).operator(jobOperator).build();
}
```

- `childJobStep`: start and end lines, with `itemTimings=n/a`.
- `childJob`, a bean: its own job start and end lines. Its step beans get their own lines.
- If the child job is built inline, as in `.job(new JobBuilder("childJob", jobRepository)...build())`,
  it is **not** a bean, so it gets **no** job lines. Its step beans are still logged.

Tested: the child job as a bean, yes. Built inline: no, by design.

### Not logged: steps built inline in a job

```java
@Bean
Job importJob(JobRepository jobRepository) {
	Step importStep = new StepBuilder("importStep", jobRepository).<Person, Person>chunk(100)
		.transactionManager(transactionManager)
		.reader(reader)
		.processor(processor)
		.writer(writer)
		.build();   // not a bean: Spring Batch emits no observation for it
	return new JobBuilder("importJob", jobRepository).start(importStep).build();
}
```

- `importJob`: start and end lines. `importStep`: **nothing**.
- This applies to every step that isn't a bean, including steps of flows or splits built
  inline.

There are two fixes:

- Declare the step as a bean, as in the first example.
- Or give the step the registry in its builder:

  ```java
  @Bean
  Job importJob(JobRepository jobRepository, ObservationRegistry observationRegistry) {
  	Step importStep = new StepBuilder("importStep", jobRepository).<Person, Person>chunk(100)
  		.transactionManager(transactionManager)
  		.reader(reader)
  		.processor(processor)
  		.writer(writer)
  		.observationRegistry(observationRegistry)   // observed, so logged
  		.build();
  	return new JobBuilder("importJob", jobRepository).start(importStep).build();
  }
  ```

Tested: yes, the inline step that isn't logged and the fix with `.observationRegistry(...)`.

### Not logged: a step's `@Bean` method called directly, with `proxyBeanMethods = false`

```java
@Configuration(proxyBeanMethods = false)
class ImportJobConfiguration {

	@Bean
	Job importJob(JobRepository jobRepository) {
		return new JobBuilder("importJob", jobRepository)
			.start(importStep(jobRepository))   // a plain method call: a new instance, not the bean
			.build();
	}

	@Bean
	Step importStep(JobRepository jobRepository) {
		return new StepBuilder("importStep", jobRepository).<Person, Person>chunk(100)
			.transactionManager(transactionManager)
			.reader(reader)
			.writer(writer)
			.build();
	}

}
```

- `importJob`: start and end lines. `importStep`: **nothing**. A bean named `importStep`
  exists, but the job runs the other instance.
- Fix: inject the step:

  ```java
  @Bean
  Job importJob(JobRepository jobRepository, Step importStep) {   // the bean
  	return new JobBuilder("importJob", jobRepository).start(importStep).build();
  }
  ```

- With `proxyBeanMethods = true`, the default, the direct call returns the bean and the step
  is logged.

Tested: `proxyBeanMethods = false`, yes. `proxyBeanMethods = true`: checked by experiment.

### Fails to start: a `@JobScope` step bean declared with a concrete class

```java
@Bean
@JobScope
TaskletStep importStep(JobRepository jobRepository) {   // concrete class: the application fails to start
	return new StepBuilder("importStep", jobRepository)
		.tasklet(tasklet, transactionManager)
		.build();
}
```

When a job bean uses this step and an `ObservationRegistry` bean exists, the application fails
to start with `No context holder available for job scope`. Spring Batch's
`BatchObservabilityBeanPostProcessor` calls the step's scoped proxy at startup, outside any
job. The proxy is a subclass of `TaskletStep`, so the post-processor takes it for a step and
asks it for its observation registry, and the proxy can only reach the real step inside a
running job.

This comes from Spring Batch, not from this starter, whose part is only to provide an
`ObservationRegistry` bean. A reproduction with plain Spring Boot and Spring Batch, and an
`ObservationRegistry` bean of the application's own, fails the same way:

| Configuration, with a job using the step | Without an `ObservationRegistry` bean | With one |
| --- | --- | --- |
| `@JobScope TaskletStep` | Starts | **Fails to start** |
| `@JobScope Step` | Starts | Starts |
| An unscoped step with a `@StepScope` tasklet | Starts | Starts |

**Fix 1, the recommended one: don't scope the step.** Scope what needs the job parameters: its
tasklet, reader or writer. Spring Batch advises against scoping steps, with job or step scope
([spring-batch#3900](https://github.com/spring-projects/spring-batch/issues/3900)). The step is
logged as usual.

```java
@Bean
@StepScope
Tasklet importTasklet(@Value("#{jobParameters['file']}") String file) {   // late binding here
	return (contribution, chunkContext) -> {
		...
		return RepeatStatus.FINISHED;
	};
}

@Bean
Step importStep(JobRepository jobRepository, Tasklet importTasklet) {   // not scoped: logged
	return new StepBuilder("importStep", jobRepository)
		.tasklet(importTasklet, transactionManager)
		.build();
}
```

**Fix 2: declare `Step` as the return type.** The proxy then only implements `Step`, the
post-processor leaves it alone, and the real step gets the registry when the job creates it,
so it is logged. A job-scoped step has other problems in Spring Batch, though: for example,
`JobOperator.stop()` fails on it from another thread (the same issue).

```java
@Bean
@JobScope
Step importStep(JobRepository jobRepository) {   // starts, logged
	...
}
```

Checked by experiment, on Spring Batch 6.0.6 and 6.1.0: the failure with and without this
starter, and both fixes. The post-processor's code is the same on Spring Batch's `main`
branch.

### Not logged: a step with an explicit `NOOP` observation registry

```java
@Bean
Step quietStep(JobRepository jobRepository) {
	return new StepBuilder("quietStep", jobRepository)
		.tasklet((contribution, chunkContext) -> RepeatStatus.FINISHED, transactionManager)
		.observationRegistry(ObservationRegistry.NOOP)
		.build();
}
```

- Spring Batch 6.1 (Spring Boot 4.2): `quietStep` is **not** logged.
- Spring Batch 6.0 (Spring Boot 4.0 and 4.1): it **is** logged, because Spring Batch 6.0
  replaces the registry of step beans.

Tested: yes, on both versions.

### Not logged: a custom `Step` implementation

```java
@Bean
Step customStep() {
	return new Step() {   // doesn't extend AbstractStep: Spring Batch emits no observation for it

		@Override
		public String getName() {
			return "customStep";
		}

		@Override
		public void execute(StepExecution stepExecution) {
			// ...
		}

	};
}
```

- `customStep`: **nothing**. Its job's lines are still logged, and the job's `steps=` count
  includes it.
- The same goes for a custom `Job` that doesn't extend `AbstractJob`.

Tested: the custom `Step`, yes. The custom `Job`: no, by design.

### Not logged: a launch that Spring Batch rejects

```java
jobOperator.start(importJob, parameters);   // runs: logged
jobOperator.start(importJob, parameters);   // JobInstanceAlreadyCompleteException: nothing logged
```

Spring Batch rejects the second launch before it creates a job execution, so no observation
starts. The same happens when invalid job parameters are rejected at launch.

Tested: yes, for the instance already completed.

### Not logged: Spring Batch observations turned off

```properties
# No job or step line, and no correlation id: Spring Batch emits no observation at all.
# Your own observations still get their 'Batch observation ended' lines, without ids
management.observations.enable.spring.batch=false

# Job and step lines are logged, but readTime and processTime are n/a
management.observations.enable.spring.batch.item=false

# Logged as usual: this only removes Spring Batch's meters
management.metrics.enable.spring.batch=false
```

Tested: `management.observations.enable.spring.batch.item=false`, yes.
`management.observations.enable.spring.batch=false`: checked by experiment.
`management.metrics.enable.spring.batch=false`: no, by design.

## Observations and other signals

| Signal | Used |
| --- | --- |
| `spring.batch.job` observation | **Yes**: job start and end lines |
| `spring.batch.step` observation | **Yes**: step start and end lines |
| `spring.batch.item.read`, `spring.batch.item.process`, `spring.batch.chunk.write` observations | **Yes**: added up into the step's end line, never logged one by one |
| `spring.batch.job.launch.count` observation (job operator) | **Yes**, for the [correlation ids](correlation-ids.md) only: the job id is created when it starts. Nothing is logged for it |
| Other observations: your own, and those of the libraries your code calls, e.g. HTTP clients | **Yes** when they run in a job: one `Batch observation ended` line each, see [Using Micrometer's Observation API](observation-api.md). Their time is also part of the item observation that contains them |
| Spring Batch's JFR events | No |
| Spring Batch's Micrometer meters (timers of legacy chunk steps...) | No |
| `StepExecution` and `JobExecution` | **Yes**: item counts, statuses, failures, number of steps |

## What the times include

| | In `duration` | In `readTime` / `processTime` / `writeTime` |
| --- | --- | --- |
| Reader, processor and writer calls, and everything they call | Yes | Yes |
| Item listeners (`beforeRead`, `afterProcess`, `onWriteError`...) | Yes | Yes |
| Retries | Yes | Yes: they run inside one observation |
| Single-item writes of a chunk scan, after a skippable write error | Yes | No: Spring Batch doesn't observe them |
| Transaction commit and rollback | Yes | No |
| Chunk listeners (`beforeChunk`, `afterChunk`) | Yes | No |
| Opening and updating item streams | Yes | No |
| Closing item streams | No: Spring Batch closes them after the step observation stops | No |
| Step listeners (`beforeStep`, `afterStep`) | Yes, in the step's `duration` | No |
| Job listeners (`beforeJob`) | Yes, in the job's `duration` | No |
| Job listeners (`afterJob`) | No: they run after the job observation stops | No |

## Versions

| Spring Boot | Spring Batch | Tested |
| --- | --- | --- |
| 4.2.0 | 6.1.0 | Yes: the starter and the sample |
| 4.0.10 | 6.0.6 | Yes: the starter |
| 4.1.x | 6.0.x | No. It uses the same Spring Batch line as 4.0.x |
