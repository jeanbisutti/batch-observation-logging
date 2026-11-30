# Batch observation logging

A Spring Boot 4 / Spring Batch 6 starter that logs batch executions from the Micrometer
observations Spring Batch emits. It uses no JFR and no reflection.

> [!IMPORTANT]
> **Only jobs and steps that are Spring beans are logged.**
>
> A job or step that isn't a bean emits no observation, so **nothing is logged for it, not
> even when it fails**. This covers:
> - a step or job built with `new StepBuilder(...)` or `new JobBuilder(...)` inside another
>   `@Bean` method;
> - a partition worker, a step of a flow or split, or a `JobStep`'s child job built that way;
> - a job built and launched in code.
>
> The job's end line still counts such steps in `steps=` and names a failed one in
> `failedStep=`. The one way to log a job or step that isn't a bean is to pass the registry
> to its builder: `.observationRegistry(observationRegistry)`.
>
> Each job and each step is judged on its own. A step bean run by a job that isn't a bean
> gets its step lines but no job lines.
>
> The `Batch observation ended` lines of [your own observations](docs/observation-api.md)
> are the exception: they're logged in any job, bean or not.
>
> **Being a bean is necessary, not sufficient.** A job or step bean is **not** logged when:
> - it doesn't extend `AbstractJob` or `AbstractStep`, e.g. a custom `Step` or `Job`
>   implementation, or a `GroupAwareJob` wrapping a job that isn't a bean;
> - it was built with `.observationRegistry(ObservationRegistry.NOOP)`. This applies on
>   Spring Batch 6.1; Spring Batch 6.0 replaces that registry, so the bean is logged there;
> - the application has several `ObservationRegistry` beans and none is `@Primary`;
> - it is declared in a child application context, unless that context declares its own
>   `BatchObservabilityBeanPostProcessor`;
> - it is created before the bean post-processors, when Spring logs "is not eligible for
>   getting processed by all BeanPostProcessors", or added with `registerSingleton(...)`;
> - Spring Batch observations are turned off with
>   `management.observations.enable.spring.batch=false`, or `.job=false` / `.step=false`.
>
> **Trap.** In a `@Configuration(proxyBeanMethods = false)` class,
> `.start(importStep(jobRepository))` calls the `@Bean` method and gets a new instance, which
> is **not** the bean, so it isn't logged. Inject the step as a parameter of the job's `@Bean`
> method instead.
>
> Details, tests and code: [What is instrumented, and what isn't](docs/instrumentation.md).

> [!WARNING]
> **A job-scoped step declared with a concrete class prevents startup.** An application fails
> to start with `No context holder available for job scope` when it has an
> `ObservationRegistry` bean, which this starter provides, and a job using a step like this
> one:
>
> ```java
> @Bean
> @JobScope
> TaskletStep importStep(...)   // a concrete class as the return type
> ```
>
> This comes from Spring Batch, not from this starter: plain Spring Boot and Spring Batch fail
> the same way as soon as an `ObservationRegistry` bean exists. Spring Batch's
> `BatchObservabilityBeanPostProcessor` calls the step's scoped proxy at startup, outside any
> job. Checked on Spring Batch 6.0.6 and 6.1.0.
>
> Fixes, best first:
> 1. **Don't scope the step.** Scope what needs the job parameters instead: its tasklet,
>    reader or writer. That is Spring Batch's own advice: a step shouldn't be job- or
>    step-scoped
>    ([spring-batch#3900](https://github.com/spring-projects/spring-batch/issues/3900)). The
>    step is logged as usual.
> 2. **Declare `Step` as the return type.** The application starts and the step is logged,
>    but a job-scoped step has other problems in Spring Batch, e.g. with
>    `JobOperator.stop()` (the same issue).
>
> Code: [Fails to start: a `@JobScope` step bean declared with a concrete class](docs/instrumentation.md#fails-to-start-a-jobscope-step-bean-declared-with-a-concrete-class).

| Folder | Content |
| --- | --- |
| [`batch-observation-logging-spring-boot-starter`](batch-observation-logging-spring-boot-starter) | The starter |
| [`sample-batch`](sample-batch) | A Spring Batch application that uses it |

## Documentation

| Page | Content |
| --- | --- |
| This README | The rules above, usage, the lines logged, log levels, configuration, build |
| [Correlation ids](docs/correlation-ids.md) | The job and step ids put in the MDC: which lines carry them, how to see them, how to turn them off |
| [Using Micrometer's Observation API](docs/observation-api.md) | Adding your own monitoring information: observations that are logged today and become spans with OTLP |
| [What is instrumented, and what isn't](docs/instrumentation.md) | Every kind of job, step and setup, logged or not, with code |
| [Examples](docs/examples.md) | Real log lines, case by case |
| [How it works](docs/how-it-works.md) | The internals, and behaviour to know about |
| [Build and test](docs/build-and-test.md) | Commands, and what the tests cover |
| [Design decisions](docs/design/README.md) | Why it is built this way: on Micrometer observations rather than on Spring Batch's tables, with logs today and OTLP export possible later, and generated correlation ids |

## Usage

Add the dependency. Jobs and steps declared as Spring beans are logged without any change.
Steps built inline need one change, see [Steps that are not beans](docs/examples.md#steps-that-are-not-beans).
For the full list of what is logged and what isn't, see
[What is instrumented, and what isn't](docs/instrumentation.md).

```xml
<dependency>
	<groupId>com.example</groupId>
	<artifactId>batch-observation-logging-spring-boot-starter</artifactId>
	<version>0.1.0-SNAPSHOT</version>
</dependency>
```

## What is logged

| Line | When | Content |
| --- | --- | --- |
| `Batch job started` | A job execution starts | Job name and ids |
| `Batch step started` | A step execution starts | Job and step names and ids |
| `Batch step ended` | A step execution ends | How the step ended, item counts, read/process/write time, and the failure if any |
| `Batch job ended` | A job execution ends | How the job ended, and the failure if any |
| `Batch observation ended` | An observation that your code creates while a job runs ends: the future span, see [Using Micrometer's Observation API](docs/observation-api.md) | Its name, job, step, parent, duration and key-values, and the failure if any |

So each job and each step gets two lines: one when it starts and one when it ends. Spring
Batch's item-level observations never get a line each: they are added up into the step's
end line. Your own observations do get a line each, so an observation that you create for
each item means a line for each item.

The starter also puts a job and a step correlation id in the MDC while they run, so that
Spring Batch's lines and your application's lines can be traced to their job and step. See
[Correlation ids](docs/correlation-ids.md).

Each line is a set of `key=value` pairs. A value that contains spaces, quotes or line breaks
is quoted and escaped, so each message stays on one line. The failure, which can be long,
always comes last.

## Log levels

| Line | Level |
| --- | --- |
| `Batch job started`, `Batch step started` | Always `INFO` |
| `Batch job ended`, `Batch step ended` | Depends on how the job or step ended, see the table below |
| `Batch observation ended` | `INFO`, or `ERROR` when the observation recorded an error |

| Status of the job or step execution when it ends | Level of its end line |
| --- | --- |
| `COMPLETED` | `INFO` |
| `FAILED`, `UNKNOWN` | `ERROR` |
| `STOPPED` and any other status (not a failure) | `WARN` |

All the lines use the logger
`com.example.batch.observation.logging.BatchObservationLoggingHandler`. Set its level to
filter them:

| `logging.level.com.example.batch.observation.logging` | Lines kept |
| --- | --- |
| `INFO` (default) | All of them: starts, the ends of completed, stopped and failed jobs and steps, and your observations |
| `WARN` | The ends of stopped and failed jobs and steps, and your failed observations |
| `ERROR` | The ends of failed jobs and steps, and your failed observations |
| `OFF` | None. The [correlation ids](docs/correlation-ids.md) are still put in the MDC. To turn the ids off too, use `batch.observation-logging.enabled=false` (see [Configuration](#configuration)) |

## Configuration

| Property | Default | Description |
| --- | --- | --- |
| `batch.observation-logging.enabled` | `true` | Set to `false` to turn the starter off, correlation ids included. |
| `batch.observation-logging.correlation-ids.enabled` | `true` | Set to `false` to stop putting the [correlation ids](docs/correlation-ids.md) in the MDC. The job and step lines are still logged. |
| `batch.observation-logging.application-observations.enabled` | `true` | Set to `false` to stop logging the observations your code creates in jobs (`Batch observation ended`). The job and step lines are still logged. |
| `batch.observation-logging.application-observations.include` | Empty: all of them | The names of the observations to log, comma-separated, with `*` wildcards, e.g. `person.*`. See [Which observations get a line](docs/observation-api.md#which-observations-get-a-line). |

To keep only some lines, set the logger level, see [Log levels](#log-levels).

## Build

```shell
mvn verify                                                                                    # both modules, Spring Boot 4.2.0 / Spring Batch 6.1.0
mvn -f batch-observation-logging-spring-boot-starter verify -Dspring-boot.version=4.0.10      # the starter on Spring Batch 6.0.x
java -jar sample-batch/target/sample-batch-0.1.0-SNAPSHOT.jar                                 # runs the sample
```

More commands, and what the tests cover: [Build and test](docs/build-and-test.md).
