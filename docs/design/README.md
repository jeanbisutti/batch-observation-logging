# Design decisions

This starter logs Spring Batch job and step executions from the Micrometer observations that
Spring Batch emits, and puts correlation ids in the logs. These pages record the constraints
it was built under, the decisions taken, the options set aside, and what each decision costs:
this one has the constraints, the summary, the risks and the open questions, and each
decision has a page of its own. The [README](../../README.md) and the pages it links to
describe the resulting behaviour.

Written in November 2026, for Spring Boot 4.2.0 (Spring Batch 6.1.0) and Spring Boot 4.0.10
(Spring Batch 6.0.6), the two versions the tests run on.

## Summary

| | Decision | Answers |
| --- | --- | --- |
| [D1](d1-observations.md) | Build on the Micrometer observations Spring Batch emits, never on its tables | C1, C3 |
| [D2](d2-logs-then-otlp.md) | Write that telemetry as log lines today, so that OTLP export stays a configuration change | G1 |
| [D3](d3-correlation-ids.md) | Generated job and step correlation ids, in the MDC, set and restored with Spring Batch's observations: ten decisions, each with why and what it costs | C2 |
| [D4](d4-programmatic-instrumentation.md) | Applications add monitoring information with Micrometer's Observation API, not with an API of the starter | G1 |
| [D5](d5-other-decisions.md) | No reflection, no job runner, two lines per job and step, never fail a batch | C3, C4 |

## Constraints and goals

| | Constraint or goal | Why |
| --- | --- | --- |
| C1 | **Don't depend on Spring Batch's tables** | Their schema changes between versions (see below). And with Spring Boot 4's `spring-boot-starter-batch`, there are no tables at all |
| C2 | **Correlation ids on the batch logs** | To pull out every line of one job run, or of one step execution: Spring Batch's lines, the application's and the starter's |
| C3 | Adding the dependency is enough: no change to the jobs | Initial requirement |
| C4 | No JFR, and no reflection on Spring Batch's internals | No JFR: initial requirement. No reflection: decided while building it, see [D5](d5-other-decisions.md) |
| G1 | **Logs today, OTLP export possible later** | Logs need no collector. OTLP is the target once a collector exists |

### Spring Batch's tables change

`spring-batch-core` ships the migration scripts of its schema, under
`org/springframework/batch/core/migration/`: for versions 2.2, 4.1, 4.3, 5.0 and 6.0. From the
PostgreSQL scripts of the 6.1.0 jar:

```sql
-- migration/5.0/migration-postgresql.sql (excerpt)
ALTER TABLE BATCH_STEP_EXECUTION ADD CREATE_TIME TIMESTAMP NOT NULL DEFAULT '1970-01-01 00:00:00';
ALTER TABLE BATCH_JOB_EXECUTION_PARAMS DROP COLUMN DATE_VAL;
ALTER TABLE BATCH_JOB_EXECUTION_PARAMS DROP COLUMN LONG_VAL;
ALTER TABLE BATCH_JOB_EXECUTION_PARAMS DROP COLUMN DOUBLE_VAL;
ALTER TABLE BATCH_JOB_EXECUTION_PARAMS RENAME TYPE_CD TO PARAMETER_TYPE;
ALTER TABLE BATCH_JOB_EXECUTION_PARAMS RENAME KEY_NAME TO PARAMETER_NAME;
ALTER TABLE BATCH_JOB_EXECUTION_PARAMS RENAME STRING_VAL TO PARAMETER_VALUE;

-- migration/6.0/migration-postgresql.sql
ALTER SEQUENCE BATCH_JOB_SEQ RENAME TO BATCH_JOB_INSTANCE_SEQ;
```

A query on the job parameters written for Spring Batch 4 fails on Spring Batch 5. Also, with
`spring-boot-starter-batch`, Spring Boot 4 runs Spring Batch with an in-memory job repository
that has no tables (`ResourcelessJobRepository`), with or without a `DataSource`. The JDBC
repository and its tables come with `spring-boot-starter-batch-jdbc`. The sample and the tests
of this repository use the in-memory one.

## Risks to watch when upgrading

- **Spring Batch renames an observation or a key-value.** The tests fail. Run them on the new
  version: `mvn -f batch-observation-logging-spring-boot-starter verify -Dspring-boot.version=<version>`.
- **Spring Batch changes the order of its calls.** The attribution of lines relies on it. For
  example, a step's observation scope is closed before its `afterStep` listeners run, and a
  job's observation stops before its `afterJob` listeners. The tests cover each case.
- **Micrometer changes when it asks handlers to support an observation.** Micrometer 1.18 asks
  before a convention has named the observation; the handler accounts for it, and a test
  covers it.

## Open questions

Choices not decided yet. The current behaviour is documented, with its limitations.

### Print the key-values an application adds to Spring Batch's step or job observation?

Today they aren't printed, see
[Limitations](../observation-api.md#limitations). Take a `beforeStep` listener that adds
`file=persons-2026-11-30.csv` (high cardinality) and `source=sftp` (low cardinality) to the
step's observation, in an application that sets `management.observations.key-values.region=eu`:

| Option | Appended to the step's end line |
| --- | --- |
| A. Don't print them (today) | Nothing |
| B. Print all of them, except Spring Batch's own `spring.batch.*` | `source=sftp region=eu file=persons-2026-11-30.csv` |
| C. Print the high-cardinality ones only, except `spring.batch.*` | `file=persons-2026-11-30.csv` |
| D. Print the keys listed in a property | The listed ones |

Things to know whatever the option:

- `region=eu` comes from Spring Boot: `management.observations.key-values.*` adds
  low-cardinality key-values to every observation when it stops, before the handlers see it
  (Spring Boot 4.2's `PropertiesObservationFilterPredicate`, Micrometer 1.18's
  `SimpleObservation.stop()`). With B, it would be on every end line.
- The values worth a log line (a file, a tenant, an id) must be high-cardinality anyway: as
  low-cardinality key-values, they would become tags of Spring Batch's timers, with one new
  metric series per value. That is why C prints the high-cardinality ones only.
- The start lines can't show these values: they are logged before the code runs.
- Only a tasklet, a `beforeStep` or a `beforeJob` listener reaches the step's or job's
  observation through `getCurrentObservation()`. An untested idea for values known at the end
  of a step: a `@StepScope` listener keeps the step's observation from `beforeStep` and adds to
  it in `afterStep`. Spring Batch stops the step's observation after `afterStep`, so the value
  would be on the end line.

Recommendation: C. The end lines then carry the business context the spans will carry, with
no new API and no setting.

### Other choices

- **Lines for the application's observations, on by default.** They include the observations of
  the libraries the code calls, e.g. a `RestClient` call per item gives a line per item. The
  alternative is off by default, or on only for the names given in `include`.
- **Level of an observation whose error the code handled**, e.g. after a retry or a fallback:
  `ERROR` today, like a failed step. `WARN` would keep `ERROR` for failed jobs and steps.
- **For the OTLP export of traces:**
  - the read, write and skip counts and the item times are only on the log lines, since
    Spring Batch's step span doesn't carry them; the starter could add them as span
    attributes;
  - the `Batch observation ended` lines repeat the spans; the starter could turn them off
    when tracing is present, or leave that to the property, as today;
  - export the log lines themselves in OTLP, with an OpenTelemetry appender for Logback.
- **A test of the spans in this repository.** The spans were only checked by an experiment. A
  Maven profile of the sample with an in-memory span exporter would turn it into a test.
