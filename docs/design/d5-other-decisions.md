# D5. Other decisions

Part of the [design decisions](README.md).

| Decision | Why | Cost |
| --- | --- | --- |
| **No reflection on Spring Batch's internals** | A post-processor that instrumented the steps that aren't beans was built with reflection, then removed. It relied on internals that can change in any version, the same risk as the tables (C1), and a review found it broke nested flows, the `stop()` of flow jobs, and `@JobScope` proxies | Steps that aren't beans aren't logged, unless their builder gets `.observationRegistry(...)` |
| **Depend on `spring-batch-core` and `spring-boot-micrometer-observation`, not on Spring Boot's batch module** | Spring Boot's batch module brings `JobLauncherApplicationRunner`, which runs the jobs at startup: adding a logging dependency mustn't start jobs. `spring-boot-micrometer-observation` guarantees an `ObservationRegistry` even without Actuator | None found |
| **Two lines per job and step, never one per Spring Batch item** | A readable volume. Item observations are added up on the step's end line, which also holds the outcome, the counts and the failure. A separate summary line was merged into it | Per-item detail comes with spans |
| **Levels follow the outcome**: starts at `INFO`; ends at `INFO` when completed, `ERROR` when failed or unknown, `WARN` otherwise | Setting the logger's level keeps only failures, or only stops and failures | None found |
| **Never fail a batch at run time** | Logging is not worth a failed job: an error in the handler is caught, reported once at `WARN`, then at `DEBUG` | A logging bug shows as a missing line, not as a failure. Adding the starter can still stop an application from starting: a `@JobScope` step bean whose `@Bean` method declares a concrete class, such as `TaskletStep`, fails once an `ObservationRegistry` exists, and the starter provides one. The cause is in Spring Batch, which fails the same way without the starter. Not scoping the step fixes it, see the README's warning |
