# Batch Processing Pattern — Advanced Temporal Workshop

Starter project for a hands-on workshop on the Temporal **batch processing** pattern, built with
Spring Boot 4 and the `temporal-spring-boot-starter`.

This is the **empty starter**: it boots, connects to Temporal, and runs its tests. No workflows or
activities yet — those arrive as workshop modules (exercise skeletons + solutions).

## Tech stack

| Component | Version | Notes |
|---|---|---|
| Java | 25 (LTS) | Gradle toolchain; auto-downloaded if not installed locally |
| Spring Boot | 4.1.1 | latest stable |
| Temporal Java SDK | 1.38.0 | `temporal-spring-boot-starter`, `temporal-testing` |
| Gradle | 9.7.1 | wrapper included, distribution checksum pinned |
| Test | JUnit 5 (Jupiter 6), Mockito 5, AssertJ | plus Temporal's time-skipping test server |

## Prerequisites

- Any JDK 17 or newer on `PATH` to launch Gradle — the build itself compiles and tests on **Java 25**,
  which Gradle provisions automatically via the foojay toolchain resolver
- [Temporal CLI](https://docs.temporal.io/cli) for the local dev server
- Docker (optional — only if you prefer a docker-compose Temporal cluster)

## Quickstart

Run the tests. These use the **in-process** test server, so no Temporal server is required:

```bash
./gradlew test
```

Start a local Temporal dev server (Web UI on http://localhost:8233):

```bash
temporal server start-dev
```

Run the application:

```bash
./gradlew bootRun
curl localhost:8080/actuator/health
```

## Project layout

```
settings.gradle                               Root project + toolchain resolver plugin
build.gradle                                  Spring Boot + Temporal + Mockito agent
gradle/wrapper/                               Gradle 9.7.1 wrapper (checksum-pinned)
src/main/java/io/temporal/workshop/batchprocessing/
    BatchProcessingApplication.java             Spring Boot entry point
src/main/resources/application.yml            spring.temporal.* configuration
src/test/java/io/temporal/workshop/batchprocessing/
    BatchProcessingApplicationTest.java         Context smoke test against the test server
src/test/resources/application-test.yml       Enables the in-process Temporal test server
```

## How the starter wires Temporal

`temporal-spring-boot-starter` auto-configures, from `spring.temporal.*`:

- `WorkflowServiceStubs` → connection to `spring.temporal.connection.target`
- `WorkflowClient` → for starting/signalling/querying workflows
- `WorkerFactory` + one `Worker` per task queue found by auto-discovery

Beans annotated with `@WorkflowImpl(taskQueues = "...")` and `@ActivityImpl(taskQueues = "...")`
inside `spring.temporal.workers-auto-discovery.packages` are registered automatically — no manual
worker bootstrap code.

Useful configuration knobs (see `src/main/resources/application.yml`):

| Property | Purpose |
|---|---|
| `spring.temporal.connection.target` | Server address (`TEMPORAL_ADDRESS` env override) |
| `spring.temporal.namespace` | Namespace (`TEMPORAL_NAMESPACE` env override) |
| `spring.temporal.connection.api-key` / `.mtls.*` + `enable-https` | Temporal Cloud auth |
| `spring.temporal.start-workers` | `false` = client-only process (no polling) |
| `spring.temporal.workers-auto-discovery.packages` | Packages scanned for workflow/activity beans |
| `spring.temporal.workflow-cache.*` | Sticky cache size / workflow threads |
| `spring.temporal.test-server.enabled` | In-process test server with time skipping (tests only) |

## Testing notes

- `application-test.yml` sets `spring.temporal.test-server.enabled: true`, so `@SpringBootTest`
  slices get a `TestWorkflowEnvironment` and a `WorkflowClient` bound to it. Workflow time can be
  skipped, which makes timer-heavy workflows (retry backoffs, human-approval timeouts) finish in
  milliseconds.
- Mockito 5 is attached via `-javaagent` in `build.gradle` (required on JDK 21+) instead of
  self-attaching, so mock-based activity tests run without JVM warnings.

## Spring Boot 4 specifics

Boot 4 renamed and split several artifacts; this build already uses the new coordinates:

- `spring-boot-starter-web` → **`spring-boot-starter-webmvc`**
- granular test starters: `spring-boot-starter-webmvc-test` alongside `spring-boot-starter-test`
- Boot 4's BOM manages Jackson 3 as primary while still managing Jackson 2 (2.21.x), which the
  Temporal SDK's payload converters use — both coexist on the classpath
- Boot 4's BOM also pulls protobuf **4.35.1**, newer than the SDK's own 3.25.x baseline. Verified
  working against both the in-process test server and a real `temporal server start-dev` (gRPC
  `DescribeNamespace` round-trip). Pin `protobuf-java` if you ever hit a gencode mismatch.

## Next steps

Workshop modules will be layered on top of this starter as `exercises/` skeletons with TODOs and
red tests, plus matching `solutions/` implementations. Candidate topics: saga compensation,
signals/queries/updates with validators, idempotency and deterministic IDs, heartbeats and activity
cancellation, child workflows, continue-as-new, versioning/patching, interceptors and observability.

## Troubleshooting

`io.grpc.StatusRuntimeException: UNAVAILABLE` on `bootRun` means no Temporal service is reachable at
`spring.temporal.connection.target`. Workers fail fast on purpose — `WorkerFactory.start()` calls
`DescribeNamespace` — so start the dev server (`temporal server start-dev`) and run again. Tests are
