# Mastra Core 1.91.0 cancellation/shutdown reproduction

This is a standalone, synthetic reproduction. It uses a deterministic local model fixture, PostgreSQL and Redis Streams; no API keys, real model, application or UI are required.

## Observed behavior (Linux x64, Node 24.22.0)

Tested with published, unmodified @mastra/core 1.91.0 (npm integrity sha512-QOd+2zBZNM9xu2QwuwXCe+SD4TEABl8rkoPSv7JeuovxfsMtZOoU5/Sc9MTUyC3eUGOdIj+gvuSaJ17ZPsgmDw==), @mastra/pg 1.41.1, @mastra/redis-streams 0.11.1, @mastra/redis 1.5.0, @mastra/memory 1.45.0, ioredis 6.1.1, isolated PostgreSQL 18.7 and Redis 7.0.15.

| Scenario | Native terminal | shutdown() resolved | Natural process exit (since shutdown invocation) | CPU time (since shutdown invocation) |
|---|---|---:|---:|---:|
| Normal completion, instrumented | success | 7 ms | 10 ms | 7 ms |
| Cancel, instrumented | aborted | 931 ms | 119,902 ms | 119,622 ms |
| Normal completion, no instrumentation | success | 8 ms | 10 ms | 8 ms |
| Cancel, no instrumentation | aborted | 1,061 ms | 119,857 ms | 118,859 ms |

The instrumented cancel run counted 3,837,766 rejected loadWorkflowRunStatus calls and 3,837,765 rejected getWorkflowRunById calls **after** storage.close() returned. These count rejected method calls; they do not imply SQL requests reached the database. The uninstrumented repeat confirms the delay is not caused by those wrappers. No healthy data or production services were accessed.

The script does not call process.exit(): it observes Node's natural exit so that an unresolved background activity cannot be hidden by forcing termination.

## Steps to reproduce

Use a dedicated disposable PostgreSQL 18 database and Redis 7 instance. Do not point the reproducer at an existing application or production database. For example, with Docker (in two terminals):

```sh
docker run --rm --name mastra-repro-pg -e POSTGRES_USER=fixture -e POSTGRES_PASSWORD=fixture -e POSTGRES_DB=fixture -p 127.0.0.1:15432:5432 postgres:18
docker run --rm --name mastra-repro-redis -p 127.0.0.1:16379:6379 redis:7.0.15
```

In another terminal (Node 24):

```sh
npm ci --ignore-scripts
export PG_URL=postgresql://fixture:fixture@127.0.0.1:15432/fixture
export REDIS_URL=redis://127.0.0.1:16379
node reproduce.mjs success
node reproduce.mjs cancel
# Independent control without any storage instrumentation:
node reproduce-uninstrumented.mjs success
node reproduce-uninstrumented.mjs cancel
```

Wait for each process to exit naturally. The cancel cases may take two minutes and use roughly one CPU core until then. The database schema is initialized by the SDK. Stop the two disposable containers when done. The uninstrumented script intentionally does not collect storage close or rejection counts; only compare its native terminal, elapsed time, shutdown resolution, and CPU time.

## Expected behavior

After the canceled run reaches its native aborted terminal and shutdown has closed its resources, the process should become idle and exit promptly. A disconnected bus and closed store should not cause an unthrottled background retry loop. Remote cancellation reliability still needs to be retained while the service is operational or draining.

## Suspected source

In the 1.91.0 [agent source](https://github.com/mastra-ai/mastra/blob/@mastra%2Fcore@1.91.0/packages/core/src/agent/agent.ts#L10284-L10325), #stopRunOnWorkers has a 120-second deadline and waits 100 ms only after acknowledgment. When the abort transport rejects immediately and both workflow-store queries reject, the caught errors allow another iteration with no backoff. A shutdown-aware lifecycle / bounded error backoff should address the busy loop without treating a genuine transient storage outage as a confirmed canceled run.

This reproduction establishes the single-process shutdown bug. It does not establish that any particular patch is safe for cross-process cancellation.
