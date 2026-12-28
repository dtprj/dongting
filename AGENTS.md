## Build and Test

- Before running compile/package/test commands or writing tests, see `build-and-test` skill for details.
- If `IntelliJ-IDEA` MCP is available, prioritize using the tools it provides. Usage skill: `idea-mcp`
  - Use the `build_project`/`get_file_problems` tools report issues

## Project Overview
- build with JDK 17+ (client targets Java 8, server Java 11)
- **High-performance, zero-dependency** raft/kv/mq engine
- **Fiber-based concurrency** framework (coroutines)
- **Project name**: Always use "dongting" (English), never Chinese name
- **Quality Standard**: Code as a top-tier expert; prioritize performance and strive for excellence

### Module Structure
- **client**: Java 8 compatible, has module-info.java, multiple compile profiles
- **client-ex**: Development only, copied into client module during package
- **server**: Java 11+, depends on client
- **test-support**: Shared test utilities, Java 17+
- **dist**: Java 11+, packaging and scripts only
- **it-test**: Integration tests

## Architecture

### Performance
- Always prioritize performance
- Use object pools (e.g., `Buffers`)
- Minimize allocations in hot paths
- Use direct buffers for I/O
- Profile with performance constants in `PerfConsts` (the perf ops never throw exception like logger)

### Zero Dependency Principle
- Main code implements custom protobuf encoding/decoding
- Protobuf files in test directories, generated protobuf code used only in tests
- No external dependencies in production code

### ID Constraints
- Both **groupId** and **nodeId** must be positive integers (> 0). Zero and negative values are rejected.
- dtmq **queueId** is 1-based (> 0, zero is reserved); the **seq** inside a queue is 0-based, starting at 0.

### Fiber/Coroutines
- Each raft group runs in a fiber group (single-threaded)
- FiberFrame's doFinally method guarantees execution just like a Java finally block. Similar to Java daemon threads, when a fiber group is shut down, daemon fibers may stop at any suspension point, in which case doFinally will not execute.
- Since fiber groups in this project are dynamically created and destroyed, a fiber group shutdown does not mean the process is shutting down. Therefore, daemon fibers must not hold any resources that need to be returned or cleaned up (e.g., objects borrowed from ByteBufferPool, QueueFile counters), because cleanup cannot be guaranteed.
- Group exit waits for futures with registered callbacks (see `FiberFuture.registerCallback()` javadoc); such futures must have a completion path during shutdown, or group exit hangs.
- See com.github.dtprj.dongting.fiber package for more details

### Class Inheritance Pattern
For encapsulation purposes, some classes have a single implementation:
- `DtChannel` → `DtChannelImpl`
- `RaftGroupConfig` → `RaftGroupConfigEx`
- `RaftNode` → `RaftNodeEx`
- `RaftGroup` → `RaftGroupImpl`
- `RaftStatus` → `RaftStatusImpl`

**Rule**: When you have a parent class instance but need child class methods, cast directly to the child class—this is safe and intentional.

### Error Handling
- Use `BugLog` for unexpected internal errors (safer than assert): `BugLog.log(exception)`
- Events that are expected to happen must never be logged to BugLog. If a BugLog entry appears, either eliminate the bug or change it to log.error
- Search logs with `grep BugLog` to find unexpected issues
- Fiber errors: `Fiber.fatal()` for unrecoverable errors

## Testing

### Testing principle
- Do not over-test
- Unit tests should finish quickly; running all unit tests currently takes about 20 seconds, and should stay within 25 seconds as tests are added
- Unit tests currently include some end-to-end white-box integration tests that cover only the main paths; keep these fast by tuning parameters and shortening wait times
- Integration tests in `it-test` run the real distribution (separate JVMs, real network/disk/clients); they are white-box, cover main paths with production settings (don't shorten timeouts), and assert Raft state, routing, persisted and business data. All automatic ITs, including cleanup, finish within 180s (target 120-150s)
- Tests not run every time go in the `disabled` package with `@ManualIT` (`-DmanualIT=true`)
- After major code changes, check whether any unit tests can be updated or deleted.
- Rare timing cases do not need unit test coverage; write a temporary test during development (class name starting with TempTest) and delete it before committing.

### Testing codes
- Use `Tick.tick(millis)` to scale timeouts based on `-Dtick=N`
- Use `WaitUtil.waitUtil()` for polling conditions
- In unit tests, do not sleep longer than `Thread.sleep(tick(5))` unless necessary

## Coding Conventions

### some tips
- If the ByteBuffer is external (not allocated/wrapped within the current class), always include `arrayOffset()` in index calculations — it may have been sliced.
- System.nanoTime() may not return positive values, so the difference should be used for comparison

### Comments
- Do not add comments unless necessary; leave a single line only at key points
- Comments should only point out the key points and direction; details can be seen in the code, so there is no need to write at length
- When modifying existing comments, do not pile on more text; consider simplifying

### Field Access Pattern
- Internal usage: Access public/package-private fields directly
- External API: Use getter/setter methods when additional logic is needed

### git
- git push is forbidden
- Do not commit without user's permission
- A git commit message is usually a single line — only a very complex commit may use a one-line summary plus 2-3 lines of detail
