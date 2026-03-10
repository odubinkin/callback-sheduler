# Java Concurrency Test Assignment: Callback Scheduler

This repository contains a **test assignment focused on Java Concurrency**.

## Assignment Text

Design and implement a callback scheduler that executes callbacks at a specified moment in time.

The scheduler must:
- provide an API to schedule a `Runnable` for execution at a target `Instant`;
- be safe for concurrent use from multiple threads;
- execute callbacks at (or shortly after) the requested time;
- support proper shutdown behavior and reject new tasks after shutdown starts;
- handle callback failures without breaking scheduler execution.

## Business Logic

The scheduler is called by passing a callback and the target execution time:

```java
CallbackScheduler scheduler = new CallbackSchedulerImpl();
scheduler.schedule(() -> System.out.println("Run task"), Instant.now().plusSeconds(1));
```

What it does:
- stores callbacks ordered by time;
- runs due callbacks in separate worker threads;
- limits concurrent execution by `maxThreads`;
- supports shutdown modes (`CANCEL_TASKS`, `FINISH_NOW`, `FINISH_INTIME`) to control pending tasks.

## Technical Note

This project **intentionally does not use** `ScheduledThreadPoolExecutor` and `ThreadPoolExecutor`.

Using those classes would reduce the task to creating and configuring standard Java thread pools, while the goal of this assignment is to demonstrate manual scheduling, synchronization, and lifecycle management logic.
