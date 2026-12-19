# Multithreaded Task Scheduler

A Linux C++17 task scheduler built directly on **POSIX threads**, with fine-grained locking, work stealing and dependency-aware submission. The repo also includes a benchmark/validation suite and a command-line tool that recommends which of your tasks to complete first based on urgency.

## Highlights

- **POSIX threads:** a fixed pool of 7 worker threads created with `pthread_create`, synchronized with `pthread_mutex_t` and `pthread_cond_t` (wrapped in small RAII classes).
- **Fine-grained locking:** each worker owns a shard with its own ready queue, mutex and condition variable, so producers and workers rarely contend on the same lock. Each task also has its own lock guarding its dependency list.
- **Work stealing:** idle workers take tasks from other shards using `pthread_mutex_trylock`, so they never block on a busy queue. New tasks go to an idle worker's queue when one is available.
- **Dependency-aware (DAG) scheduling:** a task runs only after all of its prerequisite tasks have finished.
- **Error handling:** task exceptions are captured and rethrown from the task's handle, and dependent tasks are still released after a failure.
- **Clean shutdown:** `shutdown()` (also called by the destructor) drains outstanding work, then stops and joins every worker.

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

This builds two programs:

| Program | Source | Purpose |
|---|---|---|
| `task_scheduler` | `src/main.cpp` | Urgency-based task prioritizer CLI |
| `scheduler_bench` | `bench/benchmark.cpp` | Benchmarks and correctness checks |

## Benchmark and validation

```bash
./build/scheduler_bench
```

The benchmark runs three groups of tests:

1. **Validation:**
   - a diamond DAG runs in dependency order
   - exceptions propagate to the caller and dependents are still released
   - a 500-task dependency chain completes in order
   - `enqueueBatch(7500)` completes every task
2. **Throughput:** 7,500 CPU-bound tasks on a single thread vs the 7-worker pool. It reports the time, tasks per second and the speed-up.
3. **Synchronization latency:** 8 producer threads submit 8,000 requests at once. It compares a coarse single-lock scheduler (the previous design) with the sharded design, reports average and 99th-percentile submit-to-start latency, and checks that every request ran exactly once.

Results depend heavily on how many CPU cores the machine has. The speed-up is capped by the core count, and the benefit of fine-grained locking only shows when many cores compete for the same lock.

## Scheduler API

```cpp
#include "task_scheduler.hpp"

scheduler::TaskScheduler pool;            // 7 workers by default
auto load  = pool.submit([] { /* load data */ });
auto left  = pool.submit([] { /* process left side */ },  {load});
auto right = pool.submit([] { /* process right side */ }, {load});
auto merge = pool.submit([] { /* combine results */ },    {left, right});
merge.get();                              // rethrows if the task threw
```

- `TaskScheduler(numWorkers = 7)` creates the worker pool.
- `submit(callable, dependencies)` returns a `TaskHandle` with `wait()` and `get()`. Dependencies must be handles from the same scheduler.
- `waitUntilComplete()` blocks until all submitted work, including released dependents, has finished.
- `completedTasks()` returns the number of tasks finished so far.
- `shutdown()` drains outstanding work and joins the worker threads. It is also called by the destructor.
- `enqueue(Task)` and `enqueueBatch(count)` are kept for the original delay-based example.

## Task prioritizer CLI

```bash
./build/task_scheduler
```

Enter the number of tasks, then each task's name and urgency from 1 (least urgent) to 5 (most urgent). The program recommends the highest-urgency task and prints the full priority order. Tasks with the same urgency keep their original input order.

```
How many tasks do you want to prioritize? 3
Task 1 name: Finish report
Urgency for "Finish report" (1-5, 5 = most urgent): 3
Task 2 name: Submit application
Urgency for "Submit application" (1-5, 5 = most urgent): 5
Task 3 name: Buy groceries
Urgency for "Buy groceries" (1-5, 5 = most urgent): 2

Recommended task to complete first: Submit application (urgency 5/5)
```

## Project layout

```
include/task_scheduler.hpp   scheduler library (header-only)
src/main.cpp                 task prioritizer CLI
bench/benchmark.cpp          benchmarks and validation
CMakeLists.txt
```
