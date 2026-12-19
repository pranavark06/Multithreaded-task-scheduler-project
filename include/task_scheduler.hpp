#pragma once

// Multithreaded task scheduler built directly on POSIX threads.
//
// Design:
//   * A fixed pool of worker threads (default 7) created with pthread_create.
//   * Fine-grained locking: every worker owns a shard (its own ready queue,
//     pthread mutex and pthread condition variable). Submitters spread tasks
//     round-robin across shards, so producers and workers rarely contend on
//     the same lock. Idle workers steal from other shards with
//     pthread_mutex_trylock, so a busy shard never blocks the others.
//   * Dependency-aware submission: a task can list prerequisite tasks and
//     only becomes runnable after every one of them has finished (DAG).
//   * Results and exceptions are returned through std::shared_future.

#include <pthread.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <ctime>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace scheduler {

// ---------------------------------------------------------------------------
// Thin RAII wrappers around POSIX synchronization primitives.
// ---------------------------------------------------------------------------
class Mutex {
public:
    Mutex() { pthread_mutex_init(&mutex_, nullptr); }
    ~Mutex() { pthread_mutex_destroy(&mutex_); }
    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

    void lock() { pthread_mutex_lock(&mutex_); }
    void unlock() { pthread_mutex_unlock(&mutex_); }
    bool tryLock() { return pthread_mutex_trylock(&mutex_) == 0; }
    pthread_mutex_t* native() { return &mutex_; }

private:
    pthread_mutex_t mutex_;
};

class LockGuard {
public:
    explicit LockGuard(Mutex& mutex) : mutex_(mutex) { mutex_.lock(); }
    ~LockGuard() { mutex_.unlock(); }
    LockGuard(const LockGuard&) = delete;
    LockGuard& operator=(const LockGuard&) = delete;

private:
    Mutex& mutex_;
};

class CondVar {
public:
    CondVar() {
        pthread_condattr_t attr;
        pthread_condattr_init(&attr);
        pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
        pthread_cond_init(&cond_, &attr);
        pthread_condattr_destroy(&attr);
    }
    ~CondVar() { pthread_cond_destroy(&cond_); }
    CondVar(const CondVar&) = delete;
    CondVar& operator=(const CondVar&) = delete;

    void wait(Mutex& mutex) { pthread_cond_wait(&cond_, mutex.native()); }

    // Waits at most `micros` microseconds (caller must hold `mutex`).
    void waitFor(Mutex& mutex, long micros) {
        timespec deadline;
        clock_gettime(CLOCK_MONOTONIC, &deadline);
        deadline.tv_nsec += micros * 1000L;
        deadline.tv_sec += deadline.tv_nsec / 1000000000L;
        deadline.tv_nsec %= 1000000000L;
        pthread_cond_timedwait(&cond_, mutex.native(), &deadline);
    }

    void signal() { pthread_cond_signal(&cond_); }
    void broadcast() { pthread_cond_broadcast(&cond_); }

private:
    pthread_cond_t cond_;
};

// ---------------------------------------------------------------------------
// Compatibility types for the original delay-based example.
// ---------------------------------------------------------------------------
struct TaskState {
    std::atomic<bool> started{false};
    std::atomic<bool> completed{false};
};

struct Task {
    std::size_t id = 0;
    std::chrono::microseconds delay{0};
    std::shared_ptr<TaskState> state = std::make_shared<TaskState>();
};

namespace detail {
struct SchedulerToken {};

struct TaskNode {
    TaskNode(std::function<void()> fn, const std::shared_ptr<SchedulerToken>& scheduler)
        : function(std::move(fn)), owner(scheduler), result(promise.get_future().share()) {}

    std::function<void()> function;
    std::weak_ptr<SchedulerToken> owner;
    std::promise<void> promise;
    std::shared_future<void> result;

    // Per-task lock: guards only this task's dependents list and flag, so
    // finishing one task never blocks work on unrelated tasks.
    Mutex mutex;
    std::vector<std::shared_ptr<TaskNode>> dependents;
    bool completed = false;

    // Starts at 1 as a "registration guard" so the task cannot be released
    // while its dependencies are still being attached in submit().
    std::atomic<std::size_t> dependenciesRemaining{1};
};

// One shard per worker, aligned to a cache line to avoid false sharing.
struct alignas(64) Shard {
    Mutex mutex;
    CondVar workAvailable;
    std::deque<std::shared_ptr<TaskNode>> queue;
    std::atomic<bool> sleeping{false}; // owner is parked in waitFor()
};
} // namespace detail

// A copyable handle to a scheduled task. get() rethrows the task's exception;
// dependent tasks are still released after a failure.
class TaskHandle {
public:
    TaskHandle() = default;

    bool valid() const noexcept { return static_cast<bool>(node_); }
    void wait() const { result_.wait(); }
    void get() const { result_.get(); }

private:
    friend class TaskScheduler;
    explicit TaskHandle(std::shared_ptr<detail::TaskNode> node)
        : node_(std::move(node)), result_(node_->result) {}

    std::shared_ptr<detail::TaskNode> node_;
    std::shared_future<void> result_;
};

class TaskScheduler {
public:
    static constexpr std::size_t kNumWorkers = 7;
    static constexpr long kIdleWaitMicros = 200;

    explicit TaskScheduler(std::size_t numWorkers = kNumWorkers)
        : token_(std::make_shared<detail::SchedulerToken>()) {
        if (numWorkers == 0) {
            throw std::invalid_argument("scheduler needs at least one worker");
        }
        for (std::size_t i = 0; i < numWorkers; ++i) {
            shards_.push_back(std::make_unique<detail::Shard>());
        }
        args_.resize(numWorkers);
        threads_.resize(numWorkers);
        for (std::size_t i = 0; i < numWorkers; ++i) {
            args_[i] = WorkerArg{this, i};
            const int rc = pthread_create(&threads_[i], nullptr, &TaskScheduler::threadEntry, &args_[i]);
            if (rc != 0) {
                stopping_.store(true);
                for (std::size_t j = 0; j < i; ++j) {
                    shards_[j]->workAvailable.broadcast();
                    pthread_join(threads_[j], nullptr);
                }
                throw std::system_error(rc, std::generic_category(), "pthread_create failed");
            }
        }
    }

    TaskScheduler(const TaskScheduler&) = delete;
    TaskScheduler& operator=(const TaskScheduler&) = delete;

    ~TaskScheduler() { shutdown(); }

    std::size_t numWorkers() const noexcept { return threads_.size(); }

    TaskHandle submit(std::function<void()> function,
                      const std::vector<TaskHandle>& dependencies = {}) {
        if (!function) {
            throw std::invalid_argument("submitted task must be callable");
        }
        if (stopping_.load(std::memory_order_acquire)) {
            throw std::runtime_error("cannot submit work after scheduler shutdown");
        }
        for (const auto& dependency : dependencies) {
            if (!dependency.node_) {
                throw std::invalid_argument("dependency handle is empty");
            }
            if (dependency.node_->owner.lock() != token_) {
                throw std::invalid_argument("dependency belongs to another scheduler");
            }
        }

        auto node = std::make_shared<detail::TaskNode>(std::move(function), token_);
        outstanding_.fetch_add(1, std::memory_order_acq_rel);

        // Attach to each unfinished dependency, locking only that one task.
        for (const auto& dependency : dependencies) {
            LockGuard guard(dependency.node_->mutex);
            if (!dependency.node_->completed) {
                node->dependenciesRemaining.fetch_add(1, std::memory_order_relaxed);
                dependency.node_->dependents.push_back(node);
            }
        }

        // Drop the registration guard; if nothing is pending, it is ready now.
        if (node->dependenciesRemaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            pushReady(node);
        }
        return TaskHandle(std::move(node));
    }

    // Compatibility helper for the original delay-based example.
    void enqueue(Task task) {
        const auto state = task.state;
        const auto delay = task.delay;
        submit([state, delay] {
            state->started.store(true);
            std::this_thread::sleep_for(delay);
            state->completed.store(true);
        });
    }

    void enqueueBatch(std::size_t count) {
        for (std::size_t i = 0; i < count; ++i) {
            Task task;
            task.id = i;
            task.delay = std::chrono::microseconds(250 + (i % 60) * 10);
            enqueue(std::move(task));
        }
    }

    // Blocks until every submitted task (including released dependents) is done.
    void waitUntilComplete() {
        idleMutex_.lock();
        while (outstanding_.load(std::memory_order_acquire) != 0) {
            idleCv_.wait(idleMutex_);
        }
        idleMutex_.unlock();
    }

    std::size_t completedTasks() const { return completedTasks_.load(); }

    // Drains outstanding work, then stops and joins every worker thread.
    void shutdown() {
        if (joined_) {
            return;
        }
        waitUntilComplete();
        stopping_.store(true, std::memory_order_release);
        for (auto& shard : shards_) {
            { LockGuard guard(shard->mutex); }
            shard->workAvailable.broadcast();
        }
        for (auto& thread : threads_) {
            pthread_join(thread, nullptr);
        }
        joined_ = true;
    }

private:
    struct WorkerArg {
        TaskScheduler* self = nullptr;
        std::size_t index = 0;
    };

    static void* threadEntry(void* raw) {
        auto* arg = static_cast<WorkerArg*>(raw);
        arg->self->workerLoop(arg->index);
        return nullptr;
    }

    void pushReady(std::shared_ptr<detail::TaskNode> node) {
        // Prefer the queue of a worker that is idle right now; otherwise spread
        // round-robin so no single queue becomes a hotspot.
        const std::size_t n = shards_.size();
        const std::size_t start = nextShard_.fetch_add(1, std::memory_order_relaxed) % n;
        std::size_t index = start;
        for (std::size_t k = 0; k < n; ++k) {
            const std::size_t candidate = (start + k) % n;
            if (shards_[candidate]->sleeping.load(std::memory_order_acquire)) {
                index = candidate;
                break;
            }
        }
        detail::Shard& shard = *shards_[index];
        {
            LockGuard guard(shard.mutex);
            shard.queue.push_back(std::move(node));
        }
        wakeIdleWorker(index);
    }

    // Wake a parked worker, preferring the shard's owner. If the owner is busy,
    // an idle worker is woken instead and will steal the task, so a task never
    // waits behind a long-running one while other workers sleep.
    void wakeIdleWorker(std::size_t preferred) {
        const std::size_t n = shards_.size();
        for (std::size_t k = 0; k < n; ++k) {
            detail::Shard& shard = *shards_[(preferred + k) % n];
            if (shard.sleeping.load(std::memory_order_acquire)) {
                // Briefly take the lock so the signal can't slip in between the
                // worker setting `sleeping` and actually entering the wait.
                { LockGuard guard(shard.mutex); }
                shard.workAvailable.signal();
                return;
            }
        }
    }

    std::shared_ptr<detail::TaskNode> popLocal(std::size_t self) {
        detail::Shard& shard = *shards_[self];
        LockGuard guard(shard.mutex);
        if (shard.queue.empty()) {
            return nullptr;
        }
        auto node = std::move(shard.queue.front());
        shard.queue.pop_front();
        return node;
    }

    // Work stealing: take from the back of another shard, never blocking on it.
    std::shared_ptr<detail::TaskNode> steal(std::size_t self) {
        const std::size_t n = shards_.size();
        for (std::size_t k = 1; k < n; ++k) {
            detail::Shard& victim = *shards_[(self + k) % n];
            if (!victim.mutex.tryLock()) {
                continue;
            }
            std::shared_ptr<detail::TaskNode> node;
            if (!victim.queue.empty()) {
                node = std::move(victim.queue.back());
                victim.queue.pop_back();
            }
            victim.mutex.unlock();
            if (node) {
                return node;
            }
        }
        return nullptr;
    }

    void workerLoop(std::size_t self) {
        while (true) {
            auto node = popLocal(self);
            if (!node) {
                node = steal(self);
            }
            if (node) {
                run(node);
                continue;
            }
            if (stopping_.load(std::memory_order_acquire)) {
                return; // shutdown() already drained all work
            }
            detail::Shard& shard = *shards_[self];
            shard.mutex.lock();
            if (shard.queue.empty() && !stopping_.load(std::memory_order_acquire)) {
                // Timed wait is a safety net: an idle worker periodically
                // retries stealing even if a wake-up was missed.
                shard.sleeping.store(true, std::memory_order_release);
                shard.workAvailable.waitFor(shard.mutex, kIdleWaitMicros);
                shard.sleeping.store(false, std::memory_order_release);
            }
            shard.mutex.unlock();
        }
    }

    void run(const std::shared_ptr<detail::TaskNode>& node) {
        std::exception_ptr failure;
        try {
            node->function();
        } catch (...) {
            failure = std::current_exception();
        }
        node->function = nullptr; // release captured state early

        // Fulfil the handle before publishing completion to dependents.
        if (failure) {
            node->promise.set_exception(failure);
        } else {
            node->promise.set_value();
        }

        std::vector<std::shared_ptr<detail::TaskNode>> released;
        {
            LockGuard guard(node->mutex);
            node->completed = true;
            released.swap(node->dependents);
        }
        for (auto& dependent : released) {
            if (dependent->dependenciesRemaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                pushReady(std::move(dependent));
            }
        }

        completedTasks_.fetch_add(1, std::memory_order_relaxed);
        // Dependents were queued above, so the count can't hit zero early.
        if (outstanding_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            LockGuard guard(idleMutex_);
            idleCv_.broadcast();
        }
    }

    const std::shared_ptr<detail::SchedulerToken> token_;
    std::vector<std::unique_ptr<detail::Shard>> shards_;
    std::vector<WorkerArg> args_;
    std::vector<pthread_t> threads_;

    std::atomic<std::size_t> nextShard_{0};
    std::atomic<std::size_t> outstanding_{0};
    std::atomic<std::size_t> completedTasks_{0};
    std::atomic<bool> stopping_{false};
    bool joined_ = false;

    Mutex idleMutex_;
    CondVar idleCv_;
};

} // namespace scheduler
