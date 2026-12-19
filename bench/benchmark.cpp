// Benchmark + validation for the scheduler.
//
//   1. Throughput: CPU-bound tasks on 1 thread vs the 7-worker pool.
//   2. Sync latency: submit-to-start latency with many producer threads
//      submitting at once, comparing the old coarse design (one global lock)
//      with the fine-grained sharded design.
//   3. Validation: every task runs exactly once, DAG order is respected,
//      and exceptions propagate.
//
// Build: cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build
// Run:   ./build/scheduler_bench

#include "task_scheduler.hpp"

#include <pthread.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <functional>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

using scheduler::CondVar;
using scheduler::LockGuard;
using scheduler::Mutex;
using scheduler::TaskHandle;
using scheduler::TaskScheduler;
using Clock = std::chrono::steady_clock;

namespace {

constexpr std::size_t kWorkers = TaskScheduler::kNumWorkers;
constexpr std::size_t kThroughputTasks = 7500;
constexpr std::size_t kProducers = 8;
constexpr std::size_t kTasksPerProducer = 1000; // 8,000 concurrent requests
constexpr int kRepeats = 5;

// ---------------------------------------------------------------------------
// Baseline: the previous design. One global pthread mutex guards a single
// queue, and every worker and producer contends on it.
// ---------------------------------------------------------------------------
class CoarseScheduler {
public:
    explicit CoarseScheduler(std::size_t workers) : threads_(workers) {
        for (auto& t : threads_) {
            pthread_create(&t, nullptr, &CoarseScheduler::entry, this);
        }
    }
    ~CoarseScheduler() { shutdown(); }

    void submit(std::function<void()> fn) {
        {
            LockGuard guard(mutex_);
            queue_.push_back(std::move(fn));
            ++outstanding_;
        }
        workAvailable_.signal();
    }

    void waitUntilComplete() {
        mutex_.lock();
        while (outstanding_ != 0) {
            idle_.wait(mutex_);
        }
        mutex_.unlock();
    }

    void shutdown() {
        if (joined_) return;
        waitUntilComplete();
        {
            LockGuard guard(mutex_);
            stopping_ = true;
        }
        workAvailable_.broadcast();
        for (auto& t : threads_) pthread_join(t, nullptr);
        joined_ = true;
    }

private:
    static void* entry(void* self) {
        static_cast<CoarseScheduler*>(self)->loop();
        return nullptr;
    }

    void loop() {
        while (true) {
            mutex_.lock();
            while (queue_.empty() && !stopping_) workAvailable_.wait(mutex_);
            if (queue_.empty()) {
                mutex_.unlock();
                return;
            }
            auto fn = std::move(queue_.front());
            queue_.pop_front();
            mutex_.unlock();

            fn();

            mutex_.lock();
            if (--outstanding_ == 0) idle_.broadcast();
            mutex_.unlock();
        }
    }

    std::vector<pthread_t> threads_;
    Mutex mutex_;
    CondVar workAvailable_;
    CondVar idle_;
    std::deque<std::function<void()>> queue_;
    std::size_t outstanding_ = 0;
    bool stopping_ = false;
    bool joined_ = false;
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
std::int64_t nowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               Clock::now().time_since_epoch())
        .count();
}

// Deterministic CPU work (~tens of microseconds) the compiler can't remove.
// noinline keeps the single-thread baseline honest: otherwise the compiler
// interleaves several tasks in one loop, which a real task queue can't do.
__attribute__((noinline)) std::uint64_t cpuWork(std::uint64_t seed) {
    std::uint64_t x = seed + 0x9E3779B97F4A7C15ULL;
    for (int i = 0; i < 20000; ++i) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
    }
    return x;
}

template <typename F>
double timeMs(F&& f) {
    const auto start = Clock::now();
    f();
    return std::chrono::duration<double, std::milli>(Clock::now() - start).count();
}

double median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

struct ProducerArg {
    std::function<void(std::size_t)>* body;
    std::size_t index;
};

void* producerEntry(void* raw) {
    auto* arg = static_cast<ProducerArg*>(raw);
    (*arg->body)(arg->index);
    return nullptr;
}

// Runs `body(i)` on `n` POSIX threads at once.
void runProducers(std::size_t n, std::function<void(std::size_t)> body) {
    std::vector<pthread_t> threads(n);
    std::vector<ProducerArg> args(n);
    for (std::size_t i = 0; i < n; ++i) {
        args[i] = ProducerArg{&body, i};
        pthread_create(&threads[i], nullptr, &producerEntry, &args[i]);
    }
    for (auto& t : threads) pthread_join(t, nullptr);
}

void check(bool ok, const char* what) {
    if (!ok) {
        std::fprintf(stderr, "VALIDATION FAILED: %s\n", what);
        std::exit(1);
    }
    std::printf("  [ok] %s\n", what);
}

// ---------------------------------------------------------------------------
// 1. Throughput
// ---------------------------------------------------------------------------
void benchThroughput() {
    std::printf("\n== Throughput: %zu CPU-bound tasks ==\n", kThroughputTasks);
    std::vector<std::uint64_t> results(kThroughputTasks);

    std::vector<double> single, pool;
    for (int r = 0; r < kRepeats; ++r) {
        single.push_back(timeMs([&] {
            for (std::size_t i = 0; i < kThroughputTasks; ++i) results[i] = cpuWork(i);
        }));
        pool.push_back(timeMs([&] {
            TaskScheduler s(kWorkers);
            for (std::size_t i = 0; i < kThroughputTasks; ++i) {
                s.submit([&results, i] { results[i] = cpuWork(i); });
            }
            s.waitUntilComplete();
        }));
    }
    const double singleMs = median(single);
    const double poolMs = median(pool);
    const double singleTput = kThroughputTasks / (singleMs / 1000.0);
    const double poolTput = kThroughputTasks / (poolMs / 1000.0);

    std::printf("  single thread : %8.1f ms  (%9.0f tasks/s)\n", singleMs, singleTput);
    std::printf("  %zu workers     : %8.1f ms  (%9.0f tasks/s)\n", kWorkers, poolMs, poolTput);
    std::printf("  throughput gain: %+.0f%%  (%.2fx)\n",
                (poolTput / singleTput - 1.0) * 100.0, poolTput / singleTput);
    std::printf("  (gain is capped by physical cores: this machine has %u)\n",
                std::thread::hardware_concurrency());
}

// ---------------------------------------------------------------------------
// 2. Synchronization latency under concurrent submission
// ---------------------------------------------------------------------------
struct LatencyStats {
    double meanUs;
    double p99Us;
    double totalMs;
};

LatencyStats summarize(const std::vector<std::int64_t>& submit,
                       const std::vector<std::int64_t>& start, double totalMs) {
    std::vector<double> lat(submit.size());
    for (std::size_t i = 0; i < lat.size(); ++i) lat[i] = (start[i] - submit[i]) / 1000.0;
    const double mean = std::accumulate(lat.begin(), lat.end(), 0.0) / lat.size();
    std::sort(lat.begin(), lat.end());
    return {mean, lat[static_cast<std::size_t>(lat.size() * 0.99)], totalMs};
}

template <typename Scheduler>
LatencyStats latencyRun(std::vector<std::atomic<int>>& runCount) {
    const std::size_t total = kProducers * kTasksPerProducer;
    std::vector<std::int64_t> submitNs(total), startNs(total);
    for (auto& c : runCount) c.store(0);

    Scheduler s(kWorkers);
    const double ms = timeMs([&] {
        runProducers(kProducers, [&](std::size_t p) {
            for (std::size_t k = 0; k < kTasksPerProducer; ++k) {
                const std::size_t id = p * kTasksPerProducer + k;
                submitNs[id] = nowNs();
                s.submit([&, id] {
                    startNs[id] = nowNs();
                    // Tiny task, so latency reflects queue/lock overhead
                    // rather than time spent waiting behind long tasks.
                    runCount[id].fetch_add(1, std::memory_order_relaxed);
                });
            }
        });
        s.waitUntilComplete();
    });
    return summarize(submitNs, startNs, ms);
}

bool allRanOnce(const std::vector<std::atomic<int>>& runCount) {
    return std::all_of(runCount.begin(), runCount.end(),
                       [](const std::atomic<int>& c) { return c.load() == 1; });
}

void benchLatency() {
    const std::size_t total = kProducers * kTasksPerProducer;
    std::printf("\n== Sync latency: %zu producer threads, %zu concurrent requests ==\n",
                kProducers, total);
    std::vector<std::atomic<int>> runCount(total);

    std::vector<double> coarseMean, coarseP99, fineMean, fineP99;
    bool coarseOk = true, fineOk = true;
    for (int r = 0; r < kRepeats; ++r) {
        auto c = latencyRun<CoarseScheduler>(runCount);
        coarseOk = coarseOk && allRanOnce(runCount);
        auto f = latencyRun<TaskScheduler>(runCount);
        fineOk = fineOk && allRanOnce(runCount);
        coarseMean.push_back(c.meanUs);
        coarseP99.push_back(c.p99Us);
        fineMean.push_back(f.meanUs);
        fineP99.push_back(f.p99Us);
    }
    const double cm = median(coarseMean), cp = median(coarseP99);
    const double fm = median(fineMean), fp = median(fineP99);
    std::printf("  coarse (1 global lock) : mean %9.1f us   p99 %9.1f us\n", cm, cp);
    std::printf("  fine-grained (sharded) : mean %9.1f us   p99 %9.1f us\n", fm, fp);
    std::printf("  mean latency reduction : %.0f%%\n", (1.0 - fm / cm) * 100.0);
    std::printf("  p99 latency reduction  : %.0f%%\n", (1.0 - fp / cp) * 100.0);
    check(coarseOk, "coarse: every request ran exactly once");
    check(fineOk, "fine-grained: every request ran exactly once");
}

// ---------------------------------------------------------------------------
// 3. Correctness checks
// ---------------------------------------------------------------------------
void validate() {
    std::printf("\n== Validation ==\n");
    TaskScheduler s(kWorkers);

    // Diamond DAG: A -> (B, C) -> D
    std::atomic<int> step{0};
    int a = -1, b = -1, c = -1, d = -1;
    auto ha = s.submit([&] { a = step++; });
    auto hb = s.submit([&] { b = step++; }, {ha});
    auto hc = s.submit([&] { c = step++; }, {ha});
    auto hd = s.submit([&] { d = step++; }, {hb, hc});
    hd.get();
    check(a < b && a < c && b < d && c < d, "DAG dependencies run in order");

    // Exceptions reach the caller; dependents still run.
    auto bad = s.submit([] { throw std::runtime_error("boom"); });
    bool after = false;
    auto dependent = s.submit([&] { after = true; }, {bad});
    bool caught = false;
    try {
        bad.get();
    } catch (const std::runtime_error&) {
        caught = true;
    }
    dependent.get();
    check(caught && after, "exceptions propagate and dependents are released");

    // Long dependency chain across workers.
    std::vector<int> order;
    TaskHandle prev;
    for (int i = 0; i < 500; ++i) {
        prev = prev.valid() ? s.submit([&order, i] { order.push_back(i); }, {prev})
                            : s.submit([&order, i] { order.push_back(i); });
    }
    s.waitUntilComplete();
    bool inOrder = order.size() == 500;
    for (int i = 0; inOrder && i < 500; ++i) inOrder = order[i] == i;
    check(inOrder, "500-task dependency chain completes in order");

    // Original delay-based batch API.
    TaskScheduler batch(kWorkers);
    batch.enqueueBatch(kThroughputTasks);
    batch.waitUntilComplete();
    check(batch.completedTasks() == kThroughputTasks, "enqueueBatch(7500) completes every task");
}

} // namespace

int main() {
    std::printf("Scheduler benchmark: %zu POSIX worker threads, %u hardware threads\n",
                kWorkers, std::thread::hardware_concurrency());
    validate();
    benchThroughput();
    benchLatency();
    return 0;
}
