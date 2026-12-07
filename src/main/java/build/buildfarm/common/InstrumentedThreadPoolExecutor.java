// Copyright 2026 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.common;

import static com.google.common.base.Preconditions.checkNotNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * A fixed-size {@link ThreadPoolExecutor} (same shape as {@code Executors.newFixedThreadPool}) that
 * exports Prometheus metrics labeled by pool name: queue depth, active threads, completed tasks,
 * and per-task queue wait and run time.
 *
 * <p>The gauges are callback children read at scrape time, keyed on the pool label alone. Creating
 * a second executor with the same pool name replaces the first one's gauge children; production
 * creates each named pool once per JVM, and tests that create several do not assert the gauges.
 */
public final class InstrumentedThreadPoolExecutor extends ThreadPoolExecutor {
  // 100us .. 30s: task run times are sub-millisecond when healthy, queue waits reach seconds under
  // backlog.
  private static final double[] SECONDS_BUCKETS = {
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
    30
  };

  private static final Gauge poolThreadsGauge =
      Gauge.build()
          .name("executor_pool_threads")
          .labelNames("pool")
          .help("Configured number of threads in the executor pool.")
          .register();
  private static final Gauge activeThreadsGauge =
      Gauge.build()
          .name("executor_active_threads")
          .labelNames("pool")
          .help("Approximate number of pool threads currently running a task.")
          .register();
  private static final Gauge queueSizeGauge =
      Gauge.build()
          .name("executor_queue_size")
          .labelNames("pool")
          .help("Tasks waiting in the executor queue for a free thread.")
          .register();
  private static final Counter completedTasksCounter =
      Counter.build()
          .name("executor_completed_tasks")
          .labelNames("pool")
          .help("Tasks the executor pool has finished running.")
          .register();
  private static final Histogram taskQueueSeconds =
      Histogram.build()
          .name("executor_task_queue_seconds")
          .labelNames("pool")
          .buckets(SECONDS_BUCKETS)
          .help("Time a task waited in the executor queue before a thread started running it.")
          .register();
  private static final Histogram taskRunSeconds =
      Histogram.build()
          .name("executor_task_run_seconds")
          .labelNames("pool")
          .buckets(SECONDS_BUCKETS)
          .help("Time a pool thread spent running a task.")
          .register();

  private final Counter.Child completedTasks;
  private final Histogram.Child queueSeconds;
  private final Histogram.Child runSeconds;

  public InstrumentedThreadPoolExecutor(String poolName, int nThreads, ThreadFactory threadFactory) {
    super(nThreads, nThreads, 0L, MILLISECONDS, new LinkedBlockingQueue<>(), threadFactory);
    completedTasks = completedTasksCounter.labels(poolName);
    queueSeconds = taskQueueSeconds.labels(poolName);
    runSeconds = taskRunSeconds.labels(poolName);
    poolThreadsGauge.labels(poolName).set(nThreads);
    activeThreadsGauge.setChild(
        new Gauge.Child() {
          @Override
          public double get() {
            return getActiveCount();
          }
        },
        poolName);
    queueSizeGauge.setChild(
        new Gauge.Child() {
          @Override
          public double get() {
            return getQueue().size();
          }
        },
        poolName);
  }

  @Override
  public void execute(Runnable command) {
    super.execute(new TimedRunnable(checkNotNull(command), System.nanoTime()));
  }

  private final class TimedRunnable implements Runnable {
    private final Runnable delegate;
    private final long enqueuedNanos;

    TimedRunnable(Runnable delegate, long enqueuedNanos) {
      this.delegate = delegate;
      this.enqueuedNanos = enqueuedNanos;
    }

    @Override
    public void run() {
      long startNanos = System.nanoTime();
      queueSeconds.observe((startNanos - enqueuedNanos) / 1e9);
      try {
        delegate.run();
      } finally {
        runSeconds.observe((System.nanoTime() - startNanos) / 1e9);
        completedTasks.inc();
      }
    }
  }
}
