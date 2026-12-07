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

import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;

import io.prometheus.client.CollectorRegistry;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class InstrumentedThreadPoolExecutorTest {
  private static double sample(String name, String pool) {
    Double value =
        CollectorRegistry.defaultRegistry.getSampleValue(
            name, new String[] {"pool"}, new String[] {pool});
    return value == null ? 0 : value;
  }

  @Test
  public void exportsQueueDepthActiveThreadsAndTaskTimings() throws Exception {
    String pool = "instrumented-test-pool";
    InstrumentedThreadPoolExecutor executor =
        new InstrumentedThreadPoolExecutor(pool, 1, Executors.defaultThreadFactory());
    try {
      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      CountDownLatch done = new CountDownLatch(3);
      executor.execute(
          () -> {
            started.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            done.countDown();
          });
      assertThat(started.await(10, SECONDS)).isTrue();
      // The only thread is busy, so these two wait in the queue.
      executor.execute(done::countDown);
      executor.execute(done::countDown);

      assertThat(sample("executor_pool_threads", pool)).isEqualTo(1);
      assertThat(sample("executor_active_threads", pool)).isEqualTo(1);
      assertThat(sample("executor_queue_size", pool)).isEqualTo(2);

      Thread.sleep(20); // make the queued tasks' wait measurable
      release.countDown();
      assertThat(done.await(10, SECONDS)).isTrue();
      executor.shutdown();
      assertThat(executor.awaitTermination(10, SECONDS)).isTrue();

      assertThat(sample("executor_queue_size", pool)).isEqualTo(0);
      assertThat(sample("executor_completed_tasks_total", pool)).isEqualTo(3);
      assertThat(sample("executor_task_queue_seconds_count", pool)).isEqualTo(3);
      assertThat(sample("executor_task_run_seconds_count", pool)).isEqualTo(3);
      // The two queued tasks each waited at least the 20ms sleep.
      assertThat(sample("executor_task_queue_seconds_sum", pool)).isAtLeast(0.04);
    } finally {
      executor.shutdownNow();
    }
  }
}
