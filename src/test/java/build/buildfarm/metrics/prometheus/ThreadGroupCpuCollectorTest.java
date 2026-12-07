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

package build.buildfarm.metrics.prometheus;

import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;

import io.prometheus.client.Collector.MetricFamilySamples;
import io.prometheus.client.Collector.MetricFamilySamples.Sample;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ThreadGroupCpuCollectorTest {
  private static final String GROUP = "thread-group-cpu-test-worker";

  @Test
  public void groupStripsTrailingNumbers() {
    assertThat(ThreadGroupCpuCollector.group("grpc-default-executor-12"))
        .isEqualTo("grpc-default-executor");
    assertThat(ThreadGroupCpuCollector.group("grpc-nio-worker-ELG-3-1"))
        .isEqualTo("grpc-nio-worker-ELG");
    assertThat(ThreadGroupCpuCollector.group("ForkJoinPool-1-worker-7"))
        .isEqualTo("ForkJoinPool-1-worker");
    assertThat(ThreadGroupCpuCollector.group("C2 CompilerThread0")).isEqualTo("C2 CompilerThread");
    assertThat(ThreadGroupCpuCollector.group("ZWorkerYoung#3")).isEqualTo("ZWorkerYoung");
    assertThat(ThreadGroupCpuCollector.group("main")).isEqualTo("main");
    assertThat(ThreadGroupCpuCollector.group("42")).isEqualTo("42");
  }

  private static double sample(List<MetricFamilySamples> families, String name, String group) {
    for (MetricFamilySamples family : families) {
      for (Sample sample : family.samples) {
        if (sample.name.equals(name) && sample.labelValues.equals(List.of(group))) {
          return sample.value;
        }
      }
    }
    return -1;
  }

  @Test
  public void keepsCpuOfThreadsThatExit() throws Exception {
    ThreadGroupCpuCollector collector = new ThreadGroupCpuCollector();
    CountDownLatch busyDone = new CountDownLatch(1);
    CountDownLatch exit = new CountDownLatch(1);
    Thread thread =
        new Thread(
            () -> {
              long end = System.nanoTime() + 200_000_000L;
              long spin = 0;
              while (System.nanoTime() < end) {
                spin++;
              }
              busyDone.countDown();
              try {
                exit.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              if (spin == 42) {
                System.out.println("unlikely");
              }
            },
            GROUP + "-1");
    thread.start();
    assertThat(busyDone.await(10, SECONDS)).isTrue();

    List<MetricFamilySamples> whileAlive = collector.collect();
    assertThat(sample(whileAlive, "jvm_thread_group_threads", GROUP)).isEqualTo(1);
    double cpuWhileAlive = sample(whileAlive, "jvm_thread_group_cpu_seconds_total", GROUP);
    assertThat(cpuWhileAlive).isAtLeast(0.1);

    exit.countDown();
    thread.join();
    List<MetricFamilySamples> afterExit = collector.collect();
    assertThat(sample(afterExit, "jvm_thread_group_threads", GROUP)).isEqualTo(-1);
    assertThat(sample(afterExit, "jvm_thread_group_cpu_seconds_total", GROUP))
        .isAtLeast(cpuWhileAlive);
  }
}
