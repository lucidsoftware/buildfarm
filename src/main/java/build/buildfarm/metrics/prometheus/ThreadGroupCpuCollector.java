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

import io.prometheus.client.Collector;
import io.prometheus.client.CounterMetricFamily;
import io.prometheus.client.GaugeMetricFamily;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Exports CPU time and thread counts of the JVM's platform threads, grouped by thread name with
 * trailing numbers removed (grpc-default-executor-12 counts as grpc-default-executor), so the
 * thread pools using the CPU can be seen without top -H or thread dumps.
 *
 * <p>The CPU counter accumulates each live thread's CPU since the previous scrape, so a pool's
 * total keeps the CPU of threads that have since exited, except what they used after their last
 * scrape. Virtual threads are not platform threads: their CPU shows on their carriers,
 * ForkJoinPool-1-worker. GC and JIT threads are not Java threads and do not appear;
 * jvm_gc_collection_seconds covers GC.
 */
public final class ThreadGroupCpuCollector extends Collector {
  private static final Pattern TRAILING_NUMBERS = Pattern.compile("([-#_ ]?\\d+)+$");
  private static final int MAX_GROUPS = 200;
  private static final String OTHER = "other";

  private final com.sun.management.ThreadMXBean threads;
  private final Map<Long, String> groupByThread = new HashMap<>();
  private Map<Long, Long> lastCpuNanosByThread = new HashMap<>();
  private final Map<String, Long> cpuNanosByGroup = new HashMap<>();

  public ThreadGroupCpuCollector() {
    threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    if (threads.isThreadCpuTimeSupported() && !threads.isThreadCpuTimeEnabled()) {
      threads.setThreadCpuTimeEnabled(true);
    }
  }

  static String group(String threadName) {
    String group = TRAILING_NUMBERS.matcher(threadName).replaceFirst("");
    return group.isEmpty() ? threadName : group;
  }

  private String groupOf(long id, Map<Long, String> names) {
    String group = groupByThread.get(id);
    if (group == null) {
      String name = names.get(id);
      group = name == null ? OTHER : group(name);
      if (!cpuNanosByGroup.containsKey(group) && cpuNanosByGroup.size() >= MAX_GROUPS) {
        group = OTHER;
      }
      groupByThread.put(id, group);
    }
    return group;
  }

  @Override
  public synchronized List<MetricFamilySamples> collect() {
    long[] ids = threads.getAllThreadIds();
    long[] cpuNanos = threads.getThreadCpuTime(ids);

    // Only new threads need their names, so each scrape reads few ThreadInfos.
    List<Long> newIds = new ArrayList<>();
    for (long id : ids) {
      if (!groupByThread.containsKey(id)) {
        newIds.add(id);
      }
    }
    Map<Long, String> names = new HashMap<>();
    if (!newIds.isEmpty()) {
      long[] newIdArray = newIds.stream().mapToLong(Long::longValue).toArray();
      for (ThreadInfo info : threads.getThreadInfo(newIdArray, 0)) {
        if (info != null) {
          names.put(info.getThreadId(), info.getThreadName());
        }
      }
    }

    Map<Long, Long> cpuNanosByThread = new HashMap<>();
    Map<String, Integer> threadsByGroup = new HashMap<>();
    for (int i = 0; i < ids.length; i++) {
      long id = ids[i];
      String group = groupOf(id, names);
      threadsByGroup.merge(group, 1, Integer::sum);
      if (cpuNanos[i] < 0) {
        continue; // the thread exited, or CPU time is unavailable
      }
      long delta = cpuNanos[i] - lastCpuNanosByThread.getOrDefault(id, 0L);
      if (delta > 0) {
        cpuNanosByGroup.merge(group, delta, Long::sum);
      }
      cpuNanosByThread.put(id, cpuNanos[i]);
    }
    lastCpuNanosByThread = cpuNanosByThread;
    groupByThread.keySet().retainAll(cpuNanosByThread.keySet());

    CounterMetricFamily cpu =
        new CounterMetricFamily(
            "jvm_thread_group_cpu_seconds",
            "CPU time used by the JVM's platform threads, by thread name without trailing numbers.",
            List.of("group"));
    cpuNanosByGroup.forEach((group, nanos) -> cpu.addMetric(List.of(group), nanos / 1e9));
    GaugeMetricFamily count =
        new GaugeMetricFamily(
            "jvm_thread_group_threads",
            "Live platform threads, by thread name without trailing numbers.",
            List.of("group"));
    threadsByGroup.forEach((group, n) -> count.addMetric(List.of(group), n));
    return List.of(cpu, count);
  }
}
