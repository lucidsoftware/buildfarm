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

package build.buildfarm.instance.shard;

import build.buildfarm.common.grpc.RequestSource;
import io.prometheus.client.Counter;

/** Counts the calls a server makes to workers, by method and by what triggered them. */
final class WorkerRpcMetrics {
  static final String FIND_MISSING_BLOBS = "find_missing_blobs";
  static final String READ = "read";

  private static final Counter workerRpcs =
      Counter.build()
          .name("worker_rpcs")
          .labelNames("method", "source")
          .help(
              "Calls this server made to workers, by method and by what triggered them (see"
                  + " RequestSource).")
          .register();

  private WorkerRpcMetrics() {}

  /** Counts a call made on behalf of the current context's request source. */
  static void record(String method) {
    record(method, RequestSource.current());
  }

  static void record(String method, String source) {
    workerRpcs.labels(method, source).inc();
  }
}
