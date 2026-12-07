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

package build.buildfarm.common.grpc;

import io.grpc.Context;
import java.util.function.Supplier;

/**
 * Names what triggered a server's work, such as a FindMissingBlobs request or a blob read, so that
 * metrics can attribute the calls it makes to workers. The source travels in the gRPC {@link
 * Context}, which buildfarm already propagates through its callbacks and executors.
 */
public final class RequestSource {
  public static final String DEFAULT = "client_or_other";
  public static final String ENSURE_OUTPUTS = "ensure_outputs";
  public static final String VALIDATE_INPUTS = "validate_inputs";
  public static final String CONTAINS_BLOB = "contains_blob";
  public static final String TRANSFORM = "transform";
  public static final String LEASE_EXTEND = "lease_extend";
  public static final String CORRECT_MISSING_BLOB = "correct_missing_blob";

  private static final Context.Key<String> KEY =
      Context.keyWithDefault("buildfarm-request-source", DEFAULT);

  private RequestSource() {}

  /** The source of the work running in the current context. */
  public static String current() {
    return KEY.get();
  }

  /** The current context, labeled with {@code source}. Attach it, or wrap work with it. */
  public static Context with(String source) {
    return Context.current().withValue(KEY, source);
  }

  /** Runs {@code supplier} in the current context labeled with {@code source}. */
  public static <T> T get(String source, Supplier<T> supplier) {
    Context context = with(source);
    Context previous = context.attach();
    try {
      return supplier.get();
    } finally {
      context.detach(previous);
    }
  }
}
