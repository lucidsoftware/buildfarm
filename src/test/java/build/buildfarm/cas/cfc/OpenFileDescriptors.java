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

package build.buildfarm.cas.cfc;

import com.sun.management.UnixOperatingSystemMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

/** Counts this process's open file descriptors, for leak checks on Unix. */
final class OpenFileDescriptors {
  private static final Path PROC_SELF_FD = Paths.get("/proc/self/fd");

  private OpenFileDescriptors() {}

  /** True where the JVM reports a process-wide descriptor count (Linux and macOS). */
  static boolean isSupported() {
    return ManagementFactory.getOperatingSystemMXBean() instanceof UnixOperatingSystemMXBean;
  }

  /** True where {@link #openUnder} can name each open file (Linux). */
  static boolean canListTargets() {
    return isSupported() && Files.isDirectory(PROC_SELF_FD);
  }

  /** The process-wide open descriptor count. Requires {@link #isSupported}. */
  static long count() {
    OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
    return ((UnixOperatingSystemMXBean) bean).getOpenFileDescriptorCount();
  }

  /**
   * The targets of this process's open descriptors under {@code root}, including deleted files.
   * Requires {@link #canListTargets}.
   */
  static List<String> openUnder(Path root) throws IOException {
    // A deleted target reads back as "<path> (deleted)", which still starts with the prefix.
    String prefix = root.toRealPath() + "/";
    List<String> targets = new ArrayList<>();
    try (DirectoryStream<Path> fds = Files.newDirectoryStream(PROC_SELF_FD)) {
      for (Path fd : fds) {
        String target;
        try {
          target = Files.readSymbolicLink(fd).toString();
        } catch (NoSuchFileException e) {
          // closed since the listing, including the listing's own descriptor
          continue;
        }
        if (target.startsWith(prefix)) {
          targets.add(target);
        }
      }
    }
    return targets;
  }
}
