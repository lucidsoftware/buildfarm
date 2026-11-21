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

import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * This essentially replaces the Files object for stream related file functions functions like
 * newInputStream, etc. It is an interface to make it easier for tests to better observe behavior.
 */
interface CasFileStreams {
  /** Opens {@code path} for reading at offset 0. */
  InputStream newInputStream(Path path) throws IOException;

  /** Opens {@code path} for writing at offset 0, creating it if absent. Does not truncate. */
  OutputStream newOutputStream(Path path) throws IOException;

  /** Opens the existing file {@code path} for writing at {@code position}. */
  OutputStream newResumeOutputStream(Path path, long position) throws IOException;

  /**
   * Closes {@code resource}, recording a distinct close failure as suppressed on {@code original}.
   */
  static void closeSuppressing(Closeable resource, Throwable original) {
    try {
      resource.close();
    } catch (IOException | RuntimeException closeFailure) {
      // self-suppression would throw IllegalArgumentException
      if (closeFailure != original) {
        original.addSuppressed(closeFailure);
      }
    }
  }

  CasFileStreams DEFAULT =
      new CasFileStreams() {
        @Override
        public InputStream newInputStream(Path path) throws IOException {
          return Files.newInputStream(path);
        }

        @Override
        public OutputStream newOutputStream(Path path) throws IOException {
          return Files.newOutputStream(path, CREATE);
        }

        @Override
        public OutputStream newResumeOutputStream(Path path, long position) throws IOException {
          return Files.newOutputStream(path, APPEND);
        }
      };
}
