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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;
import static org.junit.Assume.assumeTrue;

import build.buildfarm.common.io.Directories;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Checks on Unix that the production CAS streams leave no descriptor behind. */
@RunWith(JUnit4.class)
public class CasFileStreamsFdTest {
  private static final int CYCLES = 2000;
  private static final int FAILED_RESUMES = 200;

  private Path root;

  @Before
  public void setUp() throws IOException {
    assumeTrue(OpenFileDescriptors.isSupported());
    root = Files.createTempDirectory("cas-streams-fd-test");
  }

  @After
  public void tearDown() throws IOException {
    if (root != null) {
      Directories.remove(root, Files.getFileStore(root));
    }
  }

  @Test
  public void openReadCloseCyclesReturnToBaseline() throws IOException {
    // Many open/read/close cycles, failed opens and failed resumes leave no descriptor behind.
    CasFileStreams streams = CasFileStreams.DEFAULT;
    Path path = root.resolve("blob");
    Path missing = root.resolve("missing");
    byte[] buffer = new byte[4096];
    // warm up, so that lazily opened JDK and test files are not counted
    try (OutputStream out = streams.newOutputStream(path)) {
      out.write(buffer);
    }
    long baseline = OpenFileDescriptors.count();

    for (int i = 0; i < CYCLES; i++) {
      switch (i % 3) {
        case 0 -> {
          try (InputStream in = streams.newInputStream(path)) {
            assertThat(in.read(buffer)).isEqualTo(buffer.length);
          }
        }
        case 1 -> {
          try (OutputStream out = streams.newOutputStream(path)) {
            out.write(buffer);
          }
        }
        default -> {
          try (OutputStream out = streams.newResumeOutputStream(path, buffer.length)) {
            out.write(1);
          }
          Files.write(path, buffer);
        }
      }
      assertThrows(NoSuchFileException.class, () -> streams.newInputStream(missing));
    }
    for (int i = 0; i < FAILED_RESUMES; i++) {
      assertThrows(NoSuchFileException.class, () -> streams.newResumeOutputStream(missing, 0));
    }

    if (OpenFileDescriptors.canListTargets()) {
      assertWithMessage("descriptors open under %s", root)
          .that(OpenFileDescriptors.openUnder(root))
          .isEmpty();
    } else {
      long delta = OpenFileDescriptors.count() - baseline;
      assertWithMessage("process descriptor count delta").that(delta).isAtMost(2);
    }
  }
}
