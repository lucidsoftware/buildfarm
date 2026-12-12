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

package build.buildfarm.worker.persistent;

import static com.google.common.truth.Truth.assertThat;

import java.util.List;
import org.junit.Test;

public class PersistentWorkerDetectionTest {
  @Test
  public void usesTheWorkerMnemonicAllowlist() {
    assertThat(PersistentWorkerDetection.isAllowlisted("TSCTypes", List.of("TSCTypes"))).isTrue();
    assertThat(PersistentWorkerDetection.isAllowlisted("TSCTypes", List.of("*"))).isTrue();
    assertThat(PersistentWorkerDetection.isAllowlisted("TSCTypes", List.of("ScalaCompile")))
        .isFalse();
    assertThat(PersistentWorkerDetection.isAllowlisted("TSCTypes", List.of())).isFalse();
  }
}
