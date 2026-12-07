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

import static com.google.common.truth.Truth.assertThat;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class RequestSourceTest {
  @Test
  public void labelsOnlyTheWorkItWraps() throws Exception {
    assertThat(RequestSource.current()).isEqualTo(RequestSource.DEFAULT);
    assertThat(RequestSource.get(RequestSource.TRANSFORM, RequestSource::current))
        .isEqualTo(RequestSource.TRANSFORM);
    assertThat(RequestSource.current()).isEqualTo(RequestSource.DEFAULT);
  }

  @Test
  public void wrappedWorkKeepsItsSourceOnOtherThreads() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      String[] seen = new String[1];
      executor
          .submit(
              RequestSource.with(RequestSource.ENSURE_OUTPUTS)
                  .wrap(() -> seen[0] = RequestSource.current()))
          .get();
      assertThat(seen[0]).isEqualTo(RequestSource.ENSURE_OUTPUTS);
    } finally {
      executor.shutdownNow();
    }
  }
}
