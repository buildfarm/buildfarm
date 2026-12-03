// Copyright 2026 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.common;

import static com.google.common.truth.Truth.assertThat;

import build.buildfarm.common.net.URL;
import java.net.MalformedURLException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class UrlRedactTest {
  @Test
  public void redactDropsUserInfoQueryAndFragment() {
    assertThat(URL.redact("https://user:pw@example.com:8443/a/b.tar.gz?token=s3cr3t#frag"))
        .isEqualTo("https://example.com:8443/a/b.tar.gz");
  }

  @Test
  public void redactKeepsPlainUrl() {
    assertThat(URL.redact("http://example.com/x")).isEqualTo("http://example.com/x");
  }

  @Test
  public void redactHandlesUnparseableUri() {
    assertThat(URL.redact("not a uri")).isEqualTo("<unparseable uri>");
    assertThat(URL.redact("file:///tmp/x")).isEqualTo("<unparseable uri>");
  }

  @Test
  public void toStringIsRedacted() throws MalformedURLException {
    URL url = new URL(new java.net.URL("https://u:p@example.com/p?q=1"));
    assertThat(url.toString()).isEqualTo("https://example.com/p");
  }
}
