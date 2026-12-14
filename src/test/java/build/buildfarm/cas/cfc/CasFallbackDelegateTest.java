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

package build.buildfarm.cas.cfc;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import build.bazel.remote.execution.v2.Digest;
import build.bazel.remote.execution.v2.DigestFunction;
import build.buildfarm.cas.ContentAddressableStorage;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import java.util.Collections;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class CasFallbackDelegateTest {
  @Test
  public void findMissingBlobsReturnsInputWhenDelegateIsNull() throws Exception {
    Digest digest = Digest.newBuilder().setHash("hashA").setSizeBytes(5).build();
    Iterable<Digest> missing = Collections.singleton(digest);

    Iterable<Digest> result =
        CasFallbackDelegate.findMissingBlobs(null, missing, DigestFunction.Value.SHA256);

    assertThat(result).isSameInstanceAs(missing);
  }

  @Test
  public void findMissingBlobsSkipsDelegateWhenMissingDigestsIsEmptyIterable() throws Exception {
    ContentAddressableStorage delegate = mock(ContentAddressableStorage.class);
    Iterable<Digest> emptyFiltered =
        Iterables.filter(
            ImmutableList.of(Digest.newBuilder().setHash("hashA").setSizeBytes(5).build()),
            d -> false);

    Iterable<Digest> result =
        CasFallbackDelegate.findMissingBlobs(delegate, emptyFiltered, DigestFunction.Value.SHA256);

    assertThat(result).isEmpty();
    verify(delegate, never())
        .findMissingBlobs(any(Iterable.class), any(DigestFunction.Value.class));
  }

  @Test
  public void findMissingBlobsDelegatesNonEmptyIterable() throws Exception {
    ContentAddressableStorage delegate = mock(ContentAddressableStorage.class);
    Digest digest = Digest.newBuilder().setHash("hashA").setSizeBytes(5).build();
    Iterable<Digest> missing = Collections.singleton(digest);
    Iterable<Digest> delegateResponse = ImmutableList.of(digest);
    when(delegate.findMissingBlobs(missing, DigestFunction.Value.SHA256))
        .thenReturn(delegateResponse);

    Iterable<Digest> result =
        CasFallbackDelegate.findMissingBlobs(delegate, missing, DigestFunction.Value.SHA256);

    assertThat(result).isSameInstanceAs(delegateResponse);
    verify(delegate, times(1)).findMissingBlobs(missing, DigestFunction.Value.SHA256);
  }
}
