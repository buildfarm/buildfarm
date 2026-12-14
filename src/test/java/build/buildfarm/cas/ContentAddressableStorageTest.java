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

package build.buildfarm.cas;

import static build.buildfarm.cas.ContentAddressableStorage.POPULATE_SIZE_FOR_HASH;
import static build.buildfarm.cas.ContentAddressableStorage.filterMissingDigests;
import static com.google.common.truth.Truth.assertThat;

import build.bazel.remote.execution.v2.Digest;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayList;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ContentAddressableStorageTest {
  @Test
  public void filterMissingDigestsReturnsOriginalWhenCompleteHashesEmpty() {
    Digest digest = Digest.newBuilder().setHash("hashA").setSizeBytes(10).build();
    Iterable<Digest> input = ImmutableList.of(digest);
    List<Digest> populated = new ArrayList<>();

    Iterable<Digest> result = filterMissingDigests(input, ImmutableSet.of(), populated::add);

    assertThat(result).isSameInstanceAs(input);
    assertThat(populated).isEmpty();
  }

  @Test
  public void filterMissingDigestsSeparatesPopulatedFromStillMissingAndNormal() {
    Digest populatedA = Digest.newBuilder().setHash("hashA").setSizeBytes(42).build();
    Digest unpopulatedB =
        Digest.newBuilder().setHash("hashB").setSizeBytes(POPULATE_SIZE_FOR_HASH).build();
    Digest normalMissingC = Digest.newBuilder().setHash("hashC").setSizeBytes(17).build();
    List<Digest> populated = new ArrayList<>();

    Iterable<Digest> remaining =
        filterMissingDigests(
            ImmutableList.of(populatedA, unpopulatedB, normalMissingC),
            ImmutableSet.of("hashA", "hashB"),
            populated::add);

    assertThat(populated).containsExactly(populatedA);
    assertThat(remaining).containsExactly(unpopulatedB, normalMissingC).inOrder();
  }

  @Test
  public void filterMissingDigestsTreatsZeroSizeAsPopulatedForCompleteHash() {
    Digest emptyPopulated = Digest.newBuilder().setHash("emptyHash").setSizeBytes(0).build();
    List<Digest> populated = new ArrayList<>();

    Iterable<Digest> remaining =
        filterMissingDigests(
            ImmutableList.of(emptyPopulated), ImmutableSet.of("emptyHash"), populated::add);

    assertThat(populated).containsExactly(emptyPopulated);
    assertThat(remaining).isEmpty();
  }

  @Test
  public void filterMissingDigestsHandlesEmptyMissingDigests() {
    List<Digest> populated = new ArrayList<>();

    Iterable<Digest> remaining =
        filterMissingDigests(ImmutableList.of(), ImmutableSet.of("hashA"), populated::add);

    assertThat(populated).isEmpty();
    assertThat(remaining).isEmpty();
  }
}
