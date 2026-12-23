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
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SnapshotMapTest {
  @Test
  public void emptyByDefault() {
    SnapshotMap<String, Integer> map = new SnapshotMap<>();

    assertThat(map).isEmpty();
    assertThat(map.snapshot()).isEmpty();
  }

  @Test
  public void putRemoveClearPublishImmutableSnapshots() {
    SnapshotMap<String, Integer> map = new SnapshotMap<>();

    assertThat(map.put("a", 1)).isNull();
    ImmutableMap<String, Integer> first = map.snapshot();
    assertThat(first).containsExactly("a", 1);

    assertThat(map.put("a", 2)).isEqualTo(1);
    assertThat(map.put("b", 3)).isNull();
    assertThat(map.snapshot()).containsExactly("a", 2, "b", 3);
    assertThat(first).containsExactly("a", 1);

    assertThat(map.remove("missing")).isNull();
    assertThat(map.remove("a")).isEqualTo(2);
    assertThat(map.snapshot()).containsExactly("b", 3);

    map.clear();
    assertThat(map).isEmpty();
    assertThat(map.snapshot()).isEmpty();
  }

  @Test
  public void putAllAndReplaceAllUpdateSnapshotAtomically() {
    SnapshotMap<String, Integer> map = new SnapshotMap<>();
    map.putAll(ImmutableMap.of("a", 1, "b", 2));
    ImmutableMap<String, Integer> before = map.snapshot();
    assertThat(before).containsExactly("a", 1, "b", 2);

    map.replaceAll(ImmutableMap.of("c", 3));
    assertThat(map.snapshot()).containsExactly("c", 3);
    assertThat(before).containsExactly("a", 1, "b", 2);
  }

  @Test
  public void nullEntriesFailWithoutCorruptingState() {
    SnapshotMap<String, Integer> map = new SnapshotMap<>();
    map.put("a", 1);

    assertThrows(NullPointerException.class, () -> map.put("b", null));
    assertThat(map.snapshot()).containsExactly("a", 1);

    Map<String, Integer> withNull = new HashMap<>();
    withNull.put("c", null);
    assertThrows(NullPointerException.class, () -> map.replaceAll(withNull));
    assertThat(map.snapshot()).containsExactly("a", 1);
  }
}
