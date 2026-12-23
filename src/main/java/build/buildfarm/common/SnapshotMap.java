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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.collect.ForwardingMap;
import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * A map backed by a synchronized mutable store that publishes a volatile {@link ImmutableMap}
 * snapshot on every mutation, allowing lock-free reads against a consistent point-in-time view.
 */
public final class SnapshotMap<K, V> extends ForwardingMap<K, V> {
  private final Map<K, V> mutable = new HashMap<>();
  private volatile ImmutableMap<K, V> snapshot = ImmutableMap.of();

  @Override
  protected Map<K, V> delegate() {
    return snapshot;
  }

  public ImmutableMap<K, V> snapshot() {
    return snapshot;
  }

  public synchronized void replaceAll(Map<? extends K, ? extends V> entries) {
    ImmutableMap<K, V> next = ImmutableMap.copyOf(entries);
    mutable.clear();
    mutable.putAll(next);
    snapshot = next;
  }

  @Override
  public synchronized @Nullable V put(K key, V value) {
    checkNotNull(key);
    checkNotNull(value);
    V previous = mutable.put(key, value);
    snapshot = ImmutableMap.copyOf(mutable);
    return previous;
  }

  @Override
  public synchronized @Nullable V remove(Object key) {
    V previous = mutable.remove(key);
    if (previous != null) {
      snapshot = ImmutableMap.copyOf(mutable);
    }
    return previous;
  }

  @Override
  public synchronized void putAll(Map<? extends K, ? extends V> map) {
    ImmutableMap<K, V> entries = ImmutableMap.copyOf(map);
    if (!entries.isEmpty()) {
      mutable.putAll(entries);
      snapshot = ImmutableMap.copyOf(mutable);
    }
  }

  @Override
  public synchronized void clear() {
    if (!mutable.isEmpty()) {
      mutable.clear();
      snapshot = ImmutableMap.of();
    }
  }
}
