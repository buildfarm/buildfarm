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

package build.buildfarm.shard.backplane;

import static com.google.common.base.Preconditions.checkArgument;

import build.bazel.remote.execution.v2.RequestMetadata;
import build.buildfarm.common.config.Queue;
import build.buildfarm.common.config.Queue.PlatformPropertyMatch;
import build.buildfarm.v1test.QueueEntry;
import com.google.common.collect.SetMultimap;
import com.google.protobuf.Descriptors.FieldDescriptor;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

final class EnqueueMatcher {
  private record MetadataMatch(FieldDescriptor field, String value) {}

  private record PropertyMatch(String name, String value, boolean nonEmpty) {}

  private final List<MetadataMatch> metadataMatches = new ArrayList<>();
  private final List<PropertyMatch> propertyMatches = new ArrayList<>();

  EnqueueMatcher(Queue queue) {
    Queue.EnqueueMatch config = queue.getEnqueueMatch();
    if (config == null) {
      return;
    }
    config
        .getRequestMetadata()
        .forEach(
            (name, value) -> {
              FieldDescriptor field =
                  RequestMetadata.getDescriptor().getFields().stream()
                      .filter(candidate -> candidate.getJsonName().equals(name))
                      .findFirst()
                      .orElse(null);
              checkArgument(
                  field != null
                      && field.getType() == FieldDescriptor.Type.STRING
                      && !field.isRepeated(),
                  "Queue %s has an unknown or unsupported enqueueMatch requestMetadata field: %s",
                  queue.getName(),
                  name);
              checkArgument(
                  value != null && !value.isEmpty(),
                  "Queue %s requires a nonempty match value for requestMetadata.%s",
                  queue.getName(),
                  name);
              metadataMatches.add(new MetadataMatch(field, value));
            });
    for (PlatformPropertyMatch property : config.getPlatformProperties()) {
      String name = property.getName();
      checkArgument(
          name != null && !name.isBlank(),
          "Queue %s has an enqueueMatch platform property without a name",
          queue.getName());
      checkArgument(
          (property.getEquals() != null) != property.isNonEmpty(),
          "Queue %s must specify exactly one of equals or nonEmpty: true for platform property %s",
          queue.getName(),
          name);
      propertyMatches.add(new PropertyMatch(name, property.getEquals(), property.isNonEmpty()));
    }
  }

  Optional<String> mismatch(SetMultimap<String, String> properties, QueueEntry entry) {
    RequestMetadata metadata = entry.getExecuteEntry().getRequestMetadata();
    for (MetadataMatch match : metadataMatches) {
      if (!match.value().equals(metadata.getField(match.field()))) {
        return Optional.of("requestMetadata." + match.field().getJsonName() + " did not match");
      }
    }
    for (PropertyMatch match : propertyMatches) {
      Set<String> values = properties.get(match.name());
      boolean matched =
          match.nonEmpty()
              ? values.stream().anyMatch(value -> !value.isEmpty())
              : values.contains(match.value());
      if (!matched) {
        return Optional.of("platform property " + match.name() + " did not match");
      }
    }
    return Optional.empty();
  }
}
