// Copyright 2022-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.common.config;

import build.bazel.remote.execution.v2.Platform;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Data;

@Data
public class Queue {
  public enum QUEUE_TYPE {
    priority,
    standard
  }

  private String name;
  private boolean allowUnmatched = true;
  private List<Property> properties = new ArrayList<>();
  private EnqueueMatch enqueueMatch = new EnqueueMatch();

  @Data
  public static class EnqueueMatch {
    private Map<String, String> requestMetadata = new LinkedHashMap<>();
    private List<PlatformPropertyMatch> platformProperties = new ArrayList<>();
  }

  @Data
  public static class PlatformPropertyMatch {
    private String name;
    private String equals;
    private boolean nonEmpty;
  }

  public Platform getPlatform() {
    Platform.Builder platformBuilder = Platform.newBuilder();
    for (Property property : this.properties) {
      platformBuilder.addProperties(
          Platform.Property.newBuilder()
              .setName(property.getName())
              .setValue(property.getValue())
              .build());
    }
    return platformBuilder.build();
  }
}
