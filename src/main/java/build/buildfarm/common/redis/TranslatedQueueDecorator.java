// Copyright 2025-2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.common.redis;

import build.buildfarm.common.Queue;
import com.google.protobuf.Message;
import redis.clients.jedis.UnifiedJedis;

public class TranslatedQueueDecorator<T extends Message> implements QueueDecorator<T> {
  private final QueueDecorator<String> decorator;
  private final StringTranslator<T> translator;

  public TranslatedQueueDecorator(
      QueueDecorator<String> decorator, StringTranslator<T> translator) {
    this.decorator = decorator;
    this.translator = translator;
  }

  @Override
  public Queue<T> decorate(UnifiedJedis jedis, String name) {
    return new TranslatedQueue<>(decorator.decorate(jedis, name), translator);
  }
}
