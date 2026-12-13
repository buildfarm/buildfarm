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

package build.buildfarm.common.grpc;

import build.buildfarm.common.Time;
import com.google.protobuf.Duration;
import com.google.protobuf.util.Durations;
import io.grpc.stub.AbstractStub;
import java.util.function.Supplier;

public final class DeadlineStubSupplier<T extends AbstractStub<T>> implements Supplier<T> {
  private final Supplier<T> delegate;
  private final Duration timeout;

  public DeadlineStubSupplier(Duration timeout, Supplier<T> delegate) {
    this.timeout = timeout;
    this.delegate = delegate;
  }

  @Override
  public T get() {
    T stub = delegate.get();
    if (Durations.isPositive(timeout)) {
      stub = stub.withDeadline(Time.toDeadline(timeout));
    }
    return stub;
  }
}
