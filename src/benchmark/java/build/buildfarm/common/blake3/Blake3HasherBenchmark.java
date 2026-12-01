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

package build.buildfarm.common.blake3;

import com.google.common.hash.HashCode;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** End-to-end hashing costs, including construction and finalization of a fresh hasher. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class Blake3HasherBenchmark {
  private static final int OFFSET = 7;
  private static final int CHUNK_SIZE = 4096;

  @Param({"0", "64", "1024", "16384", "1048576"})
  public int size;

  private byte[] input;
  private byte[] paddedInput;
  private ByteBuffer heapBuffer;
  private ByteBuffer directBuffer;
  private long[] longs;

  @Setup
  public void setup() {
    input = new byte[size];
    new Random(0).nextBytes(input);
    paddedInput = new byte[size + 2 * OFFSET];
    System.arraycopy(input, 0, paddedInput, OFFSET, size);
    heapBuffer = ByteBuffer.wrap(input);
    directBuffer = ByteBuffer.allocateDirect(size);
    directBuffer.put(input).flip();

    // Match Guava's little-endian primitive encoding, including for CLI-supplied sizes.
    ByteBuffer values = ByteBuffer.wrap(input).order(ByteOrder.LITTLE_ENDIAN);
    longs = new long[size / Long.BYTES];
    for (int i = 0; i < longs.length; i++) {
      longs[i] = values.getLong();
    }

    // Load JNI and initialize native state outside the measured operation.
    newHasher().hash();
  }

  private static Blake3Hasher newHasher() {
    return new Blake3Hasher(new Blake3MessageDigest());
  }

  @Benchmark
  public HashCode byteArray() {
    return newHasher().putBytes(input).hash();
  }

  @Benchmark
  public HashCode byteArraySlice() {
    return newHasher().putBytes(paddedInput, OFFSET, size).hash();
  }

  @Benchmark
  public HashCode chunkedByteArray() {
    Blake3Hasher hasher = newHasher();
    for (int offset = 0; offset < size; offset += CHUNK_SIZE) {
      hasher.putBytes(input, offset, Math.min(CHUNK_SIZE, size - offset));
    }
    return hasher.hash();
  }

  @Benchmark
  public HashCode heapByteBuffer() {
    // putBytes consumes the buffer; reset on every operation, not just every iteration.
    heapBuffer.rewind();
    return newHasher().putBytes(heapBuffer).hash();
  }

  @Benchmark
  public HashCode directByteBuffer() {
    directBuffer.rewind();
    return newHasher().putBytes(directBuffer).hash();
  }

  @Benchmark
  public HashCode byteAtATime() {
    Blake3Hasher hasher = newHasher();
    for (byte value : input) {
      hasher.putByte(value);
    }
    return hasher.hash();
  }

  @Benchmark
  public HashCode longAtATime() {
    Blake3Hasher hasher = newHasher();
    for (long value : longs) {
      hasher.putLong(value);
    }
    for (int i = longs.length * Long.BYTES; i < size; i++) {
      hasher.putByte(input[i]);
    }
    return hasher.hash();
  }
}
