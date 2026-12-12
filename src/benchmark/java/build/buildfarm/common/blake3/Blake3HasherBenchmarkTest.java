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

import static org.junit.Assert.assertEquals;

import com.google.common.hash.HashCode;
import java.util.Random;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Checks equivalent workloads and buffer reuse without making timing assertions. */
@RunWith(JUnit4.class)
public class Blake3HasherBenchmarkTest {
  @Test
  public void allPathsHashTheSameBytesRepeatedly() {
    // Include partial primitives, BLAKE3 block/chunk boundaries, and multiple update chunks.
    for (int size : new int[] {0, 1, 7, 8, 63, 64, 65, 1023, 1024, 1025, 4097, 16384, 1048576}) {
      byte[] input = new byte[size];
      new Random(0).nextBytes(input);
      HashCode expected = new Blake3HashFunction().hashBytes(input);
      Blake3HasherBenchmark benchmark = new Blake3HasherBenchmark();
      benchmark.size = size;
      benchmark.setup();

      for (int repeat = 0; repeat < 2; repeat++) {
        assertEquals(expected, benchmark.byteArray());
        assertEquals(expected, benchmark.byteArraySlice());
        assertEquals(expected, benchmark.chunkedByteArray());
        assertEquals(expected, benchmark.heapByteBuffer());
        assertEquals(expected, benchmark.directByteBuffer());
        assertEquals(expected, benchmark.byteAtATime());
        assertEquals(expected, benchmark.longAtATime());
      }
    }
  }
}
