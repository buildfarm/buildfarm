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
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.shutdownAndAwaitTermination;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertTrue;

import build.bazel.remote.execution.v2.DigestFunction;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.DigestUtil.HashFunction;
import build.buildfarm.common.io.Directories;
import build.buildfarm.v1test.Digest;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class CachePublicationRaceTest {
  private static final long BLOCK_SIZE = 4096;

  @Test
  public void successfulPutMustReturnAFileThatCanBeLinked() throws Exception {
    Path testRoot = Files.createTempDirectory("cache-publication-race-");
    ExecutorService expiry = newSingleThreadExecutor();
    ExecutorService publisher = newSingleThreadExecutor();
    ThreadLocal<Boolean> slowPublisher = ThreadLocal.withInitial(() -> false);
    CountDownLatch slowReadStarted = new CountDownLatch(1);
    CountDownLatch allowSlowRead = new CountDownLatch(1);
    CountDownLatch publicationOrCompletion = new CountDownLatch(1);
    CountDownLatch allowInsertion = new CountDownLatch(1);
    DigestUtil digestUtil = new DigestUtil(HashFunction.SHA256);
    ByteString sharedBlob = ByteString.copyFromUtf8("shared CAS input");
    Digest sharedDigest = digestUtil.compute(sharedBlob);
    ByteString pressureBlob = ByteString.copyFromUtf8("cache pressure");
    Digest pressureDigest = digestUtil.compute(pressureBlob);
    boolean publisherTerminated;
    boolean expiryTerminated;
    try {
      CASFileCache cache =
          new LegacyDirectoryCFC(
              testRoot.resolve("cache"),
              2 * BLOCK_SIZE,
              2 * BLOCK_SIZE,
              0,
              true,
              false,
              expiry,
              directExecutor(),
              new ConcurrentHashMap<>(),
              ":memory:",
              null,
              digest -> {},
              digests -> {},
              null,
              false,
              (compressor, digest, offset) -> {
                if (digest.equals(sharedDigest)) {
                  if (slowPublisher.get()) {
                    slowReadStarted.countDown();
                    await(allowSlowRead);
                  }
                  return sharedBlob.substring((int) offset).newInput();
                }
                if (digest.equals(pressureDigest)) {
                  return pressureBlob.substring((int) offset).newInput();
                }
                throw new NoSuchFileException(DigestUtil.toString(digest));
              }) {
            @Override
            protected Entry safeStorageInsertion(String key, Entry entry) {
              if (slowPublisher.get()) {
                publicationOrCompletion.countDown();
                try {
                  await(allowInsertion);
                } catch (IOException e) {
                  throw new UncheckedIOException(e);
                }
              }
              return super.safeStorageInsertion(key, entry);
            }
          };
      cache.initializeRootDirectory();
      cache.setBlockSizeForTesting(BLOCK_SIZE);
      Future<CASFileCache.PathResult> slowPut =
          publisher.submit(
              () -> {
                slowPublisher.set(true);
                try {
                  return cache.put(sharedDigest, true);
                } finally {
                  publicationOrCompletion.countDown();
                  slowPublisher.remove();
                }
              });
      await(slowReadStarted);
      cache.put(sharedDigest, true);
      cache.decrementReferences(
          ImmutableList.of(cache.getKey(sharedDigest, true)),
          ImmutableList.of(),
          DigestFunction.Value.SHA256);
      allowSlowRead.countDown();
      await(publicationOrCompletion);
      cache.put(pressureDigest, false);
      allowInsertion.countDown();
      Path returnedPath = slowPut.get(10, SECONDS).path();
      Path actionInput = Files.createLink(testRoot.resolve("action-input"), returnedPath);
      assertThat(ByteString.copyFrom(Files.readAllBytes(actionInput))).isEqualTo(sharedBlob);
    } finally {
      allowSlowRead.countDown();
      allowInsertion.countDown();
      publisherTerminated = shutdownAndAwaitTermination(publisher, 10, SECONDS);
      expiryTerminated = shutdownAndAwaitTermination(expiry, 10, SECONDS);
      Directories.remove(testRoot, Files.getFileStore(testRoot));
    }
    assertTrue(publisherTerminated);
    assertTrue(expiryTerminated);
  }

  private static void await(CountDownLatch latch) throws IOException {
    try {
      if (!latch.await(10, SECONDS)) {
        throw new IOException("Timed out coordinating cache publication");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }
}
