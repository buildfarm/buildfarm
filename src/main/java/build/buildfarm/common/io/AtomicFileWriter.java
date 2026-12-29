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

package build.buildfarm.common.io;

import static com.google.common.base.Preconditions.checkState;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

/**
 * A writer that atomically presents a target file only on successful close.
 *
 * <p>Writes are performed to a temporary file with a unique UUID suffix. On successful close(), the
 * temp file is installed at the target using a {@link FileStoreMover} whose strategy is determined
 * once at startup.
 *
 * <p>Note: ATOMIC_MOVE is <i>metadata-atomic</i>, not durable. The rename commits atomically in the
 * directory's inode but the temp file's data may still be in the page cache when the rename lands.
 * A JVM crash is safe (the data flushes asynchronously); a host crash (power loss / kernel panic)
 * between the rename and the page-cache flush can leave the target pointing at truncated data.
 * Callers that need host-crash durability must {@code fsync} the temp file and the parent directory
 * before close — this class does neither, since its current consumers (LRU snapshots) are
 * rebuildable from a filesystem scan.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * try (AtomicFileWriter atomicWriter = new AtomicFileWriter(target, fileStoreMover)) {
 *   atomicWriter.write("data");
 *   atomicWriter.onSuccess();
 * } // Automatic atomic swap and cleanup on close
 * }</pre>
 *
 * Note: This resource must be told, prior to the close block, that it was successfully completed,
 * in order to accomplish the file being presented at the target. This is because there is no
 * ability in the AutoClosable to detect the exceptional state of closure. If success is not
 * indicated with an 'onSuccess' call at the time of the first close call, the temp file will be
 * deleted and no interaction with the target will occur.
 *
 * <p>No thread safety of onSuccess() and close() is guaranteed.
 */
public class AtomicFileWriter extends BufferedWriter {
  private final Path target;
  private final Path temp;
  private final FileStoreMover fileStoreMover;
  private boolean closed = false;
  private boolean success = false;

  private static Path createSiblingRandomUUIDTemp(Path target) {
    String suffix = UUID.randomUUID().toString();
    String filename = target.getFileName().toString();
    return target.resolveSibling(filename + ".tmp." + suffix);
  }

  /**
   * Creates an AtomicFileWriter for the specified target path.
   *
   * @param target the final destination path for the file
   * @param fileStoreMover the replacement strategy selected for the target file store
   * @throws IOException if the temporary file cannot be created
   */
  public AtomicFileWriter(Path target, FileStoreMover fileStoreMover) throws IOException {
    this(target, createSiblingRandomUUIDTemp(target), fileStoreMover);
  }

  private AtomicFileWriter(Path target, Path temp, FileStoreMover fileStoreMover)
      throws IOException {
    super(Files.newBufferedWriter(temp));
    checkState(!target.equals(temp));
    this.target = target;
    this.temp = temp;
    this.fileStoreMover = fileStoreMover;
  }

  public void onSuccess() {
    success = true;
  }

  /**
   * Closes the writer and replaces the target using the selected file store strategy.
   *
   * <p>On success, the configured file store mover installs the temp file at the target. On failure
   * (close threw, onSuccess was never called, or the move threw), the temp file is removed.
   *
   * @throws IOException if an error occurs during replacement
   */
  @Override
  public void close() throws IOException {
    if (closed) {
      return;
    }
    closed = true;

    try {
      // Close writer first
      super.close();
      // Only attempt atomic swap if writer closed successfully
      if (success) {
        replace();
      }
    } finally {
      // After a successful atomic move the temp no longer exists; deleteIfExists handles both
      // that case and the failure paths where the temp survived.
      Files.deleteIfExists(temp);
    }
  }

  private void replace() throws IOException {
    fileStoreMover.move(temp, target);
  }
}
