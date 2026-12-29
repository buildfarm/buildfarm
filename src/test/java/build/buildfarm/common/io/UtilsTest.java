// Copyright 2020-2026 The Buildfarm Authors. All rights reserved.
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

import static build.buildfarm.common.base.System.isWindows;
import static com.google.common.truth.Truth.assertThat;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

@RunWith(JUnit4.class)
public class UtilsTest {
  private Path root;

  private FileStore fileStore;

  @Before
  public void setUp() throws IOException {
    root = Files.createTempDirectory("native-cas-test");
    fileStore = Files.getFileStore(root);
    org.junit.Assume.assumeFalse(isWindows());
  }

  @After
  public void tearDown() throws IOException {
    fileStore = Files.getFileStore(root);
    Directories.remove(root, fileStore);
  }

  @Test
  public void fileKeysVerifySameFile() throws IOException {
    Path path = root.resolve("a");
    ByteString blob = ByteString.copyFromUtf8("content for a");
    Files.write(path, blob.toByteArray());
    Files.createLink(root.resolve("b"), path);

    List<NamedFileKey> files = Utils.listDirentSorted(root, fileStore);
    assertThat(files.size()).isEqualTo(2);
    Object firstKey = files.get(0).getFileKey();
    Object secondKey = files.get(1).getFileKey();
    assertThat(firstKey).isEqualTo(secondKey);
  }

  @Test
  public void fileKeysVerifyDifferentFiles() throws IOException {
    Path pathA = root.resolve("a");
    ByteString blobA = ByteString.copyFromUtf8("content for a");
    Files.write(pathA, blobA.toByteArray());

    Path pathB = root.resolve("b");
    ByteString blobB = ByteString.copyFromUtf8("content for b");
    Files.write(pathB, blobB.toByteArray());

    List<NamedFileKey> files = Utils.listDirentSorted(root, fileStore);
    assertThat(files.size()).isEqualTo(2);
    Object firstKey = files.get(0).getFileKey();
    Object secondKey = files.get(1).getFileKey();
    assertThat(firstKey).isNotEqualTo(secondKey);
  }

  @Test
  public void toInodeKey_preservesUnixDeviceComponent() {
    Object devOneInodeSeven = Utils.toInodeKey("(dev=1,ino=7)");
    Object devTwoInodeSeven = Utils.toInodeKey("(dev=2,ino=7)");
    Object devOneInodeSevenAgain = Utils.toInodeKey("(dev=1,ino=7)");

    assertThat(devOneInodeSeven).isEqualTo(devOneInodeSevenAgain);
    assertThat(devOneInodeSeven).isNotEqualTo(devTwoInodeSeven);
  }

  @Test
  public void unTarTisEmpty() throws IOException {
    // ARRANGE
    TarArchiveInputStream tis = Mockito.mock(TarArchiveInputStream.class);
    Path dst = root.resolve("untar-empty");

    // ACT
    Utils.unTar(tis, dst);

    // ASSERT
    assertThat(Files.exists(dst)).isFalse();
  }

  @Test
  public void unTarEntryCreate1() throws IOException {
    // ARRANGE
    TarArchiveInputStream tis = Mockito.mock(TarArchiveInputStream.class);
    TarArchiveEntry entry = Mockito.mock(TarArchiveEntry.class);
    Path dst = root.resolve("untar-dir");

    Mockito.when(tis.getNextTarEntry()).thenReturn(entry).thenReturn(null);
    Mockito.when(entry.isDirectory()).thenReturn(true);

    // ACT
    Utils.unTar(tis, dst);

    // ASSERT
    assertThat(Files.isDirectory(dst)).isTrue();
  }

  @Test
  public void unTarEntryCreate3() throws IOException {
    // ARRANGE
    TarArchiveInputStream tis = Mockito.mock(TarArchiveInputStream.class);
    TarArchiveEntry entry = Mockito.mock(TarArchiveEntry.class);
    Path dst = root.resolve("untar-dir-repeated");

    Mockito.when(tis.getNextTarEntry())
        .thenReturn(entry)
        .thenReturn(entry)
        .thenReturn(entry)
        .thenReturn(null);
    Mockito.when(entry.isDirectory()).thenReturn(true);

    // ACT
    Utils.unTar(tis, dst);

    // ASSERT
    assertThat(Files.isDirectory(dst)).isTrue();
  }
}
