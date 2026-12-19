/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.geode.management.internal.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionDestroyedException;


public class ManagementUtilsTest {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void filesToBytesAndThenBytesToFiles() throws IOException {
    File file1 = new File(temporaryFolder.getRoot(), "file1.txt");
    File file2 = new File(temporaryFolder.getRoot(), "file2.txt");

    FileUtils.write(file1, "file1-content", "UTF-8");
    FileUtils.write(file2, "file2-content", "UTF-8");

    List<String> fileNames = Arrays.asList(file1.getAbsolutePath(), file2.getAbsolutePath());
    Byte[][] bytes = ManagementUtils.filesToBytes(fileNames);

    File dir = temporaryFolder.newFolder("temp");
    List<String> filePaths = ManagementUtils.bytesToFiles(bytes, dir.getAbsolutePath());

    assertThat(filePaths).hasSize(2);
    assertThat(new File(filePaths.get(0))).hasContent("file1-content");
    assertThat(new File(filePaths.get(1))).hasContent("file2-content");
  }

  @Test
  public void bytesToFilesRejectsInvalidFileName() throws IOException {
    File dir = temporaryFolder.newFolder("staging");
    Byte[][] data = {toBytes("../escaped.txt"), toBytes("content")};

    assertThatThrownBy(() -> ManagementUtils.bytesToFiles(data, dir.getAbsolutePath()))
        .isInstanceOf(IOException.class);
    assertThat(new File(temporaryFolder.getRoot(), "escaped.txt")).doesNotExist();
  }

  @Test
  public void bytesToFilesCreatesMissingParentDirectory() throws IOException {
    File dir = new File(temporaryFolder.getRoot(), "missing/staging");
    Byte[][] data = {toBytes("a.jar"), toBytes("content")};

    List<String> paths = ManagementUtils.bytesToFiles(data, dir.getAbsolutePath());

    assertThat(dir).isDirectory();
    assertThat(new File(paths.get(0))).hasContent("content");
  }

  @Test
  public void bytesToFilesRejectsInvalidFileNameInNestedDirectory() throws IOException {
    File dir = temporaryFolder.newFolder("outer", "staging");
    Byte[][] data = {toBytes("../../file.txt"), toBytes("content")};

    assertThatThrownBy(() -> ManagementUtils.bytesToFiles(data, dir.getAbsolutePath()))
        .isInstanceOf(IOException.class);
    assertThat(new File(temporaryFolder.getRoot(), "file.txt")).doesNotExist();
  }

  @Test
  public void bytesToFilesRejectsFileNameInSiblingDirectory() throws IOException {
    File dir = temporaryFolder.newFolder("staging");
    File sibling = temporaryFolder.newFolder("staging-2");
    Byte[][] data = {toBytes("../staging-2/file.txt"), toBytes("content")};

    assertThatThrownBy(() -> ManagementUtils.bytesToFiles(data, dir.getAbsolutePath()))
        .isInstanceOf(IOException.class);
    assertThat(new File(sibling, "file.txt")).doesNotExist();
  }

  @Test
  public void bytesToFilesRejectsNamesResolvingToStagingDirectory() throws IOException {
    File dir = temporaryFolder.newFolder("staging");

    for (String name : Arrays.asList("", ".", "sub/..")) {
      Byte[][] data = {toBytes(name), toBytes("content")};
      assertThatThrownBy(() -> ManagementUtils.bytesToFiles(data, dir.getAbsolutePath()))
          .as("name: '%s'", name)
          .isInstanceOf(IOException.class);
    }
  }

  private static Byte[] toBytes(String value) {
    return ArrayUtils.toObject(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  @Test
  public void getAllRegionNamesWithSubregions() {
    Cache cache = mock(Cache.class);

    Region<?, ?> regionWithSubregion = mock(Region.class);
    Region<?, ?> regionWithoutSubregions = mock(Region.class);
    Region<?, ?> subregion = mock(Region.class);
    List<Region<?, ?>> rootRegions = Arrays.asList(regionWithSubregion, regionWithoutSubregions);

    when(cache.rootRegions()).thenReturn(new HashSet<>(rootRegions));
    when(regionWithSubregion.subregions(anyBoolean())).thenReturn(Collections.singleton(subregion));
    when(regionWithSubregion.getFullPath()).thenReturn("/regionWithSubregion");
    when(regionWithoutSubregions.getFullPath()).thenReturn("/regionWithoutSubregion");
    when(subregion.getFullPath()).thenReturn("/subregion");

    assertThat(ManagementUtils.getAllRegionNames(cache))
        .containsExactlyInAnyOrder("regionWithSubregion", "regionWithoutSubregion", "subregion");
  }

  @Test
  public void exceptionGettingSubregions() {
    Cache cache = mock(Cache.class);

    Region<?, ?> regionDestroyed = mock(Region.class);
    Region<?, ?> regionNotDestroyed = mock(Region.class);
    List<Region<?, ?>> rootRegions = Arrays.asList(regionDestroyed, regionNotDestroyed);

    when(cache.rootRegions()).thenReturn(new HashSet<>(rootRegions));
    when(regionDestroyed.subregions(anyBoolean())).thenThrow(new RegionDestroyedException("", ""));
    when(regionDestroyed.getFullPath()).thenReturn("/regionDestroyed");
    when(regionNotDestroyed.getFullPath()).thenReturn("/regionNotDestroyed");

    assertThat(ManagementUtils.getAllRegionNames(cache)).containsExactly("regionNotDestroyed");
  }
}
