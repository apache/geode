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

package org.apache.geode.management.internal.beans;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.commons.lang3.ArrayUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.test.junit.categories.JMXTest;

@Category(JMXTest.class)
public class MemberMBeanTest {

  private MemberMBeanBridge bridge;
  private MemberMBean memberMBean;
  private final Map<String, String> env = Collections.singletonMap("key", "value");

  @Before
  public void setUp() {
    bridge = mock(MemberMBeanBridge.class);
    memberMBean = new MemberMBean(bridge);
  }

  @Test
  public void processCommandStagesFilesAndPassesPathsToBridge() {
    List<String> stagedPaths = new ArrayList<>();
    List<String> stagedContents = new ArrayList<>();
    when(bridge.processCommand(eq("deploy"), eq(env), anyList())).thenAnswer(invocation -> {
      List<String> paths = invocation.getArgument(2);
      stagedPaths.addAll(paths);
      for (String path : paths) {
        stagedContents.add(
            new String(Files.readAllBytes(new File(path).toPath()), StandardCharsets.UTF_8));
      }
      return "result";
    });
    Byte[][] data =
        {toBytes("a.jar"), toBytes("a-content"), toBytes("b.jar"), toBytes("b-content")};

    String result = memberMBean.processCommand("deploy", env, data);

    assertThat(result).isEqualTo("result");
    assertThat(stagedPaths).hasSize(2);
    assertThat(new File(stagedPaths.get(0)).getName()).isEqualTo("a.jar");
    assertThat(new File(stagedPaths.get(1)).getName()).isEqualTo("b.jar");
    assertThat(stagedContents).containsExactly("a-content", "b-content");
  }

  @Test
  public void processCommandDeletesStagedFilesWhenBridgeThrows() {
    List<String> stagedPaths = new ArrayList<>();
    when(bridge.processCommand(eq("deploy"), eq(env), anyList())).thenAnswer(invocation -> {
      stagedPaths.addAll(invocation.getArgument(2));
      throw new IllegalStateException("boom");
    });

    assertThatThrownBy(() -> memberMBean.processCommand("deploy", env,
        new Byte[][] {toBytes("a.jar"), toBytes("x")}))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("boom");

    assertThat(stagedPaths).hasSize(1);
    assertThat(new File(stagedPaths.get(0)).getParentFile()).doesNotExist();
  }

  @Test
  public void processCommandRejectsInvalidFileName() {
    String fileName = "file-" + UUID.randomUUID() + ".txt";
    Byte[][] data = {toBytes("../" + fileName), toBytes("content")};

    assertThatThrownBy(() -> memberMBean.processCommand("deploy", env, data))
        .isInstanceOf(RuntimeException.class)
        .hasCauseInstanceOf(IOException.class);

    verify(bridge, never()).processCommand(any(), any(), anyList());
    assertThat(new File(System.getProperty("java.io.tmpdir"), fileName)).doesNotExist();
  }

  private static Byte[] toBytes(String value) {
    return ArrayUtils.toObject(value.getBytes(StandardCharsets.UTF_8));
  }
}
