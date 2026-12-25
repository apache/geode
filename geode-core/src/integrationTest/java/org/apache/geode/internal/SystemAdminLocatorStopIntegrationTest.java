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
package org.apache.geode.internal;

import static org.apache.geode.internal.AvailablePortHelper.getRandomAvailableTCPPort;
import static org.apache.geode.test.awaitility.GeodeAwaitility.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import org.apache.geode.distributed.Locator;
import org.apache.geode.test.junit.categories.MembershipTest;

/**
 * Exercises {@link SystemAdmin#locatorStop} against a locator started with
 * {@link Locator#main(String[])} in its own process and working directory.
 */
@Category(MembershipTest.class)
public class SystemAdminLocatorStopIntegrationTest {

  private File directory;
  private Process locatorProcess;

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Before
  public void setUp() throws Exception {
    directory = temporaryFolder.newFolder("locator");

    List<String> command = new ArrayList<>();
    command.add(new File(new File(System.getProperty("java.home"), "bin"), "java").getPath());
    for (String argument : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
      if (argument.startsWith("--add-opens") || argument.startsWith("--add-exports")) {
        command.add(argument);
      }
    }
    command.add("-Dgemfire.enable-cluster-configuration=false");
    command.add("-Dgemfire.jmx-manager=false");
    command.add("-Dgemfire.http-service-port=0");
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(Locator.class.getName());
    command.add(String.valueOf(getRandomAvailableTCPPort()));

    locatorProcess = new ProcessBuilder(command)
        .directory(directory)
        .redirectErrorStream(true)
        .redirectOutput(new File(directory, "locator.out"))
        .start();

    await().untilAsserted(() -> {
      assertThat(locatorProcess.isAlive()).isTrue();
      assertThat(ManagerInfo.isLocatorStarted(directory)).isTrue();
    });
  }

  @After
  public void tearDown() throws Exception {
    if (locatorProcess != null && locatorProcess.isAlive()) {
      locatorProcess.destroyForcibly().waitFor(1, TimeUnit.MINUTES);
    }
  }

  @Test
  public void locatorStopStopsLocatorRunningInDirectory() throws Exception {
    new SystemAdmin().locatorStop(directory, null);

    assertThat(locatorProcess.waitFor(2, TimeUnit.MINUTES)).isTrue();
  }
}
