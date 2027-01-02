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

package org.apache.geode.management.internal.cli.commands;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assume.assumeNoException;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import org.apache.geode.examples.SimpleSecurityManager;
import org.apache.geode.management.internal.cli.util.CommandStringBuilder;
import org.apache.geode.management.internal.i18n.CliStrings;
import org.apache.geode.test.junit.categories.GfshTest;
import org.apache.geode.test.junit.categories.SecurityTest;
import org.apache.geode.test.junit.rules.GfshCommandRule;
import org.apache.geode.test.junit.rules.LocatorStarterRule;

/**
 * Verifies that {@code export stack-traces --file} only writes within the working directory of the
 * locator/JMX manager, so a user holding only CLUSTER:READ can neither overwrite files elsewhere on
 * the host nor probe for their existence.
 *
 * <p>
 * {@link SimpleSecurityManager} grants a user the permissions named by its username, so the user
 * "clusterRead" holds CLUSTER:READ and nothing else.
 */
@Category({GfshTest.class, SecurityTest.class})
public class ExportStackTraceCommandSecurityIntegrationTest {
  private static final String READ_ONLY_USER = "clusterRead";
  private static final String ORIGINAL_CONTENT = "important=configuration";

  @ClassRule
  public static LocatorStarterRule locator = new LocatorStarterRule()
      .withSecurityManager(SimpleSecurityManager.class).withAutoStart();

  @Rule
  public GfshCommandRule gfsh = new GfshCommandRule();

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  /** A file outside the locator's working directory, standing in for e.g. a config file. */
  private Path victimFile;

  private Path workingDir;

  @Before
  public void setUp() throws Exception {
    victimFile = temporaryFolder.newFolder("victim").toPath().resolve("app-config.properties");
    Files.write(victimFile, ORIGINAL_CONTENT.getBytes(StandardCharsets.UTF_8));
    workingDir = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
  }

  @Test
  public void clusterReadUserCanExportWithinWorkingDir() throws Exception {
    Path target = workingDir.resolve("stacktrace_" + System.nanoTime() + ".txt");
    connectAs(READ_ONLY_USER);

    try {
      gfsh.executeAndAssertThat(exportStackTraces(target.getFileName().toString()))
          .statusIsSuccess()
          .containsOutput("stack-trace(s) exported to file");

      assertThat(new String(Files.readAllBytes(target), StandardCharsets.UTF_8))
          .startsWith(CliStrings.STACK_TRACE_FOR_MEMBER);
    } finally {
      Files.deleteIfExists(target);
    }
  }

  @Test
  public void clusterReadUserCannotOverwriteFileOutsideWorkingDirViaAbsolutePath()
      throws Exception {
    connectAs(READ_ONLY_USER);

    assertExportIsRejected(exportStackTraces(victimFile.toString()));
  }

  @Test
  public void clusterReadUserCannotOverwriteFileOutsideWorkingDirViaRelativeTraversal()
      throws Exception {
    assumeTrue("working dir and temp folder must share a root to build a relative path",
        workingDir.getRoot().equals(victimFile.getRoot()));
    String traversalPath = workingDir.relativize(victimFile).toString();
    assertThat(traversalPath).startsWith("..");

    connectAs(READ_ONLY_USER);

    assertExportIsRejected(exportStackTraces(traversalPath));
  }

  @Test
  public void clusterReadUserCannotOverwriteFileOutsideWorkingDirViaSymbolicLink()
      throws Exception {
    Path link = workingDir.resolve("link_" + System.nanoTime());
    try {
      Files.createSymbolicLink(link, victimFile.getParent());
    } catch (IOException | UnsupportedOperationException e) {
      assumeNoException("symbolic links are not supported here", e);
    }

    try {
      connectAs(READ_ONLY_USER);

      assertExportIsRejected(
          exportStackTraces(link.resolve(victimFile.getFileName()).toString()));
    } finally {
      Files.deleteIfExists(link);
    }
  }

  @Test
  public void clusterReadUserCannotProbeFileExistenceOutsideWorkingDir() throws Exception {
    connectAs(READ_ONLY_USER);

    String command = new CommandStringBuilder(CliStrings.EXPORT_STACKTRACE)
        .addOption(CliStrings.EXPORT_STACKTRACE__FILE, victimFile.toString())
        .addOption(CliStrings.EXPORT_STACKTRACE__FAIL__IF__FILE__PRESENT, "true")
        .getCommandString();

    assertExportIsRejected(command);
    assertThat(gfsh.getGfshOutput()).doesNotContain("already present");
    assertThat(gfsh.getGfshOutput().replaceAll("\\s+", ""))
        .doesNotContain(victimFile.toFile().getCanonicalPath());
  }

  /** Confirms authorization is enforced, so the tests above run with only CLUSTER:READ. */
  @Test
  public void userWithoutClusterReadIsDenied() throws Exception {
    connectAs("dataRead");

    gfsh.executeAndAssertThat(exportStackTraces(victimFile.toString()))
        .statusIsError()
        .containsOutput("not authorized for CLUSTER:READ");

    assertThat(readVictimFile()).isEqualTo(ORIGINAL_CONTENT);
  }

  private void connectAs(String user) throws Exception {
    gfsh.secureConnectAndVerify(locator.getJmxPort(), GfshCommandRule.PortType.jmxManager, user,
        user);
  }

  private static String exportStackTraces(String file) {
    return new CommandStringBuilder(CliStrings.EXPORT_STACKTRACE)
        .addOption(CliStrings.EXPORT_STACKTRACE__FILE, file)
        .getCommandString();
  }

  private void assertExportIsRejected(String command) throws Exception {
    gfsh.executeAndAssertThat(command)
        .statusIsError()
        .containsOutput("Invalid file path");

    assertThat(readVictimFile()).isEqualTo(ORIGINAL_CONTENT);
  }

  private String readVictimFile() throws Exception {
    return new String(Files.readAllBytes(victimFile), StandardCharsets.UTF_8);
  }
}
