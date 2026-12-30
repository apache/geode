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
package org.apache.geode.rest.internal.web.controllers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;
import org.springframework.test.context.web.GenericXmlWebContextLoader;
import org.springframework.test.context.web.WebAppConfiguration;
import org.springframework.test.context.web.WebMergedContextConfiguration;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.context.support.GenericWebApplicationContext;

import org.apache.geode.cache.execute.Function;
import org.apache.geode.cache.execute.FunctionContext;
import org.apache.geode.cache.execute.FunctionService;
import org.apache.geode.cache.internal.HttpService;
import org.apache.geode.examples.SimpleSecurityManager;
import org.apache.geode.security.ResourcePermission;
import org.apache.geode.security.ResourcePermission.Operation;
import org.apache.geode.security.ResourcePermission.Resource;
import org.apache.geode.test.junit.rules.ServerStarterRule;

/**
 * Verifies that {@link FunctionAccessController} passes the same arguments to
 * {@link Function#getRequiredPermissions(String, Object)} and to the function execution.
 */
@RunWith(SpringJUnit4ClassRunner.class)
@ContextConfiguration(locations = {"classpath*:WEB-INF/geode-servlet.xml"},
    loader = FunctionAccessControllerArgumentsTest.ContextLoader.class)
@WebAppConfiguration
public class FunctionAccessControllerArgumentsTest {

  private static final String READ_USER = "dataRead";
  private static final String DATA_USER = "data";

  private static final String NO_ARGUMENTS = "[]";
  private static final String ONE_ARGUMENT = "[{\"@type\": \"String\", \"@value\": \"first\"}]";
  private static final String TWO_ARGUMENTS = "[{\"@type\": \"String\", \"@value\": \"first\"},"
      + "{\"@type\": \"String\", \"@value\": \"second\"}]";

  @ClassRule
  public static ServerStarterRule rule = new ServerStarterRule()
      .withProperty("log-level", "warn")
      .withSecurityManager(SimpleSecurityManager.class)
      .withAutoStart();

  @Autowired
  private WebApplicationContext webApplicationContext;

  private MockMvc mockMvc;

  @BeforeClass
  public static void registerFunction() {
    FunctionService.registerFunction(new ArgumentRecordingFunction());
  }

  @AfterClass
  public static void unregisterFunction() {
    FunctionService.unregisterFunction(ArgumentRecordingFunction.ID);
  }

  @Before
  public void setUp() {
    mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext)
        .apply(springSecurity())
        .build();
    ArgumentRecordingFunction.reset();
  }

  @Test
  public void executesWithTheArgumentsUsedForRequiredPermissions_noArguments() throws Exception {
    execute(DATA_USER, NO_ARGUMENTS);

    assertExecutedWithTheArgumentsUsedForRequiredPermissions();
  }

  @Test
  public void executesWithTheArgumentsUsedForRequiredPermissions_oneArgument() throws Exception {
    execute(DATA_USER, ONE_ARGUMENT);

    assertExecutedWithTheArgumentsUsedForRequiredPermissions();
  }

  @Test
  public void executesWithTheArgumentsUsedForRequiredPermissions_twoArguments() throws Exception {
    execute(DATA_USER, TWO_ARGUMENTS);

    assertExecutedWithTheArgumentsUsedForRequiredPermissions();
  }

  @Test
  public void stringArgumentIsNotExecutedForAUserWithoutWritePermission() throws Exception {
    execute(READ_USER, ONE_ARGUMENT);

    assertThat(ArgumentRecordingFunction.executed)
        .noneMatch(argument -> argument instanceof String);
  }

  @Test
  public void stringArgumentIsExecutedForAUserWithReadAndWritePermission() throws Exception {
    execute(DATA_USER, ONE_ARGUMENT);

    assertThat(ArgumentRecordingFunction.executed).hasSize(1);
  }

  private void execute(String user, String arguments) throws Exception {
    mockMvc.perform(post("/v1/functions/" + ArgumentRecordingFunction.ID)
        .with(httpBasic(user, user))
        .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON)
        .contentType(MediaType.APPLICATION_JSON)
        .content(arguments));
  }

  private static void assertExecutedWithTheArgumentsUsedForRequiredPermissions() {
    assertThat(ArgumentRecordingFunction.checked).hasSize(1);
    assertThat(ArgumentRecordingFunction.executed).hasSize(1);

    Object checked = ArgumentRecordingFunction.checked.get(0).value;
    Object executed = ArgumentRecordingFunction.executed.get(0);
    assertThat(Objects.deepEquals(executed, checked))
        .as("executed with <%s>, required permissions computed for <%s>", describe(executed),
            describe(checked))
        .isTrue();
  }

  private static String describe(Object argument) {
    return argument instanceof Object[] ? "Object[] " + java.util.Arrays.deepToString(
        (Object[]) argument) : String.valueOf(argument);
  }

  /**
   * Requires {@code DATA:WRITE} for a String argument and {@code DATA:READ} for any other, and
   * records the arguments it is given.
   */
  static class ArgumentRecordingFunction implements Function<Object> {
    static final String ID = "ArgumentRecordingFunction";

    static final List<Holder> checked = new CopyOnWriteArrayList<>();
    static final List<Object> executed = new CopyOnWriteArrayList<>();

    static void reset() {
      checked.clear();
      executed.clear();
    }

    @Override
    public String getId() {
      return ID;
    }

    @Override
    public Collection<ResourcePermission> getRequiredPermissions(String regionName, Object args) {
      checked.add(new Holder(args));
      Operation operation = args instanceof String ? Operation.WRITE : Operation.READ;
      return Collections.singletonList(new ResourcePermission(Resource.DATA, operation));
    }

    @Override
    public void execute(FunctionContext<Object> context) {
      Object args = context.getArguments();
      executed.add(args == null ? new Object[0] : args);
      context.getResultSender().lastResult("done");
    }
  }

  /** Lets a null argument be stored in a list. */
  static class Holder {
    final Object value;

    Holder(Object value) {
      this.value = value;
    }
  }

  static class ContextLoader extends GenericXmlWebContextLoader {
    @Override
    protected void loadBeanDefinitions(GenericWebApplicationContext context,
        WebMergedContextConfiguration webMergedConfig) {
      super.loadBeanDefinitions(context, webMergedConfig);
      context.getServletContext().setAttribute(
          HttpService.SECURITY_SERVICE_SERVLET_CONTEXT_PARAM,
          rule.getCache().getSecurityService());
    }
  }
}
