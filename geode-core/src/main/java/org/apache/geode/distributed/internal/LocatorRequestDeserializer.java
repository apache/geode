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
package org.apache.geode.distributed.internal;

import java.io.DataInput;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import org.apache.geode.annotations.Immutable;
import org.apache.geode.cache.client.internal.locator.ClientConnectionRequest;
import org.apache.geode.cache.client.internal.locator.ClientReplacementRequest;
import org.apache.geode.cache.client.internal.locator.GetAllServersRequest;
import org.apache.geode.cache.client.internal.locator.LocatorListRequest;
import org.apache.geode.cache.client.internal.locator.LocatorStatusRequest;
import org.apache.geode.cache.client.internal.locator.QueueConnectionRequest;
import org.apache.geode.distributed.internal.membership.gms.locator.FindCoordinatorRequest;
import org.apache.geode.distributed.internal.membership.gms.locator.GetViewRequest;
import org.apache.geode.distributed.internal.tcpserver.InfoRequest;
import org.apache.geode.distributed.internal.tcpserver.ShutdownRequest;
import org.apache.geode.distributed.internal.tcpserver.VersionRequest;
import org.apache.geode.internal.InternalDataSerializer;
import org.apache.geode.internal.admin.remote.DistributionLocatorId;
import org.apache.geode.internal.serialization.ObjectDeserializer;
import org.apache.geode.management.internal.JmxManagerLocatorRequest;
import org.apache.geode.management.internal.configuration.messages.ClusterManagementServiceInfoRequest;
import org.apache.geode.management.internal.configuration.messages.SharedConfigurationStatusRequest;

/**
 * Reads the request a locator receives on its server port. A request is read only for the locator
 * request types listed in {@link #EXPECTED_REQUEST_CLASS_NAMES}, whether it is carried as a
 * {@link org.apache.geode.internal.serialization.DataSerializableFixedID} fixed id or names its
 * class on the wire. A request of any other type is rejected.
 *
 * <p>
 * When a new locator request type is added, its class name must be added to
 * {@link #EXPECTED_REQUEST_CLASS_NAMES}.
 */
public class LocatorRequestDeserializer implements ObjectDeserializer {

  @Immutable
  private static final Set<String> EXPECTED_REQUEST_CLASS_NAMES =
      Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
          InfoRequest.class.getName(),
          ShutdownRequest.class.getName(),
          VersionRequest.class.getName(),
          SharedConfigurationStatusRequest.class.getName(),
          ClusterManagementServiceInfoRequest.class.getName(),
          LocatorListRequest.class.getName(),
          ClientConnectionRequest.class.getName(),
          QueueConnectionRequest.class.getName(),
          ClientReplacementRequest.class.getName(),
          GetAllServersRequest.class.getName(),
          LocatorStatusRequest.class.getName(),
          JmxManagerLocatorRequest.class.getName(),
          GetViewRequest.class.getName(),
          FindCoordinatorRequest.class.getName(),
          // Request types contributed by the WAN module, named directly
          // to avoid a dependency on that module.
          "org.apache.geode.cache.client.internal.locator.wan.RemoteLocatorRequest",
          "org.apache.geode.cache.client.internal.locator.wan.RemoteLocatorJoinRequest",
          "org.apache.geode.cache.client.internal.locator.wan.RemoteLocatorPingRequest",
          "org.apache.geode.cache.client.internal.locator.wan.LocatorJoinMessage",
          "org.apache.geode.cache.client.internal.locator.wan.RemoteLocatorExchangeRequest",
          // Types carried within those requests.
          DistributionLocatorId.class.getName(),
          InetAddress.class.getName(),
          Inet4Address.class.getName(),
          Inet6Address.class.getName(),
          byte[].class.getName())));

  @Override
  @SuppressWarnings("unchecked")
  public <T> T readObject(DataInput input) throws IOException, ClassNotFoundException {
    return (T) InternalDataSerializer.readRequestObject(input,
        EXPECTED_REQUEST_CLASS_NAMES::contains);
  }

  @Override
  public void invokeFromData(Object ds, DataInput in) throws IOException, ClassNotFoundException {
    InternalDataSerializer.invokeFromData(ds, in);
  }
}
