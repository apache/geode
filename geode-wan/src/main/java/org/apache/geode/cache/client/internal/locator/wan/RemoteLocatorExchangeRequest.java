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
package org.apache.geode.cache.client.internal.locator.wan;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Properties;
import java.util.Set;

import org.apache.geode.DataSerializer;
import org.apache.geode.internal.serialization.DataSerializableFixedID;
import org.apache.geode.internal.serialization.DeserializationContext;
import org.apache.geode.internal.serialization.KnownVersion;
import org.apache.geode.internal.serialization.SerializationContext;

/**
 * Carries a {@link RemoteLocatorJoinRequest} or a {@link LocatorJoinMessage} together with the
 * properties of the member that sends it.
 */
public class RemoteLocatorExchangeRequest implements DataSerializableFixedID {

  private static final byte JOIN_REQUEST = 0;
  private static final byte JOIN_MESSAGE = 1;

  private Properties properties;
  private DataSerializableFixedID request;

  public RemoteLocatorExchangeRequest() {
    super();
  }

  public RemoteLocatorExchangeRequest(Properties properties, RemoteLocatorJoinRequest request) {
    this.properties = properties;
    this.request = request;
  }

  public RemoteLocatorExchangeRequest(Properties properties, LocatorJoinMessage request) {
    this.properties = properties;
    this.request = request;
  }

  public Properties getProperties() {
    return properties;
  }

  /**
   * Returns the {@link RemoteLocatorJoinRequest} or {@link LocatorJoinMessage} this request
   * carries.
   */
  public Object getRequest() {
    return request;
  }

  @Override
  public void fromData(DataInput in,
      DeserializationContext context) throws IOException, ClassNotFoundException {
    properties = new Properties();
    final int size = in.readInt();
    for (int i = 0; i < size; i++) {
      final String name = DataSerializer.readString(in);
      properties.setProperty(name, DataSerializer.readString(in));
    }
    final byte type = in.readByte();
    if (type == JOIN_REQUEST) {
      request = new RemoteLocatorJoinRequest();
    } else if (type == JOIN_MESSAGE) {
      request = new LocatorJoinMessage();
    } else {
      throw new IOException("Unexpected request type: " + type);
    }
    request.fromData(in, context);
  }

  @Override
  public void toData(DataOutput out,
      SerializationContext context) throws IOException {
    final Set<String> names = properties.stringPropertyNames();
    out.writeInt(names.size());
    for (final String name : names) {
      DataSerializer.writeString(name, out);
      DataSerializer.writeString(properties.getProperty(name), out);
    }
    out.writeByte(request instanceof LocatorJoinMessage ? JOIN_MESSAGE : JOIN_REQUEST);
    request.toData(out, context);
  }

  @Override
  public int getDSFID() {
    return DataSerializableFixedID.REMOTE_LOCATOR_EXCHANGE_REQUEST;
  }

  @Override
  public String toString() {
    return "RemoteLocatorExchangeRequest{request=" + request + "}";
  }

  @Override
  public KnownVersion[] getSerializationVersions() {
    return null;
  }
}
