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
package org.apache.geode.distributed.internal.membership.gms.messages;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.util.Arrays;

import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.distributed.internal.membership.api.MemberIdentifier;
import org.apache.geode.distributed.internal.membership.gms.Services;
import org.apache.geode.internal.serialization.BufferDataOutputStream;
import org.apache.geode.internal.serialization.DSFIDSerializer;
import org.apache.geode.internal.serialization.DSFIDSerializerFactory;
import org.apache.geode.internal.serialization.KnownVersion;
import org.apache.geode.test.junit.categories.MembershipTest;

@Category({MembershipTest.class})
public class InstallViewMessageJUnitTest {

  private DSFIDSerializer dsfidSerializer;

  @Before
  public void setup() {
    dsfidSerializer = new DSFIDSerializerFactory().create();
    Services.registerSerializables(dsfidSerializer);
  }

  @Test
  public void memberKeyIsReadAsWritten() throws Exception {
    final byte[] memberKey = new byte[] {1, 2, 3, 4};
    final InstallViewMessage<MemberIdentifier> message =
        new InstallViewMessage<>(null, null, 7, true);
    message.setMemberKey(memberKey);

    final InstallViewMessage<MemberIdentifier> read = read(write(message));

    assertThat(read.getMemberKey()).isEqualTo(memberKey);
    assertThat(read).isEqualTo(message);
  }

  @Test
  public void memberKeyIsNullWhenTheMessageHasNone() throws Exception {
    final InstallViewMessage<MemberIdentifier> message =
        new InstallViewMessage<>(null, null, 7, true);
    final byte[] written = write(message);
    final byte[] withoutMemberKey = Arrays.copyOf(written, written.length - 1);

    final InstallViewMessage<MemberIdentifier> read = read(withoutMemberKey);

    assertThat(read.getMemberKey()).isNull();
    assertThat(read).isEqualTo(message);
  }

  private byte[] write(final InstallViewMessage<MemberIdentifier> message) throws Exception {
    final BufferDataOutputStream out = new BufferDataOutputStream(KnownVersion.getCurrentVersion());
    message.toData(out, dsfidSerializer.createSerializationContext(out));
    return out.toByteArray();
  }

  private InstallViewMessage<MemberIdentifier> read(final byte[] bytes) throws Exception {
    final DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
    final InstallViewMessage<MemberIdentifier> message = new InstallViewMessage<>();
    message.fromData(in, dsfidSerializer.createDeserializationContext(in));
    return message;
  }
}
