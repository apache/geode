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
package org.apache.geode.internal.cache;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import org.apache.geode.distributed.internal.ClusterDistributionManager;
import org.apache.geode.distributed.internal.ReplyException;
import org.apache.geode.distributed.internal.membership.InternalDistributedMember;
import org.apache.geode.internal.cache.CacheDistributionAdvisor.CacheProfile;
import org.apache.geode.internal.cache.CreateRegionProcessor.CreateRegionMessage;
import org.apache.geode.internal.cache.CreateRegionProcessor.CreateRegionReplyMessage;
import org.apache.geode.internal.cache.CreateRegionProcessor.CreateRegionReplyProcessor;
import org.apache.geode.internal.serialization.KnownVersion;
import org.apache.geode.test.fake.Fakes;

public class CreateRegionProcessorTest {
  private final InternalDistributedMember peer = new InternalDistributedMember("localhost", 23456);
  private final PartitionedRegion region = mock(PartitionedRegion.class);
  private final CacheServiceProfile service = mock(CacheServiceProfile.class);
  private final GemFireCacheImpl cache = Fakes.cache();

  @Before
  public void setUp() {
    peer.setVersionForTest(KnownVersion.GEODE_1_16_0);
    when(region.getCache()).thenReturn(cache);
    when(region.getFullPath()).thenReturn("/R");
    when(region.getCacheServiceProfiles()).thenReturn(singletonMap("service", service));
    when(service.checkMemberCompatibility("/R", peer)).thenReturn("unsupported host");
  }

  @Test
  public void inboundMessageRejectsIncompatibleMemberBeforeInstallingItsProfile() {
    ClusterDistributionManager dm = (ClusterDistributionManager) cache.getDistributionManager();
    when(cache.getRegion("/R")).thenReturn(region);
    CreateRegionMessage message = new CreateRegionMessage();
    message.regionPath = "/R";
    message.setSender(peer);
    message.profile = mock(CacheProfile.class);
    message.process(dm);
    ArgumentCaptor<CreateRegionReplyMessage> reply =
        ArgumentCaptor.forClass(CreateRegionReplyMessage.class);
    verify(dm).putOutgoing(reply.capture());
    verify(region, never()).getDistributionAdvisor();
    assertThat(reply.getValue().getException().getCause()).isInstanceOf(IllegalStateException.class)
        .hasMessage("unsupported host");
    verify(region, never()).getCacheDistributionAdvisor();
  }

  @Test
  public void incompatibleProfileReplyIsAccountedForWithoutInstallingRegionOrBuckets() {
    CreateRegionReplyProcessor processor =
        new CreateRegionProcessor(region).new CreateRegionReplyProcessor(singleton(peer));
    when(region.getCacheServiceProfiles()).thenReturn(emptyMap());
    CreateRegionReplyMessage reply = new CreateRegionReplyMessage();
    reply.profile = mock(CacheProfile.class);
    reply.setSender(peer);
    processor.process(reply);
    assertThat(processor).extracting("members").isEqualTo(new InternalDistributedMember[] {null});
    assertThatThrownBy(() -> processor.waitForRepliesUninterruptibly(1000))
        .isInstanceOf(ReplyException.class).hasCauseInstanceOf(IllegalStateException.class);
    verify(region, never()).getCacheDistributionAdvisor();
  }

  @Test
  public void nullProfileReplyCompletesWithoutApplyingHostRequirements() {
    CreateRegionReplyProcessor processor =
        new CreateRegionProcessor(region).new CreateRegionReplyProcessor(singleton(peer));
    CreateRegionReplyMessage reply = new CreateRegionReplyMessage();
    reply.setSender(peer);
    processor.process(reply);
    assertThat(processor.waitForRepliesUninterruptibly(1000)).isTrue();
    verify(service, never()).checkMemberCompatibility("/R", peer);
    verify(region, never()).getCacheDistributionAdvisor();
  }
}
