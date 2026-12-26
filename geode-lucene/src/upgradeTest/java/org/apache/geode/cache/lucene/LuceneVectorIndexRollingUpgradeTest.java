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
package org.apache.geode.cache.lucene;

import static org.apache.geode.distributed.ConfigurationProperties.SERIALIZABLE_OBJECT_FILTER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.Query;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionShortcut;
import org.apache.geode.cache.lucene.internal.LuceneIndexFactoryImpl;
import org.apache.geode.cache.lucene.internal.LuceneServiceImpl;
import org.apache.geode.cache.partition.PartitionRegionHelper;
import org.apache.geode.internal.AvailablePortHelper;
import org.apache.geode.internal.GemFireVersion;
import org.apache.geode.test.dunit.Host;
import org.apache.geode.test.dunit.NetworkUtils;
import org.apache.geode.test.dunit.VM;
import org.apache.geode.test.version.VersionManager;

public class LuceneVectorIndexRollingUpgradeTest extends LuceneSearchWithRollingUpgradeTestBase {
  private static final String OLD = "2.0.4";
  private static final String REGION = "R";
  private static final String INDEX = "idx";
  private static final String BOUNDARY =
      "requires Apache Geode 2.1 or later on every member hosting the region";

  private VM locator;
  private VM oldHost;
  private VM current;
  private Properties serverProperties;

  @Before
  public void connectOldHostBeforeRollingLocator() {
    Host host = Host.getHost(0);
    int[] ports = AvailablePortHelper.getRandomAvailableTCPPorts(1);
    String hostName = NetworkUtils.getServerHostName(host);
    String address = getLocatorString(ports);
    serverProperties = getSystemProperties(ports);
    serverProperties.setProperty(SERIALIZABLE_OBJECT_FILTER, Provider.class.getName());
    locator = host.getVM(OLD, 0);
    locator.invoke(
        invokeStartLocator(hostName, ports[0], getTestMethodName(), address, new Properties()));
    oldHost = host.getVM(OLD, 1);
    oldHost.invoke(invokeCreateCache(serverProperties));
    oldHost.invoke(() -> {
      assertThat(GemFireVersion.getGemFireVersion()).isEqualTo(OLD);
      assertVersion(cache, (short) 160);
    });
    locator = rollLocatorToCurrent(locator, hostName, ports[0], getTestMethodName(), address);
    current = host.getVM(VersionManager.CURRENT_VERSION, 2);
    current.invoke(invokeCreateCache(serverProperties));
    current.invoke(() -> assertVersion(cache, (short) 170));
  }

  @After
  public void closeMembers() {
    for (VM server : new VM[] {current, oldHost}) {
      if (server != null) {
        invokeRunnableInVMs(true, invokeCloseCache(), server);
      }
    }
    if (locator != null) {
      invokeRunnableInVMs(true, invokeStopLocator(), locator);
    }
  }

  @Test
  public void mixedIndexCannotJoinOldLexicalIndexUntilHostRolls() {
    assertJoiningCurrentHostRejected(true);
  }

  @Test
  public void vectorOnlyIndexCannotJoinOldRegionUntilHostRolls() {
    assertJoiningCurrentHostRejected(false);
  }

  private void assertJoiningCurrentHostRejected(boolean mixed) {
    oldHost.invoke(() -> {
      if (mixed) {
        service().createIndexFactory().addField("status").create(INDEX, REGION);
      }
      createRegion(RegionShortcut.PARTITION);
    });
    current.invoke(() -> {
      defineIndex(mixed);
      assertThatThrownBy(() -> createRegion(RegionShortcut.PARTITION))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining(BOUNDARY);
      assertThat(((Cache) cache).getRegion(REGION)).isNull();
    });
    rollOldHost();
    oldHost.invoke(() -> {
      defineIndex(mixed);
      createRegion(RegionShortcut.PARTITION);
    });
    // The listener for the failed create must initialize the index on this retry.
    current.invoke(() -> createRegion(RegionShortcut.PARTITION));
    verifyQueryAcrossBothStores();
  }

  @Test
  public void alreadyConnectedOldStoreCannotHostVectorRegion() {
    assertOldHostRejected(RegionShortcut.PARTITION);
  }

  @Test
  public void alreadyConnectedOldAccessorCannotHostVectorRegion() {
    assertOldHostRejected(RegionShortcut.PARTITION_PROXY);
  }

  private void assertOldHostRejected(RegionShortcut shortcut) {
    current.invoke(() -> {
      defineIndex(false);
      createRegion(RegionShortcut.PARTITION);
    });
    oldHost.invoke(() -> {
      assertThatThrownBy(() -> createRegion(shortcut)).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(BOUNDARY);
      assertThat(((Cache) cache).getRegion(REGION)).isNull();
    });
  }

  @Test
  public void unrelatedOldMemberAllowsVectorRegionCreation() {
    oldHost.invoke(() -> {
      ((Cache) cache).createRegionFactory(RegionShortcut.PARTITION).create("unrelated");
    });
    current.invoke(() -> {
      defineIndex(false);
      createRegion(RegionShortcut.PARTITION);
      assertThat(service().getIndex(INDEX, REGION).getVectorFields()).hasSize(1);
    });
  }

  @Test
  public void existingRegionReportsOldAccessorBeforeGenericVersionMismatch() {
    oldHost.invoke(() -> createRegion(RegionShortcut.PARTITION_PROXY));
    current.invoke(() -> {
      createRegion(RegionShortcut.PARTITION);
      LuceneIndexFactoryImpl factory = (LuceneIndexFactoryImpl) service().createIndexFactory();
      factory.addVectorField("embedding", 2, VectorSimilarityFunction.COSINE);
      assertThatThrownBy(() -> factory.create(INDEX, REGION, true))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining(BOUNDARY);
      assertThat(((LuceneServiceImpl) service()).getDefinedIndex(INDEX, REGION)).isNull();
    });
  }

  private void rollOldHost() {
    oldHost.invoke(invokeCloseCache());
    oldHost = Host.getHost(0).getVM(VersionManager.CURRENT_VERSION, oldHost.getId());
    oldHost.invoke(invokeCreateCache(serverProperties));
    oldHost.invoke(() -> assertVersion(cache, (short) 170));
  }

  private static void createRegion(RegionShortcut shortcut) {
    ((Cache) cache).createRegionFactory(shortcut).create(REGION);
  }

  private static LuceneService service() {
    return LuceneServiceProvider.get((Cache) cache);
  }

  private static void defineIndex(boolean mixed) {
    LuceneIndexFactory factory = service().createIndexFactory();
    if (mixed) {
      factory.addField("status");
    }
    factory.addVectorField(LuceneService.REGION_VALUE_FIELD, 2, VectorSimilarityFunction.COSINE)
        .create(INDEX, REGION);
  }

  private void verifyQueryAcrossBothStores() {
    current.invoke(() -> {
      Region<Integer, float[]> region = ((Cache) cache).getRegion(REGION);
      PartitionRegionHelper.assignBucketsToPartitions(region);
      IntStream.range(0, 113).forEach(key -> region.put(key, new float[] {1, key}));
      assertThat(service().waitUntilFlushed(INDEX, REGION, 60, TimeUnit.SECONDS)).isTrue();
    });
    for (VM store : new VM[] {current, oldHost}) {
      store.invoke(() -> {
        Region<Integer, float[]> region = ((Cache) cache).getRegion(REGION);
        assertThat(PartitionRegionHelper.getLocalPrimaryData(region).keySet()).isNotEmpty();
        LuceneQuery<Integer, float[]> query = service().createLuceneQueryFactory().setLimit(113)
            .create(INDEX, REGION, new Provider());
        assertThat(query.findKeys()).containsExactlyInAnyOrderElementsOf(region.keySet());
      });
    }
  }

  private static class Provider implements LuceneQueryProvider {
    private static final long serialVersionUID = 1L;

    @Override
    public Query getQuery(LuceneIndex index) {
      return new KnnFloatVectorQuery(LuceneService.REGION_VALUE_FIELD, new float[] {1, 0}, 113);
    }
  }
}
