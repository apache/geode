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

import static org.apache.geode.cache.lucene.test.LuceneTestUtilities.INDEX_NAME;
import static org.apache.geode.cache.lucene.test.LuceneTestUtilities.REGION_NAME;
import static org.apache.geode.test.awaitility.GeodeAwaitility.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.Query;
import org.junit.Test;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.lucene.internal.CreateRegionProcessorForLucene;
import org.apache.geode.cache.lucene.internal.LuceneIndexFactoryImpl;
import org.apache.geode.cache.lucene.internal.LuceneServiceImpl;
import org.apache.geode.cache.partition.PartitionRegionHelper;
import org.apache.geode.distributed.ConfigurationProperties;
import org.apache.geode.distributed.internal.ClusterDistributionManager;
import org.apache.geode.distributed.internal.DistributionMessage;
import org.apache.geode.distributed.internal.DistributionMessageObserver;
import org.apache.geode.distributed.internal.membership.InternalDistributedMember;
import org.apache.geode.internal.cache.PartitionedRegion;
import org.apache.geode.pdx.PdxInstance;
import org.apache.geode.test.dunit.AsyncInvocation;
import org.apache.geode.test.dunit.SerializableRunnableIF;

public class LuceneVectorIndexDistributedTest extends LuceneQueriesAccessorBase {
  private static CountDownLatch allowRejection;
  private static final String EMBEDDING = "embedding";

  @Override
  public Properties getDistributedSystemProperties() {
    Properties properties = super.getDistributedSystemProperties();
    String key = ConfigurationProperties.SERIALIZABLE_OBJECT_FILTER;
    properties.setProperty(key, properties.getProperty(key) + ";" + getClass().getName() + "*");
    return properties;
  }

  @Test
  public void queriesBothStoresFromAnAccessorAndDropsAnInvalidReplacement() {
    SerializableRunnableIF defineIndex = () -> defineIndex(getCache(), 2);
    dataStore1.invoke(() -> initDataStore(defineIndex, RegionTestableType.PARTITION));
    dataStore2.invoke(() -> initDataStore(defineIndex, RegionTestableType.PARTITION));
    accessor.invoke(() -> initAccessor(defineIndex, RegionTestableType.PARTITION));

    accessor.invoke(() -> {
      Cache cache = getCache();
      Region<Integer, PdxInstance> region = cache.getRegion(REGION_NAME);
      for (int key = 0; key < NUM_BUCKETS; key++) {
        region.put(key, entry(cache, new float[] {1, key}));
      }
    });
    dataStore1.invoke(() -> {
      assertThat(PartitionRegionHelper.getLocalPrimaryData(getCache().getRegion(REGION_NAME))
          .keySet()).isNotEmpty();
    });
    dataStore2.invoke(() -> {
      assertThat(PartitionRegionHelper.getLocalPrimaryData(getCache().getRegion(REGION_NAME))
          .keySet()).isNotEmpty();
    });

    accessor.invoke(() -> {
      Cache cache = getCache();
      LuceneService service = LuceneServiceProvider.get(cache);
      LuceneQuery<Integer, PdxInstance> query = service.createLuceneQueryFactory().setLimit(2)
          .create(INDEX_NAME, REGION_NAME, new Provider());
      assertThat(service.waitUntilFlushed(INDEX_NAME, REGION_NAME, 30, TimeUnit.SECONDS)).isTrue();
      assertThat(query.findKeys()).containsExactly(0, 1);

      cache.<Integer, PdxInstance>getRegion(REGION_NAME).put(0, entry(cache, new float[] {1}));
      assertThat(service.waitUntilFlushed(INDEX_NAME, REGION_NAME, 30, TimeUnit.SECONDS)).isTrue();
      assertThat(query.findKeys()).containsExactly(1, 2);
    });
  }

  @Test
  public void rejectsAJoiningStoreWithAnIncompatibleVectorDimension() {
    SerializableRunnableIF original = () -> defineIndex(getCache(), 2);
    dataStore1.invoke(() -> initDataStore(original, RegionTestableType.PARTITION));
    dataStore2.invoke(() -> {
      assertThatThrownBy(
          () -> initDataStore(() -> defineIndex(getCache(), 3), RegionTestableType.PARTITION))
              .isInstanceOf(IllegalStateException.class).hasMessageContaining("dimension");
    });
  }

  @Test
  public void failedExchangeRestoresTheProfileOnCompatiblePeersAndAllowsSameNameRetry()
      throws Exception {
    dataStore1.invoke(() -> initDataStore(RegionTestableType.PARTITION));
    dataStore2.invoke(() -> initDataStore(RegionTestableType.PARTITION));
    accessor.invoke(() -> initAccessor(RegionTestableType.PARTITION));
    InternalDistributedMember store1Member = dataStore1.invoke(
        () -> (InternalDistributedMember) getCache().getDistributedSystem().getDistributedMember());
    AsyncInvocation<Void> createStore1 = dataStore1.invokeAsync(() -> createOnExistingRegion(2));
    accessor.invoke(() -> {
      PartitionedRegion region = (PartitionedRegion) getCache().getRegion(REGION_NAME);
      await().untilAsserted(() -> assertThat(region.getRegionAdvisor().getProfile(store1Member))
          .extracting("cacheServiceProfiles").asList().hasSize(1));
    });
    InternalDistributedMember candidate = dataStore2.invoke(
        () -> (InternalDistributedMember) getCache().getDistributedSystem().getDistributedMember());
    dataStore1.invoke(() -> {
      allowRejection = new CountDownLatch(1);
      DistributionMessageObserver.setInstance(new DistributionMessageObserver() {
        @Override
        public void beforeProcessMessage(ClusterDistributionManager dm, DistributionMessage msg) {
          if (msg instanceof CreateRegionProcessorForLucene.CreateRegionMessage) {
            try {
              allowRejection.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        }
      });
    });
    AsyncInvocation<Void> attempt = dataStore2.invokeAsync(() -> {
      assertThatThrownBy(() -> createOnExistingRegion(3))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("dimension");
      LuceneServiceImpl service = (LuceneServiceImpl) LuceneServiceProvider.get(getCache());
      assertThat(service.getDefinedIndex(INDEX_NAME, REGION_NAME)).isNull();
      assertThat(service.getIndex(INDEX_NAME, REGION_NAME)).isNull();
    });
    try {
      // Observe the candidate on the compatible peer before allowing the other store to reject it.
      accessor.invoke(() -> {
        PartitionedRegion region = (PartitionedRegion) getCache().getRegion(REGION_NAME);
        await().untilAsserted(() -> assertThat(region.getRegionAdvisor().getProfile(candidate))
            .extracting("cacheServiceProfiles").asList().hasSize(1));
      });
    } finally {
      dataStore1.invoke(() -> {
        allowRejection.countDown();
        DistributionMessageObserver.setInstance(null);
      });
    }
    attempt.await();
    accessor.invoke(() -> {
      PartitionedRegion region = (PartitionedRegion) getCache().getRegion(REGION_NAME);
      assertThat(region.getRegionAdvisor().getProfile(candidate))
          .extracting("cacheServiceProfiles").isEqualTo(Collections.emptyList());
    });
    dataStore2.invoke(() -> createOnExistingRegion(2));
    createStore1.await();
    accessor.invoke(() -> createOnExistingRegion(2));
    accessor.invoke(() -> {
      Cache cache = getCache();
      cache.getRegion(REGION_NAME).put(0, entry(cache, new float[] {1, 0}));
      LuceneService service = LuceneServiceProvider.get(cache);
      assertThat(service.waitUntilFlushed(INDEX_NAME, REGION_NAME, 30, TimeUnit.SECONDS)).isTrue();
      assertThat(service.createLuceneQueryFactory()
          .<Integer, PdxInstance>create(INDEX_NAME, REGION_NAME, new Provider())
          .findKeys()).containsExactly(0);
    });
  }

  private void createOnExistingRegion(int dimension) {
    LuceneIndexFactoryImpl factory =
        (LuceneIndexFactoryImpl) LuceneServiceProvider.get(getCache()).createIndexFactory();
    factory.addVectorField(EMBEDDING, dimension, VectorSimilarityFunction.COSINE);
    factory.create(INDEX_NAME, REGION_NAME, true);
  }

  private static void defineIndex(Cache cache, int dimension) {
    LuceneServiceProvider.get(cache).createIndexFactory()
        .addVectorField(EMBEDDING, dimension, VectorSimilarityFunction.COSINE)
        .create(INDEX_NAME, REGION_NAME);
  }

  private static PdxInstance entry(Cache cache, float[] values) {
    return cache.createPdxInstanceFactory("SearchDocument").writeFloatArray(EMBEDDING, values)
        .create();
  }

  private static class Provider implements LuceneQueryProvider {
    private static final long serialVersionUID = 1L;

    @Override
    public Query getQuery(LuceneIndex index) {
      return new KnnFloatVectorQuery(EMBEDDING, new float[] {1, 0}, 2);
    }
  }
}
