/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to you under the Apache License, Version 2.0 (the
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

package org.apache.geode.cache.lucene.internal.distributed;

import static org.apache.geode.cache.Region.SEPARATOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene912.Lucene912Codec;
import org.apache.lucene.codecs.lucene99.Lucene99HnswScalarQuantizedVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SearcherManager;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.Bits;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.mockito.ArgumentCaptor;

import org.apache.geode.CancelCriterion;
import org.apache.geode.cache.Operation;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.asyncqueue.AsyncEvent;
import org.apache.geode.cache.execute.ResultSender;
import org.apache.geode.cache.lucene.LuceneIndexNotFoundException;
import org.apache.geode.cache.lucene.LuceneSerializer;
import org.apache.geode.cache.lucene.internal.InternalLuceneService;
import org.apache.geode.cache.lucene.internal.LuceneEventListener;
import org.apache.geode.cache.lucene.internal.LuceneIndexImpl;
import org.apache.geode.cache.lucene.internal.LuceneIndexStats;
import org.apache.geode.cache.lucene.internal.PartitionedRepositoryManager;
import org.apache.geode.cache.lucene.internal.repository.IndexRepository;
import org.apache.geode.cache.lucene.internal.repository.IndexRepositoryImpl;
import org.apache.geode.cache.lucene.internal.repository.IndexResultCollector;
import org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil;
import org.apache.geode.cache.lucene.internal.vector.CanonicalKeyOrder;
import org.apache.geode.cache.lucene.internal.vector.Tier0VectorBucketListener;
import org.apache.geode.cache.lucene.internal.vector.Tier0VectorDeltaBuffer;
import org.apache.geode.cache.lucene.internal.vector.Tier0VectorRegistry;
import org.apache.geode.cache.lucene.internal.vector.VectorSimilarityScorer;
import org.apache.geode.cache.partition.PartitionListener;
import org.apache.geode.distributed.internal.membership.InternalDistributedMember;
import org.apache.geode.internal.cache.BucketAdvisor;
import org.apache.geode.internal.cache.BucketNotFoundException;
import org.apache.geode.internal.cache.BucketRegion;
import org.apache.geode.internal.cache.CachePerfStats;
import org.apache.geode.internal.cache.EntryEventImpl;
import org.apache.geode.internal.cache.EntrySnapshot;
import org.apache.geode.internal.cache.EventID;
import org.apache.geode.internal.cache.InternalCache;
import org.apache.geode.internal.cache.KeyInfo;
import org.apache.geode.internal.cache.PartitionedRegion;
import org.apache.geode.internal.cache.PartitionedRegionDataStore;
import org.apache.geode.internal.cache.PrimaryBucketException;
import org.apache.geode.internal.cache.RegionEntry;
import org.apache.geode.internal.cache.RegionMap;
import org.apache.geode.internal.cache.entries.VersionedThinRegionEntryHeapObjectKey;
import org.apache.geode.internal.cache.execute.InternalFunctionInvocationTargetException;
import org.apache.geode.internal.cache.execute.InternalRegionFunctionContext;
import org.apache.geode.internal.cache.versions.ConcurrentCacheModificationException;
import org.apache.geode.internal.cache.versions.RegionVersionVector;
import org.apache.geode.internal.cache.versions.VMVersionTag;
import org.apache.geode.internal.cache.wan.GatewaySenderEventImpl;
import org.apache.geode.test.junit.categories.LuceneTest;

@Category({LuceneTest.class})
public class DistributedHybridKnnFunctionJUnitTest {

  private static final String REGION_PATH = SEPARATOR + "vectors";
  private static final String INDEX_NAME = "vecIndex";
  private static final String VECTOR_FIELD = "embedding";

  private InternalCache mockCache;
  private InternalRegionFunctionContext mockContext;
  private ResultSender<TopEntriesCollector> mockResultSender;
  private Region<Object, Object> mockRegion;
  private InternalLuceneService mockService;
  private LuceneIndexImpl mockIndex;
  private LuceneIndexStats mockStats;
  private PartitionedRepositoryManager mockRepoManager;
  private IndexRepository mockRepoBucket0;
  private IndexRepository mockRepoBucket1;

  @Before
  @SuppressWarnings("unchecked")
  public void setUp() throws Exception {
    mockCache = mock(InternalCache.class);
    CancelCriterion cancelCriterion = mock(CancelCriterion.class);
    when(mockCache.getCancelCriterion()).thenReturn(cancelCriterion);

    mockContext = mock(InternalRegionFunctionContext.class);
    mockResultSender = mock(ResultSender.class);
    mockRegion = mock(Region.class);
    mockService = mock(InternalLuceneService.class);
    mockIndex = mock(LuceneIndexImpl.class);
    mockStats = mock(LuceneIndexStats.class);
    mockRepoManager = mock(PartitionedRepositoryManager.class);
    mockRepoBucket0 = mock(IndexRepository.class);
    mockRepoBucket1 = mock(IndexRepository.class);
    wireRealDefaultQueryMethods(mockRepoBucket0);
    wireRealDefaultQueryMethods(mockRepoBucket1);

    when(mockContext.getCache()).thenReturn(mockCache);
    when(mockContext.getDataSet()).thenReturn(mockRegion);
    when(mockContext.getResultSender()).thenReturn(mockResultSender);
    when(mockRegion.getFullPath()).thenReturn(REGION_PATH);
    when(mockCache.getService(InternalLuceneService.class)).thenReturn(mockService);
    when(mockService.getIndex(INDEX_NAME, REGION_PATH)).thenReturn(mockIndex);
    when(mockIndex.getRepositoryManager()).thenReturn(mockRepoManager);
    when(mockIndex.getIndexStats()).thenReturn(mockStats);
    when(mockIndex.getAnalyzer()).thenReturn(new StandardAnalyzer());
  }

  private static void wireRealDefaultQueryMethods(IndexRepository mockRepo) throws IOException {
    doCallRealMethod().when(mockRepo).query(any(), anyInt(), any(), nullable(Runnable.class));
    doCallRealMethod().when(mockRepo).queryWithFp32Rerank(
        any(), anyInt(), anyInt(), any(), any(), any(), any(), nullable(Runnable.class));
    when(mockRepo.tryQueryAtEpoch(anyLong(), any(), anyInt(), any())).thenCallRealMethod();
    when(mockRepo.tryQueryAtEpoch(anyLong(), any(), anyInt(), any(), nullable(Runnable.class)))
        .thenCallRealMethod();
    when(mockRepo.tryQueryWithFp32RerankAtEpoch(
        anyLong(), any(), anyInt(), anyInt(), any(), any(), any(), any())).thenCallRealMethod();
    when(mockRepo.tryQueryWithFp32RerankAtEpoch(anyLong(), any(), anyInt(), anyInt(), any(), any(),
        any(), any(), nullable(Runnable.class))).thenCallRealMethod();
  }

  @After
  public void tearDown() {
    IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(null);
    Tier0VectorBucketListener.setBeforeRecordPutHookForTest(null);
    Tier0VectorBucketListener.setBeforeRecordDestroyHookForTest(null);
    Tier0VectorRegistry.removeCache(mockCache);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void executesMultiBucketHybridQueryUnionsTier0AndMasksTombstones() throws Exception {
    Map<Integer, IndexRepository> reposByBucket = new LinkedHashMap<>();
    reposByBucket.put(0, mockRepoBucket0);
    reposByBucket.put(1, mockRepoBucket1);
    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenReturn(reposByBucket);

    // Lucene bucket 0 has k_tomb (highest stale score), k_sup (superseded), and k_l0
    doAnswer(inv -> {
      IndexResultCollector c = inv.getArgument(2);
      c.collect("k_tomb", 0.99f);
      c.collect("k_sup", 0.95f);
      c.collect("k_l0", 0.80f);
      return null;
    }).when(mockRepoBucket0).query(any(Query.class), anyInt(), any(IndexResultCollector.class));

    // Lucene bucket 1 has k_l1
    doAnswer(inv -> {
      IndexResultCollector c = inv.getArgument(2);
      c.collect("k_l1", 0.88f);
      return null;
    }).when(mockRepoBucket1).query(any(Query.class), anyInt(), any(IndexResultCollector.class));

    // Register Tier-0 mutations on bucket 0 and bucket 1
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    registry.recordDestroy(REGION_PATH, INDEX_NAME, 0, "k_tomb");
    // Supersede k_sup with orthogonal vector (score 0.5 under Lucene COSINE = (1+0)/2)
    registry.recordPut(REGION_PATH, INDEX_NAME, 0, "k_sup", new float[] {0f, 1f, 0f, 0f},
        Map.of("cat", "tech"));
    // Fresh Tier-0 match in bucket 1 with perfect cosine score (1.0)
    registry.recordPut(REGION_PATH, INDEX_NAME, 1, "k_t0_fresh", new float[] {1f, 0f, 0f, 0f},
        Map.of("cat", "tech"));
    // Filtered-out Tier-0 match in bucket 1 (wrong metadata category)
    registry.recordPut(REGION_PATH, INDEX_NAME, 1, "k_t0_wrong_cat", new float[] {1f, 0f, 0f, 0f},
        Map.of("cat", "sports"));

    HybridKnnQueryContext queryContext = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f, 0f, 0f}, 3)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .addMetadataFilter("cat", "tech")
        .build();
    when(mockContext.getArguments()).thenReturn(queryContext);

    DistributedHybridKnnFunction fn = new DistributedHybridKnnFunction();
    fn.execute(mockContext);

    // Verify KnnFloatVectorQuery was pushed into bucket 0 with user filter + MUST_NOT masks
    ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(mockRepoBucket0).query(queryCaptor.capture(), eq(3), any(IndexResultCollector.class));
    assertThat(queryCaptor.getValue()).isInstanceOf(KnnFloatVectorQuery.class);
    KnnFloatVectorQuery capturedKnn = (KnnFloatVectorQuery) queryCaptor.getValue();
    assertThat(capturedKnn.getField()).isEqualTo(VECTOR_FIELD);
    assertThat(capturedKnn.getK()).isEqualTo(3);
    assertThat(capturedKnn.getFilter()).isInstanceOf(BooleanQuery.class);

    // Verify merged top-3 result order: k_t0_fresh (1.0), k_l1 (0.88), k_l0 (0.80)
    // k_tomb is masked out; k_sup was superseded to 0.5 and pushed out of top-3; k_t0_wrong_cat
    // filtered
    ArgumentCaptor<TopEntriesCollector> resultCaptor =
        ArgumentCaptor.forClass(TopEntriesCollector.class);
    verify(mockResultSender).lastResult(resultCaptor.capture());

    List<EntryScore> hits = resultCaptor.getValue().getEntries().getHits();
    assertThat(hits).hasSize(3);
    assertThat(hits.get(0).getKey()).isEqualTo("k_t0_fresh");
    assertThat(hits.get(1).getKey()).isEqualTo("k_l1");
    assertThat(hits.get(2).getKey()).isEqualTo("k_l0");
  }

  @Test
  public void fallsBackToOversamplingWhenMaskedKeysExceedInlineThreshold() throws Exception {
    Map<Integer, IndexRepository> reposByBucket = Map.of(0, mockRepoBucket0);
    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenReturn(reposByBucket);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    int numMasked = DistributedHybridKnnFunction.MAX_INLINE_MASK_TERMS + 10;
    for (int i = 0; i < numMasked; i++) {
      registry.recordDestroy(REGION_PATH, INDEX_NAME, 0, "tomb-" + i);
    }

    HybridKnnQueryContext queryContext = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f}, 5)
        .build();
    when(mockContext.getArguments()).thenReturn(queryContext);

    new DistributedHybridKnnFunction().execute(mockContext);

    ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    ArgumentCaptor<Integer> limitCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(mockRepoBucket0).query(queryCaptor.capture(), limitCaptor.capture(),
        any(IndexResultCollector.class));

    KnnFloatVectorQuery knn = (KnnFloatVectorQuery) queryCaptor.getValue();
    assertThat(knn.getK()).isEqualTo(5 + numMasked);
    assertThat(limitCaptor.getValue()).isEqualTo(5 + numMasked);
    assertThat(knn.getFilter()).isNull();
  }

  @Test
  public void throwsExpectedExceptionsOnMissingIndexOrBucketNotFound() throws Exception {
    HybridKnnQueryContext queryContext = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f}, 5)
        .build();
    when(mockContext.getArguments()).thenReturn(queryContext);

    // BucketNotFoundException wrapped in InternalFunctionInvocationTargetException for PR retry
    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenThrow(new BucketNotFoundException("moved"));
    assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
        .isInstanceOf(InternalFunctionInvocationTargetException.class);

    // Missing index throws LuceneIndexNotFoundException
    when(mockService.getIndex(INDEX_NAME, REGION_PATH)).thenReturn(null);
    assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
        .isInstanceOf(LuceneIndexNotFoundException.class);
  }

  @Test
  public void tier0RegistryFlushBucketCallsCommitAndRefreshBlockingAndAbortsOnFailure()
      throws Exception {
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    registry.recordPut(REGION_PATH, INDEX_NAME, 3, "k1", new float[] {1f, 0f}, Map.of());
    registry.recordDestroy(REGION_PATH, INDEX_NAME, 3, "k2");

    // Simulate failure during commitAndRefreshBlocking -> flush must abort and preserve entries
    doThrow(new IOException("simulated disk failure"))
        .when(mockRepoBucket0).commitAndRefreshBlocking();

    assertThatThrownBy(() -> registry.flushBucket(REGION_PATH, INDEX_NAME, 3, mockRepoBucket0,
        entry -> "val-" + entry.getKey())).isInstanceOf(IOException.class);

    Tier0VectorDeltaBuffer<Object> buffer = registry.getBuffer(REGION_PATH, INDEX_NAME, 3);
    assertThat(buffer.isFlushing()).isFalse();
    assertThat(buffer.getActiveSize()).isEqualTo(2);

    // Now succeed on retry
    IndexRepository healthyRepo = mock(IndexRepository.class);
    boolean flushed = registry.flushBucket(REGION_PATH, INDEX_NAME, 3, healthyRepo,
        entry -> "val-" + entry.getKey());
    assertThat(flushed).isTrue();
    verify(healthyRepo).update("k1", "val-k1");
    verify(healthyRepo).delete("k2");
    verify(healthyRepo).commitAndRefreshBlocking();
    assertThat(buffer.getTotalSize()).isEqualTo(0);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void unsupportedFuzzyFilterTriggersFlushAndRefreshFallbackReturningFreshTier0Entries()
      throws Exception {
    DistributedHybridKnnFunction.resetUnsupportedFilterFlushFallbackCount();

    // Real in-memory Lucene IndexRepository so FuzzyQuery + KnnFloatVectorQuery execute end-to-end
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()));
        SearcherManager searcherManager = new SearcherManager(writer, true, true, null)) {

      IndexRepository realRepo = new IndexRepository() {
        @Override
        public void create(Object key, Object value) throws IOException {
          update(key, value);
        }

        @Override
        public void update(Object key, Object value) throws IOException {
          Object[] pair = (Object[]) value;
          Document doc = new Document();
          org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil.addKey(key,
              doc);
          doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
              VectorSimilarityFunction.COSINE));
          doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
          writer.updateDocument(
              org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil
                  .toKeyTerm(key),
              doc);
        }

        @Override
        public void delete(Object key) throws IOException {
          writer.deleteDocuments(
              org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil
                  .toKeyTerm(key));
        }

        @Override
        public void query(Query query, int limit, IndexResultCollector collector)
            throws IOException {
          IndexSearcher searcher = searcherManager.acquire();
          try {
            TopDocs td = searcher.search(query, limit);
            for (ScoreDoc sd : td.scoreDocs) {
              Object k = org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil
                  .getKey(searcher.storedFields().document(sd.doc));
              collector.collect(k, sd.score);
            }
          } finally {
            searcherManager.release(searcher);
          }
        }

        @Override
        public void commit() throws IOException {
          writer.commit();
          searcherManager.maybeRefresh();
        }

        @Override
        public void commitAndRefreshBlocking() throws IOException {
          writer.commit();
          searcherManager.maybeRefreshBlocking();
        }

        @Override
        public Region<?, ?> getRegion() {
          return mockRegion;
        }

        @Override
        public boolean isClosed() {
          return false;
        }

        @Override
        public IndexWriter getWriter() {
          return writer;
        }

        @Override
        public void cleanup() {}
      };

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, realRepo));

      // Fresh uncommitted entries live ONLY in Tier-0 (0 documents in Lucene yet)
      float[] matchVec = new float[] {1f, 0f, 0f, 0f};
      float[] nonMatchVec = new float[] {0.99f, 0.1f, 0f, 0f};
      when(mockRegion.get("fresh-books")).thenReturn(new Object[] {matchVec, "books"});
      when(mockRegion.get("fresh-music")).thenReturn(new Object[] {nonMatchVec, "music"});

      Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
      registry.recordPut(REGION_PATH, INDEX_NAME, 0, "fresh-books", matchVec,
          Map.of("category", "books"));
      registry.recordPut(REGION_PATH, INDEX_NAME, 0, "fresh-music", nonMatchVec,
          Map.of("category", "music"));

      // FuzzyQuery ("category:boks~1") is NOT natively supported by Tier0MetadataMatcher:
      // must flush+refresh Tier-0 into Lucene and return "fresh-books" instead of silently dropping
      HybridKnnQueryContext queryContext = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, matchVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(queryContext);

      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> resultCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(mockResultSender).lastResult(resultCaptor.capture());

      List<EntryScore> hits = resultCaptor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("fresh-books");
      assertThat(registry.getUnsupportedFilterFlushFallbackCount()).isEqualTo(1L);
      assertThat(DistributedHybridKnnFunction.getUnsupportedFilterFlushFallbackCount())
          .isEqualTo(1L);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void maskTelemetryTracksInlineAndOversampleFallbackPaths() throws Exception {
    DistributedHybridKnnFunction.resetMaskTelemetry();
    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenReturn(Map.of(0, mockRepoBucket0));

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    for (int i = 0; i < 10; i++) {
      registry.recordDestroy(REGION_PATH, INDEX_NAME, 0, "inline-tomb-" + i);
    }

    HybridKnnQueryContext inlineCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f}, 5)
        .build();
    when(mockContext.getArguments()).thenReturn(inlineCtx);

    new DistributedHybridKnnFunction().execute(mockContext);
    assertThat(DistributedHybridKnnFunction.getInlineMaskQueryCount()).isEqualTo(1L);
    assertThat(DistributedHybridKnnFunction.getOversampleFallbackQueryCount()).isEqualTo(0L);
    assertThat(registry.getInlineMaskQueryCount()).isEqualTo(1L);
    assertThat(registry.getOversampleFallbackQueryCount()).isEqualTo(0L);

    // Push |T_mask| above 512 so the oversampling fallback branch triggers
    for (int i = 0; i < 520; i++) {
      registry.recordDestroy(REGION_PATH, INDEX_NAME, 0, "overflow-tomb-" + i);
    }
    new DistributedHybridKnnFunction().execute(mockContext);

    assertThat(DistributedHybridKnnFunction.getInlineMaskQueryCount()).isEqualTo(1L);
    assertThat(DistributedHybridKnnFunction.getOversampleFallbackQueryCount()).isEqualTo(1L);
    assertThat(registry.getOversampleFallbackQueryCount()).isEqualTo(1L);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void fp32RerankOverSq8QuantizedIndexImprovesRecallAndMatchesExactTier0Fp32Scores()
      throws Exception {
    // Validate rerankOversampleFactor bounds on HybridKnnQueryContext.Builder
    assertThat(HybridKnnQueryContext.builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f}, 5)
        .build().getRerankOversampleFactor()).isEqualTo(1);
    assertThatThrownBy(() -> HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f}, 5).rerankOversampleFactor(0))
            .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1f, 0f}, 5).rerankOversampleFactor(65))
            .isInstanceOf(IllegalArgumentException.class);

    final int dim = 256;
    final int numDocs = 600;
    final int k = 10;
    final int numQueries = 20;
    Random rng = new Random(2026L);

    // Generate anisotropic clustered vectors with outlier spikes where SQ8 quantization error
    // perturbs top-10 ranking, while exact FP32 .vec reranking restores exact FP32 recall & scores.
    Map<String, float[]> vectorsByKey = new LinkedHashMap<>(numDocs);
    float[] baseDir = randomUnitVector(rng, dim);
    for (int i = 0; i < numDocs; i++) {
      float[] v = new float[dim];
      for (int d = 0; d < dim; d++) {
        v[d] = baseDir[d] * 0.6f + (float) (rng.nextGaussian() * 0.08);
      }
      // Inject occasional strong outlier coordinate to stress SQ8 dynamic range
      if (i % 15 == 0) {
        v[i % dim] += 3.5f;
      }
      normalize(v);
      vectorsByKey.put("sq8-" + i, v);
    }

    IndexWriterConfig iwc = new IndexWriterConfig(new StandardAnalyzer());
    iwc.setCodec(new Lucene912Codec() {
      @Override
      public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
        return new Lucene99HnswScalarQuantizedVectorsFormat(16, 100);
      }
    });

    LuceneSerializer<float[]> vecSerializer = (idx, vec) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, iwc)) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, vecSerializer, mockStats, mockRegion, null, "lock", mockIndex);

      // Commit across 3 batches to guarantee multiple Lucene leaf segments (testing per-leaf sort
      // and monotonic FloatVectorValues.advance())
      int count = 0;
      for (Map.Entry<String, float[]> e : vectorsByKey.entrySet()) {
        repo.update(e.getKey(), e.getValue());
        count++;
        if (count % 200 == 0) {
          repo.commitAndRefreshBlocking();
        }
      }
      repo.commitAndRefreshBlocking();

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      double totalSq8Recall = 0.0;
      double totalRerankedRecall = 0.0;

      for (int qIdx = 0; qIdx < numQueries; qIdx++) {
        float[] query = new float[dim];
        for (int d = 0; d < dim; d++) {
          query[d] = baseDir[d] * 0.6f + (float) (rng.nextGaussian() * 0.06);
        }
        normalize(query);

        // Exact FP32 ground truth top-k
        List<EntryScore<String>> exactAll = new ArrayList<>(numDocs);
        for (Map.Entry<String, float[]> e : vectorsByKey.entrySet()) {
          exactAll.add(new EntryScore<>(e.getKey(),
              VectorSimilarityScorer.score(query, e.getValue(), VectorSimilarityFunction.COSINE)));
        }
        exactAll.sort(Comparator.<EntryScore<String>>comparingDouble(EntryScore::getScore)
            .reversed().thenComparing(EntryScore::getKey));
        Set<String> groundTruthTopK = new HashSet<>();
        for (int i = 0; i < k; i++) {
          groundTruthTopK.add(exactAll.get(i).getKey());
        }

        // 1. Raw SQ8 (rerankOversampleFactor = 1)
        List<EntryScore<Object>> sq8Hits = executeHybridQuery(query, k, 1);
        totalSq8Recall += recall(groundTruthTopK, sq8Hits);

        // 2. SQ8 + 4x FP32 .vec reranking (rerankOversampleFactor = 4)
        List<EntryScore<Object>> rerankedHits = executeHybridQuery(query, k, 4);
        totalRerankedRecall += recall(groundTruthTopK, rerankedHits);

        // Every FP32-reranked hit MUST carry the exact FP32 similarity score matching Tier-0 FP32
        assertThat(rerankedHits).hasSize(k);
        for (EntryScore<Object> hit : rerankedHits) {
          float expectedFp32 = VectorSimilarityScorer.score(
              query, vectorsByKey.get(hit.getKey()), VectorSimilarityFunction.COSINE);
          assertThat(hit.getScore())
              .as("Reranked FP32 score mismatch for key=%s", hit.getKey())
              .isCloseTo(expectedFp32, within(1e-5f));
        }
      }

      double avgSq8Recall = totalSq8Recall / numQueries;
      double avgRerankedRecall = totalRerankedRecall / numQueries;
      assertThat(avgRerankedRecall)
          .as("4x FP32 .vec reranking (%.4f) must improve/preserve SQ8 Recall@10 (%.4f)",
              avgRerankedRecall, avgSq8Recall)
          .isGreaterThanOrEqualTo(avgSq8Recall)
          .isGreaterThanOrEqualTo(0.95);
    }
  }

  /**
   * Regression test for PR2-V7-B1: verifies {@link IndexRepositoryImpl#queryWithFp32Rerank}
   * strictly upholds {@code DocIdSetIterator.advance(target > docID())} across sparse/mixed leaves
   * (docs lacking the vector field before, between, and past the last vector doc, plus a leaf
   * completely lacking the vector field) under {@code -ea}.
   */
  @Test
  public void queryWithFp32RerankHandlesSparseMixedLeavesWithoutAdvanceContractViolation()
      throws Exception {
    float[] query = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] noVec = new float[0];
    float[] v1 = new float[] {0.0f, 1.0f, 0.0f, 0.0f}; // cosine = 0.5
    float[] v3 = new float[] {1.0f, 0.0f, 0.0f, 0.0f}; // cosine = 1.0
    float[] v9 = new float[] {-1.0f, 0.0f, 0.0f, 0.0f}; // cosine = 0.0

    LuceneSerializer<float[]> sparseSerializer = (idx, vec) -> {
      Document doc = new Document();
      if (vec != null && vec.length > 0) {
        doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
      } else {
        doc.add(new StringField("tag", "no_vector", Field.Store.NO));
      }
      return Collections.singletonList(doc);
    };

    IndexWriterConfig iwc = new IndexWriterConfig(new StandardAnalyzer());
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, iwc)) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, sparseSerializer, mockStats, mockRegion, null, "lock", mockIndex);

      // Leaf 1 (mixed sparse): doc0(no vec), doc1(vec), doc2(no vec), doc3(vec),
      // doc4(no vec -> NO_MORE_DOCS), doc5(no vec -> already at NO_MORE_DOCS)
      repo.update("k0", noVec);
      repo.update("k1", v1);
      repo.update("k2", noVec);
      repo.update("k3", v3);
      repo.update("k4", noVec);
      repo.update("k5", noVec);
      repo.commitAndRefreshBlocking();

      // Leaf 2 (no vector field at all -> getFloatVectorValues() == null)
      repo.update("k6", noVec);
      repo.update("k7", noVec);
      repo.commitAndRefreshBlocking();

      // Leaf 3 (mixed sparse)
      repo.update("k8", noVec);
      repo.update("k9", v9);
      repo.commitAndRefreshBlocking();

      Map<Object, Float> collected = new LinkedHashMap<>();
      IndexResultCollector collector = new IndexResultCollector() {
        @Override
        public String getName() {
          return "sparse-test";
        }

        @Override
        public int size() {
          return collected.size();
        }

        @Override
        public void collect(Object key, float score) {
          collected.put(key, score);
        }
      };
      repo.queryWithFp32Rerank(new MatchAllDocsQuery(), 10, 10, VECTOR_FIELD, query,
          VectorSimilarityFunction.COSINE, collector);

      assertThat(collected).hasSize(10);
      assertThat(collected.get("k1")).isCloseTo(
          VectorSimilarityScorer.score(query, v1, VectorSimilarityFunction.COSINE), within(1e-5f));
      assertThat(collected.get("k3")).isCloseTo(
          VectorSimilarityScorer.score(query, v3, VectorSimilarityFunction.COSINE), within(1e-5f));
      assertThat(collected.get("k9")).isCloseTo(
          VectorSimilarityScorer.score(query, v9, VectorSimilarityFunction.COSINE), within(1e-5f));
      for (String nonVecKey : new String[] {"k0", "k2", "k4", "k5", "k6", "k7", "k8"}) {
        assertThat(collected.get(nonVecKey)).isCloseTo(1.0f, within(1e-5f));
      }
    }
  }

  /**
   * Regression test for PR2-V7-M1: verifies {@link HybridKnnQueryContext#getRerankOversampleFactor}
   * symmetrically clamps both lower ({@code <= 0} -> 1) and upper ({@code > 64} -> 64) bounds on
   * deserialized or crafted payloads.
   */
  @Test
  public void getRerankOversampleFactorClampsDeserializedOutOfRangeValues() throws Exception {
    HybridKnnQueryContext ctx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, new float[] {1.0f, 0.0f}, 5)
        .rerankOversampleFactor(4)
        .build();
    assertThat(ctx.getRerankOversampleFactor()).isEqualTo(4);

    java.lang.reflect.Field field =
        HybridKnnQueryContext.class.getDeclaredField("rerankOversampleFactor");
    field.setAccessible(true);

    field.setInt(ctx, 0);
    assertThat(ctx.getRerankOversampleFactor())
        .isEqualTo(HybridKnnQueryContext.DEFAULT_RERANK_OVERSAMPLE_FACTOR);

    field.setInt(ctx, -10);
    assertThat(ctx.getRerankOversampleFactor())
        .isEqualTo(HybridKnnQueryContext.DEFAULT_RERANK_OVERSAMPLE_FACTOR);

    field.setInt(ctx, 999);
    assertThat(ctx.getRerankOversampleFactor())
        .isEqualTo(HybridKnnQueryContext.MAX_RERANK_OVERSAMPLE_FACTOR);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void isoEfSearchRerankBeamCandidatesExecutesFp32RerankWithoutBeamInflation()
      throws Exception {
    float[] query = new float[] {1f, 0f, 0f, 0f};

    // 1. Default rerankBeamCandidates is false; builder setter and Java serialization preserve it
    HybridKnnQueryContext defaultCtx =
        HybridKnnQueryContext.builder(INDEX_NAME, VECTOR_FIELD, query, 10).build();
    assertThat(defaultCtx.isRerankBeamCandidates()).isFalse();
    assertThat(defaultCtx.getRerankOversampleFactor()).isEqualTo(1);

    HybridKnnQueryContext isoCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, query, 10)
        .rerankBeamCandidates(true)
        .build();
    assertThat(isoCtx.isRerankBeamCandidates()).isTrue();
    assertThat(isoCtx.getRerankOversampleFactor()).isEqualTo(1);

    java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
    try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(baos)) {
      oos.writeObject(isoCtx);
    }
    try (java.io.ObjectInputStream ois =
        new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(baos.toByteArray()))) {
      HybridKnnQueryContext deserialized = (HybridKnnQueryContext) ois.readObject();
      assertThat(deserialized.isRerankBeamCandidates()).isTrue();
      assertThat(deserialized.getRerankOversampleFactor()).isEqualTo(1);
    }

    // 2. Verify DistributedHybridKnnFunction routes rerankOversampleFactor==1 &&
    // rerankBeamCandidates==true to repo.queryWithFp32Rerank with queryK == luceneK (zero
    // inflation)
    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenReturn(Map.of(0, mockRepoBucket0));
    when(mockContext.getArguments()).thenReturn(isoCtx);

    new DistributedHybridKnnFunction().execute(mockContext);

    ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(mockRepoBucket0).queryWithFp32Rerank(
        queryCaptor.capture(), eq(10), eq(10), eq(VECTOR_FIELD),
        any(float[].class), eq(VectorSimilarityFunction.COSINE),
        any(IndexResultCollector.class));
    verify(mockRepoBucket0, org.mockito.Mockito.never())
        .query(any(Query.class), anyInt(), any(IndexResultCollector.class));
    assertThat(((KnnFloatVectorQuery) queryCaptor.getValue()).getK()).isEqualTo(10);

    // 3. Verify end-to-end exact FP32 .vec rescoring on real Lucene SQ8 segments at strict iso-efS
    final int dim = 128;
    final int numDocs = 240;
    final int efS = 16;
    Random rng = new Random(909L);
    Map<String, float[]> vectorsByKey = new LinkedHashMap<>(numDocs);
    float[] baseDir = randomUnitVector(rng, dim);
    for (int i = 0; i < numDocs; i++) {
      float[] v = new float[dim];
      for (int d = 0; d < dim; d++) {
        v[d] = baseDir[d] * 0.6f + (float) (rng.nextGaussian() * 0.08);
      }
      if (i % 12 == 0) {
        v[i % dim] += 3.0f;
      }
      normalize(v);
      vectorsByKey.put("iso-" + i, v);
    }

    IndexWriterConfig iwc = new IndexWriterConfig(new StandardAnalyzer());
    iwc.setCodec(new Lucene912Codec() {
      @Override
      public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
        return new Lucene99HnswScalarQuantizedVectorsFormat(16, 100);
      }
    });
    LuceneSerializer<float[]> vecSerializer = (idx, vec) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, iwc)) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, vecSerializer, mockStats, mockRegion, null, "lock", mockIndex);
      int count = 0;
      for (Map.Entry<String, float[]> e : vectorsByKey.entrySet()) {
        repo.update(e.getKey(), e.getValue());
        if (++count % 80 == 0) {
          repo.commitAndRefreshBlocking();
        }
      }
      repo.commitAndRefreshBlocking();

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      float[] q = new float[dim];
      for (int d = 0; d < dim; d++) {
        q[d] = baseDir[d] * 0.6f + (float) (rng.nextGaussian() * 0.05);
      }
      normalize(q);

      ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(localSender);
      HybridKnnQueryContext realIsoCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, q, efS)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .rerankOversampleFactor(1)
          .rerankBeamCandidates(true)
          .build();
      when(mockContext.getArguments()).thenReturn(realIsoCtx);

      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(localSender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).hasSize(efS);
      for (int i = 0; i < hits.size(); i++) {
        EntryScore<Object> hit = hits.get(i);
        float exactFp32 = VectorSimilarityScorer.score(
            q, vectorsByKey.get(hit.getKey()), VectorSimilarityFunction.COSINE);
        assertThat(hit.getScore()).isCloseTo(exactFp32, within(1e-5f));
        if (i > 0) {
          assertThat(hits.get(i - 1).getScore()).isGreaterThanOrEqualTo(hit.getScore());
        }
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void pathBBarrierHoldsWriteLockAcrossSearcherCutBlockingConcurrentOverwriteAndRecreation()
      throws Exception {
    DistributedHybridKnnFunction.resetUnsupportedFilterFlushFallbackCount();

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()));
        SearcherManager searcherManager = new SearcherManager(writer, true, true, null)) {

      CountDownLatch commitReached = new CountDownLatch(1);
      AtomicBoolean armed = new AtomicBoolean(false);
      AtomicBoolean concurrentWriterBlockedWhileCommitRunning = new AtomicBoolean(false);
      AtomicBoolean lockHeldAtAcquire = new AtomicBoolean(false);
      AtomicBoolean lockReleasedAtAcquire = new AtomicBoolean(false);
      AtomicBoolean concurrentWriterCompleted = new AtomicBoolean(false);
      AtomicBoolean queryCallbackRan = new AtomicBoolean(false);

      float[] overwriteVec = new float[] {0.95f, 0.31f, 0f, 0f};
      float[] initialBooksVec = new float[] {1f, 0f, 0f, 0f};
      float[] freshPendingVec = new float[] {0.8f, 0.6f, 0f, 0f};

      when(mockRegion.get("doc-books")).thenReturn(new Object[] {initialBooksVec, "books"});
      when(mockRegion.get("doc-init")).thenReturn(new Object[] {freshPendingVec, "books"});

      Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> buffer =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

      IndexRepository bareRepo = new IndexRepository() {
        @Override
        public void create(Object key, Object value) throws IOException {
          update(key, value);
        }

        @Override
        public void update(Object key, Object value) throws IOException {
          Object[] pair = (Object[]) value;
          Document doc = new Document();
          org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil.addKey(key,
              doc);
          doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
              VectorSimilarityFunction.COSINE));
          doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
          writer.updateDocument(
              org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil
                  .toKeyTerm(key),
              doc);
        }

        @Override
        public void delete(Object key) throws IOException {
          writer.deleteDocuments(
              org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil
                  .toKeyTerm(key));
        }

        @Override
        public void query(Query query, int limit, IndexResultCollector collector)
            throws IOException {
          query(query, limit, collector, null);
        }

        @Override
        public void query(Query query, int limit, IndexResultCollector collector,
            Runnable onSearcherAcquired) throws IOException {
          IndexSearcher searcher = searcherManager.acquire();
          try {
            if (onSearcherAcquired != null) {
              // Concurrent overwrite must still be blocked right at searcher acquisition!
              concurrentWriterBlockedWhileCommitRunning.set(!concurrentWriterCompleted.get());
              lockHeldAtAcquire.set(buffer.isPathBWriteHeldByCurrentThread());
              onSearcherAcquired.run();
              lockReleasedAtAcquire.set(!buffer.isPathBWriteHeldByCurrentThread());
              queryCallbackRan.set(true);
            }
            TopDocs td = searcher.search(query, limit);
            for (ScoreDoc sd : td.scoreDocs) {
              Object k = org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil
                  .getKey(searcher.storedFields().document(sd.doc));
              collector.collect(k, sd.score);
            }
          } finally {
            searcherManager.release(searcher);
          }
        }

        @Override
        public void commit() throws IOException {
          writer.commit();
          searcherManager.maybeRefresh();
        }

        @Override
        public void commitAndRefreshBlocking() throws IOException {
          writer.commit();
          searcherManager.maybeRefreshBlocking();
          if (armed.get()) {
            commitReached.countDown();
            // Yield briefly so concurrent writer thread enters readLock().lock() before
            // searcher cut.
            try {
              Thread.sleep(25L);
            } catch (InterruptedException ie) {
              Thread.currentThread().interrupt();
            }
          }
        }

        @Override
        public IndexWriter getWriter() {
          return writer;
        }

        @Override
        public Region<?, ?> getRegion() {
          return mockRegion;
        }

        @Override
        public boolean isClosed() {
          return false;
        }

        @Override
        public void cleanup() {}
      };

      // Seed "doc-books" in Lucene and put "doc-init" into Tier-0 to trigger Path B
      bareRepo.update("doc-books", new Object[] {initialBooksVec, "books"});
      bareRepo.commitAndRefreshBlocking();
      registry.recordPut(REGION_PATH, INDEX_NAME, 0, "doc-init", freshPendingVec,
          Map.of("category", "books"));
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, bareRepo));
      armed.set(true);

      ExecutorService pool = Executors.newSingleThreadExecutor();
      Future<?> writerFuture;
      try {
        writerFuture = pool.submit(() -> {
          if (!commitReached.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("commitReached timed out");
          }
          // Concurrent matching overwrite on already-committed "doc-books" and fresh creation
          buffer.put("doc-books", overwriteVec, Map.of("category", "books"));
          buffer.put("doc-after-cut", overwriteVec, Map.of("category", "books"));
          concurrentWriterCompleted.set(true);
          return null;
        });

        HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, initialBooksVec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .filterQuery("category:boks~1", "category")
            .build();
        when(mockContext.getArguments()).thenReturn(fuzzyCtx);

        new DistributedHybridKnnFunction().execute(mockContext);
        writerFuture.get(5, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
      }

      assertThat(queryCallbackRan.get()).isTrue();
      assertThat(lockHeldAtAcquire.get()).isTrue();
      assertThat(lockReleasedAtAcquire.get()).isTrue();
      assertThat(concurrentWriterBlockedWhileCommitRunning.get()).isTrue();
      assertThat(concurrentWriterCompleted.get()).isTrue();
      assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();

      ArgumentCaptor<TopEntriesCollector> resultCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(mockResultSender).lastResult(resultCaptor.capture());
      List<EntryScore> hits = resultCaptor.getValue().getEntries().getHits();
      // Both doc-books and doc-init MUST be returned; doc-books was NEVER masked/dropped!
      assertThat(hits).extracting(EntryScore::getKey)
          .containsExactlyInAnyOrder("doc-books", "doc-init");
      // Concurrent writes executed strictly AFTER searcher cut remain safely in Tier-0
      assertThat(buffer.containsKey("doc-books")).isTrue();
      assertThat(buffer.containsKey("doc-after-cut")).isTrue();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void pathBBarrierReleasesWriteLockWhenFp32RerankThrows() throws Exception {
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    float[] q = new float[] {1f, 0f, 0f, 0f};
    buffer.put("k-err", q, Map.of("category", "books"));
    when(mockRegion.get("k-err")).thenReturn(new Object[] {q, "books"});

    IndexRepository failingRepo = mock(IndexRepository.class);
    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenReturn(Map.of(0, failingRepo));
    doThrow(new IOException("simulated searcher failure")).when(failingRepo)
        .queryWithFp32Rerank(any(), anyInt(), anyInt(), any(), any(), any(), any(), any());

    HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, q, 5)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .rerankOversampleFactor(2)
        .filterQuery("category:boks~1", "category")
        .build();
    when(mockContext.getArguments()).thenReturn(fuzzyCtx);

    assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
        .isInstanceOf(InternalFunctionInvocationTargetException.class)
        .hasCauseInstanceOf(IOException.class);

    assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();
  }

  @Test
  public void indexRepositoryImplInvokesSearcherAcquiredBarrierBeforeScanning() throws Exception {
    float[] q = new float[] {1f, 0f, 0f, 0f};
    LuceneSerializer<float[]> serializer = (idx, vec) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);
      repo.update("k1", q);
      repo.commitAndRefreshBlocking();

      Tier0VectorDeltaBuffer<Object> buffer = new Tier0VectorDeltaBuffer<>(0);
      for (boolean useRerank : new boolean[] {false, true}) {
        AtomicBoolean acquiredBeforeCollect = new AtomicBoolean(false);
        AtomicBoolean writerDone = new AtomicBoolean(false);
        AtomicBoolean writerBlockedAtAcquire = new AtomicBoolean(false);

        buffer.lockPathBWrite();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
          Future<?> writerFuture = pool.submit(() -> {
            buffer.put("concurrent-" + useRerank, q);
            writerDone.set(true);
          });
          // Let worker park on pathBBarrierLock.readLock() briefly
          Thread.sleep(20L);

          Runnable onAcquired = () -> {
            writerBlockedAtAcquire.set(!writerDone.get());
            buffer.unlockPathBWrite();
            acquiredBeforeCollect.set(true);
          };
          List<Object> keys = new ArrayList<>();
          IndexResultCollector collector = new IndexResultCollector() {
            @Override
            public String getName() {
              return "barrier-test";
            }

            @Override
            public int size() {
              return keys.size();
            }

            @Override
            public void collect(Object key, float score) {
              assertThat(acquiredBeforeCollect.get()).isTrue();
              keys.add(key);
            }
          };

          if (useRerank) {
            repo.queryWithFp32Rerank(new MatchAllDocsQuery(), 5, 5, VECTOR_FIELD, q,
                VectorSimilarityFunction.COSINE, collector, onAcquired);
          } else {
            repo.query(new MatchAllDocsQuery(), 5, collector, onAcquired);
          }

          writerFuture.get(5, TimeUnit.SECONDS);
          assertThat(writerBlockedAtAcquire.get()).isTrue();
          assertThat(acquiredBeforeCollect.get()).isTrue();
          assertThat(keys).containsExactly("k1");
          assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();
        } finally {
          pool.shutdownNow();
        }
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void supportedFilterSearcherEpochValidationPreventsTwoKeyTornCut() throws Exception {
    for (boolean rerankBeam : new boolean[] {false, true}) {
      Tier0VectorRegistry.removeCache(mockCache);
      LuceneSerializer<float[]> serializer = (idx, vec) -> {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
        doc.add(new StringField("tag", "all", Field.Store.NO));
        return Collections.singletonList(doc);
      };

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        IndexRepositoryImpl delegate = new IndexRepositoryImpl(
            mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);

        float[] v0 = new float[] {0.20f, (float) Math.sqrt(1.0 - 0.04), 0f, 0f};
        float[] v1 = new float[] {0.85f, (float) Math.sqrt(1.0 - 0.85 * 0.85), 0f, 0f};
        float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99), 0f, 0f};
        float[] vY = new float[] {0.90f, (float) Math.sqrt(1.0 - 0.81), 0f, 0f};
        float[] queryVec = new float[] {1f, 0f, 0f, 0f};

        delegate.update("x", v0);
        delegate.commitAndRefreshBlocking();
        long initialEpoch = delegate.getSearcherEpoch();
        assertThat(initialEpoch % 2L).isEqualTo(0L);

        Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
        Tier0VectorDeltaBuffer<Object> buffer =
            registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
        buffer.put("x", v1, Map.of("tag", "all"));

        java.util.concurrent.atomic.AtomicInteger queryAttempts =
            new java.util.concurrent.atomic.AtomicInteger(0);

        IndexRepository interleavingRepo = new IndexRepository() {
          private void triggerTwoKeyInterleavingAfterSnapshotBeforeAcquire() throws IOException {
            // Simulate {x=v2, y} acked + Path A committed & evicted AFTER snapshot captured
            // {x=v1} and strictly BEFORE searcher acquisition validates epoch0.
            long seqX = buffer.put("x", v2, Map.of("tag", "all"));
            long seqY = buffer.put("y", vY, Map.of("tag", "all"));
            delegate.update("x", v2);
            delegate.update("y", vY);
            delegate.commitAndRefreshBlocking();
            buffer.evictCommitted(Map.of("x", seqX, "y", seqY));
          }

          @Override
          public void create(Object key, Object value) throws IOException {
            delegate.create(key, value);
          }

          @Override
          public void update(Object key, Object value) throws IOException {
            delegate.update(key, value);
          }

          @Override
          public void delete(Object key) throws IOException {
            delegate.delete(key);
          }

          @Override
          public void query(Query query, int limit, IndexResultCollector collector)
              throws IOException {
            delegate.query(query, limit, collector);
          }

          @Override
          public long getSearcherEpoch() {
            return delegate.getSearcherEpoch();
          }

          @Override
          public boolean tryQueryAtEpoch(long expectedEpoch, Query query, int limit,
              IndexResultCollector collector, Runnable onSearcherAcquired) throws IOException {
            if (queryAttempts.incrementAndGet() == 1) {
              triggerTwoKeyInterleavingAfterSnapshotBeforeAcquire();
            }
            return delegate.tryQueryAtEpoch(
                expectedEpoch, query, limit, collector, onSearcherAcquired);
          }

          @Override
          public boolean tryQueryWithFp32RerankAtEpoch(long expectedEpoch, Query query, int k,
              int oversampleK, String vectorField, float[] queryVector,
              VectorSimilarityFunction similarity, IndexResultCollector collector,
              Runnable onSearcherAcquired) throws IOException {
            if (queryAttempts.incrementAndGet() == 1) {
              triggerTwoKeyInterleavingAfterSnapshotBeforeAcquire();
            }
            return delegate.tryQueryWithFp32RerankAtEpoch(expectedEpoch, query, k, oversampleK,
                vectorField, queryVector, similarity, collector, onSearcherAcquired);
          }

          @Override
          public void commit() throws IOException {
            delegate.commit();
          }

          @Override
          public void commitAndRefreshBlocking() throws IOException {
            delegate.commitAndRefreshBlocking();
          }

          @Override
          public Region<?, ?> getRegion() {
            return delegate.getRegion();
          }

          @Override
          public boolean isClosed() {
            return delegate.isClosed();
          }

          @Override
          public IndexWriter getWriter() {
            return delegate.getWriter();
          }

          @Override
          public void cleanup() {
            delegate.cleanup();
          }
        };

        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, interleavingRepo));
        ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(localSender);

        HybridKnnQueryContext ctx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .addMetadataFilter("tag", "all")
            .rerankBeamCandidates(rerankBeam)
            .build();
        when(mockContext.getArguments()).thenReturn(ctx);

        new DistributedHybridKnnFunction().execute(mockContext);

        assertThat(queryAttempts.get()).isEqualTo(2);
        assertThat(delegate.getSearcherEpoch()).isGreaterThan(initialEpoch);

        ArgumentCaptor<TopEntriesCollector> captor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(localSender).lastResult(captor.capture());
        List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
        assertThat(hits).extracting(EntryScore::getKey).containsExactly("x", "y");
        // x MUST hold score of v2 (~0.995 cosine), NEVER stale v1 (~0.925)!
        float expectedScoreX =
            VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
        assertThat(hits.get(0).getScore()).isCloseTo(expectedScoreX, within(1e-4f));
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void supportedFilterFallsBackToWriteBarrierAfterSixteenContendedSearcherEpochRetries()
      throws Exception {
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    float[] q = new float[] {1f, 0f, 0f, 0f};
    buffer.put("k-contended", q, Map.of("tag", "all"));

    java.util.concurrent.atomic.AtomicInteger attempts =
        new java.util.concurrent.atomic.AtomicInteger(0);
    java.util.concurrent.atomic.AtomicLong fakeEpoch =
        new java.util.concurrent.atomic.AtomicLong(2L);
    AtomicBoolean fallbackBarrierHeld = new AtomicBoolean(false);
    AtomicBoolean barrierReleasedAfterAcquire = new AtomicBoolean(false);

    IndexRepository contendedRepo = new IndexRepository() {
      @Override
      public void create(Object key, Object value) {}

      @Override
      public void update(Object key, Object value) {}

      @Override
      public void delete(Object key) {}

      @Override
      public void query(Query query, int limit, IndexResultCollector collector) {}

      @Override
      public long getSearcherEpoch() {
        return fakeEpoch.get();
      }

      @Override
      public boolean tryQueryAtEpoch(long expectedEpoch, Query query, int limit,
          IndexResultCollector collector, Runnable onSearcherAcquired) {
        int call = attempts.incrementAndGet();
        if (call <= DistributedHybridKnnFunction.MAX_OPTIMISTIC_SEARCHER_EPOCH_RETRIES) {
          fakeEpoch.addAndGet(2L);
          return false;
        }
        fallbackBarrierHeld.set(buffer.isPathBWriteHeldByCurrentThread());
        if (onSearcherAcquired != null) {
          onSearcherAcquired.run();
        }
        barrierReleasedAfterAcquire.set(!buffer.isPathBWriteHeldByCurrentThread());
        return true;
      }

      @Override
      public void commit() {}

      @Override
      public Region<?, ?> getRegion() {
        return mockRegion;
      }

      @Override
      public boolean isClosed() {
        return false;
      }

      @Override
      public IndexWriter getWriter() {
        return null;
      }

      @Override
      public void cleanup() {}
    };

    when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
        .thenReturn(Map.of(0, contendedRepo));
    ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
    when(mockContext.getResultSender()).thenReturn(localSender);

    HybridKnnQueryContext ctx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, q, 5)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .build();
    when(mockContext.getArguments()).thenReturn(ctx);

    new DistributedHybridKnnFunction().execute(mockContext);

    assertThat(attempts.get())
        .isEqualTo(DistributedHybridKnnFunction.MAX_OPTIMISTIC_SEARCHER_EPOCH_RETRIES + 1);
    assertThat(fallbackBarrierHeld.get()).isTrue();
    assertThat(barrierReleasedAfterAcquire.get()).isTrue();
    assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void abortFlushPreservesConsistentCutWithSearcherEpochAcrossBothQueryPaths()
      throws Exception {
    for (boolean rerankBeam : new boolean[] {false, true}) {
      Tier0VectorRegistry.removeCache(mockCache);
      LuceneSerializer<float[]> serializer = (idx, vec) -> {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
        doc.add(new StringField("tag", "all", Field.Store.NO));
        return Collections.singletonList(doc);
      };

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        float[] v0 = new float[] {0.20f, (float) Math.sqrt(1.0 - 0.04), 0f, 0f};
        float[] v1 = new float[] {0.98f, (float) Math.sqrt(1.0 - 0.98 * 0.98), 0f, 0f};
        float[] staleK2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99), 0f, 0f};
        float[] queryVec = new float[] {1f, 0f, 0f, 0f};

        Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
        Tier0VectorDeltaBuffer<Object> buffer =
            registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

        IndexRepositoryImpl repo = new IndexRepositoryImpl(
            mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);

        // Initial Lucene segment holds k0 and stale k2; Tier-0 holds k1 (live) and k2 (tombstone)
        repo.update("k0", v0);
        repo.update("k2", staleK2);
        repo.commitAndRefreshBlocking();
        long initialEpoch = repo.getSearcherEpoch();
        assertThat(initialEpoch % 2L).isEqualTo(0L);

        buffer.put("k1", v1, Map.of("tag", "all"));
        buffer.destroy("k2");

        // Sub-case (a): Pre-commit abortFlush (IOException from valueResolver before commit) does
        // not lose Tier-0 visibility or tear epoch cut
        assertThatThrownBy(() -> registry.flushBucket(REGION_PATH, INDEX_NAME, 0, repo, entry -> {
          throw new IllegalStateException("valueResolver transient abort");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(buffer.isFlushing()).isFalse();
        assertThat(buffer.snapshot().getLiveEntries()).containsOnlyKeys("k1");
        assertThat(buffer.snapshot().getTombstonedKeys()).containsExactly("k2");

        // Sub-case (b): Trigger flush commit + abortFlush strictly AFTER acquireSearcher() returned
        // S_0 and BEFORE post-acquire epoch check runs in IndexRepositoryImpl.tryQuery*AtEpoch().
        java.util.concurrent.atomic.AtomicInteger delegatedAcquires =
            new java.util.concurrent.atomic.AtomicInteger(0);
        IndexRepositoryImpl instrumentedRepo = new IndexRepositoryImpl(
            mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex) {
          @Override
          protected IndexSearcher acquireSearcher() throws IOException {
            IndexSearcher s = super.acquireSearcher();
            if (delegatedAcquires.incrementAndGet() == 1) {
              Tier0VectorDeltaBuffer.FlushBatch<Object> batch = buffer.beginFlush();
              assertThat(batch).isNotNull();
              try {
                super.update("k1", v1);
                super.delete("k2");
                // Advance searcherEpoch and refresh NRT reader, then abortFlush back into E_active
                commit();
              } finally {
                buffer.abortFlush(batch.getEpoch());
              }
            }
            return s;
          }
        };

        long epochBeforeQuery = instrumentedRepo.getSearcherEpoch();
        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, instrumentedRepo));
        ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(localSender);

        HybridKnnQueryContext ctx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .addMetadataFilter("tag", "all")
            .rerankBeamCandidates(rerankBeam)
            .build();
        when(mockContext.getArguments()).thenReturn(ctx);

        new DistributedHybridKnnFunction().execute(mockContext);

        // Attempt 1 MUST have been rejected after acquireSearcher() saw epoch advance, and
        // attempt 2 succeeded against aborted+restored E_active and post-commit epoch.
        assertThat(delegatedAcquires.get()).isEqualTo(2);
        assertThat(instrumentedRepo.getSearcherEpoch()).isGreaterThan(epochBeforeQuery);
        assertThat(buffer.isFlushing()).isFalse();

        ArgumentCaptor<TopEntriesCollector> captor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(localSender).lastResult(captor.capture());
        List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
        assertThat(hits).extracting(EntryScore::getKey).containsExactly("k1", "k0");
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void rePromotionDuringOptimisticRetriesAwaitsHydrationAndRebindsBuffer() throws Exception {
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> oldBuffer =
        registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    float[] oldVec = new float[] {0.1f, 0.99f, 0f, 0f};
    float[] repromotedVec = new float[] {0.99f, 0.14f, 0f, 0f};
    float[] queryVec = new float[] {1f, 0f, 0f, 0f};
    oldBuffer.put("stale-before-demote", oldVec, Map.of("tag", "all"));

    java.util.concurrent.atomic.AtomicInteger attemptCounter =
        new java.util.concurrent.atomic.AtomicInteger(0);
    java.util.concurrent.atomic.AtomicLong epoch = new java.util.concurrent.atomic.AtomicLong(2L);
    ExecutorService promoPool = Executors.newSingleThreadExecutor();
    try {
      IndexRepository repo = new IndexRepository() {
        @Override
        public void create(Object key, Object value) {}

        @Override
        public void update(Object key, Object value) {}

        @Override
        public void delete(Object key) {}

        @Override
        public void query(Query query, int limit, IndexResultCollector collector) {}

        @Override
        public long getSearcherEpoch() {
          return epoch.get();
        }

        @Override
        public boolean tryQueryAtEpoch(long expectedEpoch, Query query, int limit,
            IndexResultCollector collector, Runnable onSearcherAcquired) {
          if (attemptCounter.incrementAndGet() == 1) {
            // Demote (clears oldBuffer) and start re-promotion hydration asynchronously while
            // advancing epoch so attempt 1 retries and MUST wait for new buffer hydration!
            registry.removeBucket(REGION_PATH, INDEX_NAME, 0);
            CountDownLatch latch = registry.beginHydration(REGION_PATH, INDEX_NAME, 0);
            Tier0VectorDeltaBuffer<Object> newBuffer =
                registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
            promoPool.submit(() -> {
              try {
                Thread.sleep(25L);
                newBuffer.put("repromoted-key", repromotedVec, Map.of("tag", "all"));
              } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
              } finally {
                registry.completeHydration(REGION_PATH, INDEX_NAME, 0, latch);
              }
            });
            epoch.addAndGet(2L);
            return false;
          }
          if (onSearcherAcquired != null) {
            onSearcherAcquired.run();
          }
          return true;
        }

        @Override
        public void commit() {}

        @Override
        public Region<?, ?> getRegion() {
          return mockRegion;
        }

        @Override
        public boolean isClosed() {
          return false;
        }

        @Override
        public IndexWriter getWriter() {
          return null;
        }

        @Override
        public void cleanup() {}
      };

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));
      ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(localSender);

      HybridKnnQueryContext ctx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("tag", "all")
          .build();
      when(mockContext.getArguments()).thenReturn(ctx);

      new DistributedHybridKnnFunction().execute(mockContext);

      assertThat(attemptCounter.get()).isEqualTo(2);
      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(localSender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("repromoted-key");
    } finally {
      promoPool.shutdownNow();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void pathBUnsupportedFilterDoesNotDeadlockAgainstInFlightFlushAbort() throws Exception {
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    float[] vec = new float[] {1f, 0f, 0f, 0f};
    buffer.put("k-inflight", vec, Map.of("category", "books"));
    when(mockRegion.get("k-inflight")).thenReturn(new Object[] {vec, "books"});

    // In-flight flush moves k-inflight into E_flushing before Path B starts
    Tier0VectorDeltaBuffer.FlushBatch<Object> inFlightBatch = buffer.beginFlush();
    assertThat(inFlightBatch).isNotNull();

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.YES));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));
      ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(localSender);

      ExecutorService flushPool = Executors.newSingleThreadExecutor();
      long elapsedMs;
      try {
        Future<?> abortFuture = flushPool.submit(() -> {
          Thread.sleep(30L);
          // abortFlush requires pathBBarrierLock.readLock()!
          buffer.abortFlush(inFlightBatch.getEpoch());
          return null;
        });

        HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, vec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .filterQuery("category:boks~1", "category")
            .build();
        when(mockContext.getArguments()).thenReturn(fuzzyCtx);

        long startNanos = System.nanoTime();
        new DistributedHybridKnnFunction().execute(mockContext);
        elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        abortFuture.get(5, TimeUnit.SECONDS);
      } finally {
        flushPool.shutdownNow();
      }

      // Must complete far below the 5,000 ms MAX_CONCURRENT_FLUSH_WAIT_MILLIS deadline
      assertThat(elapsedMs).isLessThan(2000L);
      assertThat(buffer.isFlushing()).isFalse();
      assertThat(buffer.getTotalSize()).isEqualTo(0);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(localSender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("k-inflight");
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void inFlightReadInvalidatesAndRetriesAcrossBucketDemotionAndRePromotion()
      throws Exception {
    float[] queryVec = new float[] {1f, 0f, 0f, 0f};
    float[] vBase = new float[] {0.50f, (float) Math.sqrt(1.0 - 0.25), 0f, 0f};
    float[] vOldTerm = new float[] {0.92f, (float) Math.sqrt(1.0 - 0.92 * 0.92), 0f, 0f};
    float[] vStale = new float[] {0.95f, (float) Math.sqrt(1.0 - 0.95 * 0.95), 0f, 0f};
    float[] vNewTerm = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99), 0f, 0f};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("tag", (String) pair[1], Field.Store.YES));
      return Collections.singletonList(doc);
    };

    // Sub-case (a): Path A (both rerankBeam=false and rerankBeam=true) when demotion -> remote
    // mutation -> re-promotion occurs strictly between buffer snapshot and searcher acquisition
    // WITHOUT advancing searcherEpoch. The ownershipGeneration fence MUST invalidate attempt 1 and
    // retry against the re-promoted term cut.
    for (boolean rerankBeam : new boolean[] {false, true}) {
      Tier0VectorRegistry.removeCache(mockCache);
      Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
      AtomicBoolean advisorIsPrimary = new AtomicBoolean(true);
      Map<Object, Object[]> backingEntries = new java.util.concurrent.ConcurrentHashMap<>();
      backingEntries.put("k_base", new Object[] {vBase, "all"});
      backingEntries.put("k_stale", new Object[] {vStale, "all"});
      backingEntries.put("k_old_term", new Object[] {vOldTerm, "all"});

      BucketAdvisor advisor = mock(BucketAdvisor.class);
      when(advisor.isPrimary()).thenAnswer(inv -> advisorIsPrimary.get());

      BucketRegion bucket = mock(BucketRegion.class);
      when(bucket.isDestroyed()).thenReturn(false);
      when(bucket.getBucketAdvisor()).thenReturn(advisor);
      when(bucket.keySet()).thenAnswer(inv -> new HashSet<>(backingEntries.keySet()));
      when(bucket.getEntry(any())).thenAnswer(inv -> {
        Object[] val = backingEntries.get(inv.getArgument(0));
        if (val == null) {
          return null;
        }
        EntrySnapshot es = mock(EntrySnapshot.class);
        when(es.getRawValue(true)).thenReturn(val);
        return es;
      });

      PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
      when(dataStore.getLocalBucketById(0)).thenReturn(bucket);

      PartitionedRegion pr = mock(PartitionedRegion.class);
      when(pr.isDestroyed()).thenReturn(false);
      when(pr.getFullPath()).thenReturn(REGION_PATH);
      when(pr.getRegionService()).thenReturn(mockCache);
      when(pr.getDataStore()).thenReturn(dataStore);
      when(mockContext.getDataSet()).thenReturn(pr);

      Tier0VectorBucketListener<Object, Object[]> listener = new Tier0VectorBucketListener<>(
          INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("tag", pair[1]));
      PartitionListener partitionListener = listener.createPartitionListener();
      partitionListener.afterRegionCreate(pr);

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        java.util.concurrent.atomic.AtomicInteger acquireCalls =
            new java.util.concurrent.atomic.AtomicInteger(0);
        IndexRepositoryImpl repo = new IndexRepositoryImpl(
            pr, writer, serializer, mockStats, pr, null, "lock", mockIndex) {
          @Override
          protected IndexSearcher acquireSearcher() throws IOException {
            IndexSearcher s = super.acquireSearcher();
            if (acquireCalls.incrementAndGet() == 1) {
              // Demote bucket -> mutate remotely -> re-promote locally, leaving searcherEpoch
              // untouched so ONLY the ownershipGeneration fence catches the stale term!
              advisorIsPrimary.set(false);
              partitionListener.afterSecondary(0);

              backingEntries.remove("k_old_term");
              backingEntries.remove("k_stale");
              backingEntries.put("k_new_term", new Object[] {vNewTerm, "all"});

              advisorIsPrimary.set(true);
              partitionListener.afterPrimary(0);
            }
            return s;
          }
        };

        // Initial Lucene segments hold k_base and k_stale; Term-1 Tier-0 holds k_old_term & k_stale
        repo.update("k_base", new Object[] {vBase, "all"});
        repo.update("k_stale", new Object[] {vStale, "all"});
        repo.commitAndRefreshBlocking();
        long epochBefore = repo.getSearcherEpoch();

        Tier0VectorDeltaBuffer<Object> term1Buffer =
            registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
        term1Buffer.put("k_old_term", vOldTerm, Map.of("tag", "all"));
        term1Buffer.put("k_stale", vStale, Map.of("tag", "all"));
        long genBefore = registry.getOwnershipGeneration(REGION_PATH, INDEX_NAME, 0);

        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, repo));
        when(mockRepoManager.collectIndexedKeysIfReady(0))
            .thenReturn(Set.of("k_base", "k_stale"));
        ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(localSender);

        HybridKnnQueryContext ctx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .addMetadataFilter("tag", "all")
            .rerankBeamCandidates(rerankBeam)
            .build();
        when(mockContext.getArguments()).thenReturn(ctx);

        new DistributedHybridKnnFunction().execute(mockContext);

        assertThat(acquireCalls.get()).isEqualTo(2);
        assertThat(repo.getSearcherEpoch()).isEqualTo(epochBefore);
        assertThat(registry.getOwnershipGeneration(REGION_PATH, INDEX_NAME, 0))
            .isGreaterThan(genBefore);
        assertThat(registry.getOwnershipFenceRetryCount()).isGreaterThanOrEqualTo(1L);

        ArgumentCaptor<TopEntriesCollector> captor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(localSender).lastResult(captor.capture());
        List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
        assertThat(hits).extracting(EntryScore::getKey).containsExactly("k_new_term", "k_base");
      }
    }

    // Sub-case (b): Path B (unsupported FuzzyQuery) when concurrent demotion + re-promotion occurs
    // from another thread right inside acquireSearcher() while Path B holds pathBWrite -> zero
    // deadlock with removeBucket/clear(), Path B invalidates and retries on the new term.
    Tier0VectorRegistry.removeCache(mockCache);
    Tier0VectorRegistry pathBRegistry = Tier0VectorRegistry.forCache(mockCache);
    AtomicBoolean pathBIsPrimary = new AtomicBoolean(true);
    Map<Object, Object[]> pathBEntries = new java.util.concurrent.ConcurrentHashMap<>();
    pathBEntries.put("k_old_fuzzy", new Object[] {vOldTerm, "books"});

    BucketAdvisor pathBAdvisor = mock(BucketAdvisor.class);
    when(pathBAdvisor.isPrimary()).thenAnswer(inv -> pathBIsPrimary.get());

    BucketRegion pathBBucket = mock(BucketRegion.class);
    when(pathBBucket.isDestroyed()).thenReturn(false);
    when(pathBBucket.getBucketAdvisor()).thenReturn(pathBAdvisor);
    when(pathBBucket.keySet()).thenAnswer(inv -> new HashSet<>(pathBEntries.keySet()));
    when(pathBBucket.getEntry(any())).thenAnswer(inv -> {
      Object[] val = pathBEntries.get(inv.getArgument(0));
      if (val == null) {
        return null;
      }
      EntrySnapshot es = mock(EntrySnapshot.class);
      when(es.getRawValue(true)).thenReturn(val);
      return es;
    });

    PartitionedRegionDataStore pathBStore = mock(PartitionedRegionDataStore.class);
    when(pathBStore.getLocalBucketById(0)).thenReturn(pathBBucket);
    PartitionedRegion pathBPr = mock(PartitionedRegion.class);
    when(pathBPr.isDestroyed()).thenReturn(false);
    when(pathBPr.getFullPath()).thenReturn(REGION_PATH);
    when(pathBPr.getRegionService()).thenReturn(mockCache);
    when(pathBPr.getDataStore()).thenReturn(pathBStore);
    when(mockContext.getDataSet()).thenReturn(pathBPr);

    Tier0VectorBucketListener<Object, Object[]> pathBListener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("tag", pair[1]));
    PartitionListener pathBPartListener = pathBListener.createPartitionListener();
    pathBPartListener.afterRegionCreate(pathBPr);

    ExecutorService ownershipPool = Executors.newSingleThreadExecutor();
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer =
            new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      Tier0VectorDeltaBuffer<Object> term1PathBBuffer =
          pathBRegistry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      term1PathBBuffer.put("k_old_fuzzy", vOldTerm, Map.of("tag", "books"));
      long pathBGenBefore = pathBRegistry.getOwnershipGeneration(REGION_PATH, INDEX_NAME, 0);

      java.util.concurrent.atomic.AtomicInteger pathBAcquires =
          new java.util.concurrent.atomic.AtomicInteger(0);
      IndexRepositoryImpl pathBRepo = new IndexRepositoryImpl(
          pathBPr, writer, serializer, mockStats, pathBPr, null, "lock", mockIndex) {
        @Override
        protected IndexSearcher acquireSearcher() throws IOException {
          IndexSearcher s = super.acquireSearcher();
          if (pathBAcquires.incrementAndGet() == 1) {
            assertThat(term1PathBBuffer.isPathBWriteHeldByCurrentThread()).isTrue();
            Future<?> transition = ownershipPool.submit(() -> {
              pathBIsPrimary.set(false);
              pathBPartListener.afterSecondary(0);
              pathBEntries.remove("k_old_fuzzy");
              pathBEntries.put("k_repromoted_fuzzy", new Object[] {vNewTerm, "books"});
              pathBIsPrimary.set(true);
              pathBPartListener.afterPrimary(0);
            });
            try {
              // Must finish immediately without deadlocking against pathBWrite!
              transition.get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
          }
          return s;
        }
      };

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, pathBRepo));
      when(mockRepoManager.collectIndexedKeysIfReady(0))
          .thenReturn(Collections.singleton("k_old_fuzzy"));
      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);

      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("tag:boks~1", "tag")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);

      new DistributedHybridKnnFunction().execute(mockContext);

      assertThat(pathBAcquires.get()).isEqualTo(2);
      assertThat(term1PathBBuffer.isPathBWriteHeldByCurrentThread()).isFalse();
      Tier0VectorDeltaBuffer<Object> term2PathBBuffer =
          pathBRegistry.getBuffer(REGION_PATH, INDEX_NAME, 0);
      assertThat(term2PathBBuffer).isNotNull().isNotSameAs(term1PathBBuffer);
      assertThat(term2PathBBuffer.isPathBWriteHeldByCurrentThread()).isFalse();
      assertThat(pathBRegistry.getOwnershipGeneration(REGION_PATH, INDEX_NAME, 0))
          .isGreaterThan(pathBGenBefore);
      assertThat(pathBRegistry.getOwnershipFenceRetryCount()).isGreaterThanOrEqualTo(1L);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("k_repromoted_fuzzy");
    } finally {
      ownershipPool.shutdownNow();
    }

    // Sub-case (c): Permanent demotion during acquireSearcher() without re-promotion MUST fail
    // over via InternalFunctionInvocationTargetException(PrimaryBucketException) and emit 0 hits.
    Tier0VectorRegistry.removeCache(mockCache);
    Tier0VectorRegistry demoteRegistry = Tier0VectorRegistry.forCache(mockCache);
    AtomicBoolean demoteIsPrimary = new AtomicBoolean(true);
    BucketAdvisor demoteAdvisor = mock(BucketAdvisor.class);
    when(demoteAdvisor.isPrimary()).thenAnswer(inv -> demoteIsPrimary.get());
    BucketRegion demoteBucket = mock(BucketRegion.class);
    when(demoteBucket.isDestroyed()).thenReturn(false);
    when(demoteBucket.getBucketAdvisor()).thenReturn(demoteAdvisor);
    PartitionedRegionDataStore demoteStore = mock(PartitionedRegionDataStore.class);
    when(demoteStore.getLocalBucketById(0)).thenReturn(demoteBucket);
    PartitionedRegion demotePr = mock(PartitionedRegion.class);
    when(demotePr.isDestroyed()).thenReturn(false);
    when(demotePr.getFullPath()).thenReturn(REGION_PATH);
    when(demotePr.getRegionService()).thenReturn(mockCache);
    when(demotePr.getDataStore()).thenReturn(demoteStore);
    when(mockContext.getDataSet()).thenReturn(demotePr);

    Tier0VectorBucketListener<Object, Object[]> demoteListener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("tag", pair[1]));
    PartitionListener demotePartListener = demoteListener.createPartitionListener();
    demotePartListener.afterRegionCreate(demotePr);

    demoteRegistry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0)
        .put("k_demoted", vOldTerm, Map.of("tag", "all"));

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer =
            new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl demoteRepo = new IndexRepositoryImpl(
          demotePr, writer, serializer, mockStats, demotePr, null, "lock", mockIndex) {
        @Override
        protected IndexSearcher acquireSearcher() throws IOException {
          IndexSearcher s = super.acquireSearcher();
          demoteIsPrimary.set(false);
          demotePartListener.afterSecondary(0);
          return s;
        }
      };
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, demoteRepo));
      ResultSender<TopEntriesCollector> demoteSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(demoteSender);

      HybridKnnQueryContext ctx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .build();
      when(mockContext.getArguments()).thenReturn(ctx);

      assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
          .isInstanceOf(InternalFunctionInvocationTargetException.class)
          .hasCauseInstanceOf(PrimaryBucketException.class);
      verify(demoteSender, never()).lastResult(any());
      assertThat(demoteRegistry.getOwnershipFenceRetryCount()).isGreaterThanOrEqualTo(1L);
    } finally {
      when(mockContext.getDataSet()).thenReturn(mockRegion);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void retryExhaustionThrowsInsteadOfMergingUnvalidatedCut() throws Exception {
    float[] queryVec = new float[] {1f, 0f, 0f, 0f};
    float[] vec = new float[] {0.95f, (float) Math.sqrt(1.0 - 0.95 * 0.95), 0f, 0f};
    LuceneSerializer<float[]> serializer = (idx, v) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, v, VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", "books", Field.Store.YES));
      return Collections.singletonList(doc);
    };

    long savedWaitMs = DistributedHybridKnnFunction.maxConcurrentFlushWaitMillisForTest;
    DistributedHybridKnnFunction.maxConcurrentFlushWaitMillisForTest = 25L;
    try {
      // Sub-case (a): Repeated ownership generation changes exhaust MAX_OWNERSHIP_FENCE_RETRIES
      // -> MUST explicitly throw PrimaryBucketException (wrapped) and emit ZERO hits.
      Tier0VectorRegistry.removeCache(mockCache);
      Tier0VectorRegistry ownRegistry = Tier0VectorRegistry.forCache(mockCache);
      ownRegistry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0)
          .put("k-exhaust", vec, Map.of("category", "books"));

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        java.util.concurrent.atomic.AtomicInteger ownAcquires =
            new java.util.concurrent.atomic.AtomicInteger(0);
        IndexRepositoryImpl flappingRepo = new IndexRepositoryImpl(
            mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex) {
          @Override
          protected IndexSearcher acquireSearcher() throws IOException {
            IndexSearcher s = super.acquireSearcher();
            ownAcquires.incrementAndGet();
            ownRegistry.advanceOwnershipGeneration(REGION_PATH, INDEX_NAME, 0);
            return s;
          }
        };
        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, flappingRepo));
        ResultSender<TopEntriesCollector> ownSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(ownSender);

        HybridKnnQueryContext ctx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .build();
        when(mockContext.getArguments()).thenReturn(ctx);

        assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
            .isInstanceOf(InternalFunctionInvocationTargetException.class)
            .hasCauseInstanceOf(PrimaryBucketException.class);
        verify(ownSender, never()).lastResult(any());
        assertThat(ownAcquires.get())
            .isEqualTo(DistributedHybridKnnFunction.MAX_OWNERSHIP_FENCE_RETRIES);
        assertThat(ownRegistry.getOwnershipFenceRetryCount())
            .isEqualTo(DistributedHybridKnnFunction.MAX_OWNERSHIP_FENCE_RETRIES);
      }

      // Sub-case (b): Repository stuck at odd searcherEpoch (in-progress commit never completes
      // within wait budget) -> MUST explicitly throw instead of merging an unvalidated odd cut!
      Tier0VectorRegistry.removeCache(mockCache);
      Tier0VectorRegistry oddRegistry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> oddBuffer =
          oddRegistry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      oddBuffer.put("k-odd", vec, Map.of("category", "books"));

      IndexRepository stuckOddEpochRepo = new IndexRepository() {
        @Override
        public void create(Object key, Object value) {}

        @Override
        public void update(Object key, Object value) {}

        @Override
        public void delete(Object key) {}

        @Override
        public void query(Query query, int limit, IndexResultCollector collector) {
          throw new AssertionError("Must NEVER query while searcherEpoch is odd");
        }

        @Override
        public long getSearcherEpoch() {
          return 1L;
        }

        @Override
        public void commit() {}

        @Override
        public Region<?, ?> getRegion() {
          return mockRegion;
        }

        @Override
        public boolean isClosed() {
          return false;
        }

        @Override
        public IndexWriter getWriter() {
          return null;
        }

        @Override
        public void cleanup() {}
      };
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, stuckOddEpochRepo));
      ResultSender<TopEntriesCollector> oddSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(oddSender);

      HybridKnnQueryContext oddCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .build();
      when(mockContext.getArguments()).thenReturn(oddCtx);

      assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
          .isInstanceOf(InternalFunctionInvocationTargetException.class)
          .hasCauseInstanceOf(PrimaryBucketException.class);
      verify(oddSender, never()).lastResult(any());
      assertThat(oddBuffer.isPathBWriteHeldByCurrentThread()).isFalse();

      // Sub-case (c): Path B (unsupported FuzzyQuery) wait exhaustion against a stuck flush ->
      // MUST explicitly throw instead of falling through with un-flushed Tier-0 entries!
      Tier0VectorRegistry.removeCache(mockCache);
      Tier0VectorRegistry pathBRegistry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> stuckBuffer =
          pathBRegistry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      stuckBuffer.put("k-stuck-fuzzy", vec, Map.of("category", "books"));
      Tier0VectorDeltaBuffer.FlushBatch<Object> stuckBatch = stuckBuffer.beginFlush();
      assertThat(stuckBatch).isNotNull();

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        IndexRepositoryImpl pathBRepo = new IndexRepositoryImpl(
            mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);
        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, pathBRepo));
        ResultSender<TopEntriesCollector> fuzzySender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(fuzzySender);

        HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .filterQuery("category:boks~1", "category")
            .build();
        when(mockContext.getArguments()).thenReturn(fuzzyCtx);

        assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
            .isInstanceOf(InternalFunctionInvocationTargetException.class)
            .hasCauseInstanceOf(PrimaryBucketException.class);
        verify(fuzzySender, never()).lastResult(any());
        assertThat(stuckBuffer.isPathBWriteHeldByCurrentThread()).isFalse();
      } finally {
        stuckBuffer.abortFlush(stuckBatch.getEpoch());
      }
    } finally {
      DistributedHybridKnnFunction.maxConcurrentFlushWaitMillisForTest = savedWaitMs;
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void singleFlightFlushLockSerializesAeqCommitEvictAndPathBFlushAbort() throws Exception {
    float[] queryVec = new float[] {1f, 0f, 0f, 0f};
    float[] v1Stale = new float[] {0.30f, (float) Math.sqrt(1.0 - 0.09), 0f, 0f};
    float[] v2Fresh = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99), 0f, 0f};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.YES));
      return Collections.singletonList(doc);
    };

    // Sub-case (a): Concurrent AEQ LuceneEventListener (holding flushLock while reading v1) vs
    // Path-B FuzzyQuery (holding pathBWrite) MUST serialize single-flight without deadlock and
    // without letting stale AEQ v1 overwrite newer v2 in Lucene or evict v2 from Tier-0!
    Tier0VectorRegistry.removeCache(mockCache);
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    buffer.put("k", v1Stale, Map.of("category", "books"));

    java.util.concurrent.ConcurrentHashMap<Object, Object[]> liveRegionValues =
        new java.util.concurrent.ConcurrentHashMap<>();
    liveRegionValues.put("k", new Object[] {v1Stale, "books"});

    CountDownLatch aeqReadV1Entered = new CountDownLatch(1);
    CountDownLatch allowAeqToProceed = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger activeCommitOrUpdate =
        new java.util.concurrent.atomic.AtomicInteger(0);
    java.util.concurrent.atomic.AtomicInteger maxConcurrentFlushers =
        new java.util.concurrent.atomic.AtomicInteger(0);

    BucketRegion mockBucketRegion = mock(BucketRegion.class);
    when(mockBucketRegion.getId()).thenReturn(0);
    when(mockBucketRegion.isDestroyed()).thenReturn(false);

    Region<Object, Object> aeqRegion = mock(Region.class);
    when(aeqRegion.getFullPath()).thenReturn(REGION_PATH);
    when(aeqRegion.getEntry("k")).thenAnswer(inv -> {
      Object[] snapshotVal = liveRegionValues.get("k");
      EntrySnapshot es = mock(EntrySnapshot.class);
      when(es.getRawValue(true)).thenAnswer(rawInv -> {
        aeqReadV1Entered.countDown();
        allowAeqToProceed.await(5, TimeUnit.SECONDS);
        return snapshotVal;
      });
      return es;
    });

    when(mockRegion.getEntry("k")).thenAnswer(inv -> {
      Object[] val = liveRegionValues.get("k");
      if (val == null) {
        return null;
      }
      EntrySnapshot es = mock(EntrySnapshot.class);
      when(es.getRawValue(true)).thenReturn(val);
      return es;
    });
    when(mockRegion.get("k")).thenAnswer(inv -> liveRegionValues.get("k"));

    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockBucketRegion, writer, serializer, mockStats, mockBucketRegion, null, "lock",
          mockIndex) {
        @Override
        public void update(Object key, Object value) throws IOException {
          int active = activeCommitOrUpdate.incrementAndGet();
          maxConcurrentFlushers.accumulateAndGet(active, Math::max);
          try {
            super.update(key, value);
          } finally {
            activeCommitOrUpdate.decrementAndGet();
          }
        }

        @Override
        public synchronized void commitAndRefreshBlocking() throws IOException {
          int active = activeCommitOrUpdate.incrementAndGet();
          maxConcurrentFlushers.accumulateAndGet(active, Math::max);
          try {
            super.commitAndRefreshBlocking();
          } finally {
            activeCommitOrUpdate.decrementAndGet();
          }
        }
      };

      when(mockRepoManager.getIndex()).thenReturn(mockIndex);
      when(mockRepoManager.getRepository(eq(aeqRegion), eq("k"), any())).thenReturn(repo);
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      AsyncEvent aeqEvent = mock(AsyncEvent.class);
      when(aeqEvent.getRegion()).thenReturn(aeqRegion);
      when(aeqEvent.getKey()).thenReturn("k");

      LuceneEventListener aeqListener = new LuceneEventListener(mockCache, mockRepoManager);
      Future<Boolean> aeqFuture = pool.submit(() -> aeqListener.processEvents(List.of(aeqEvent)));

      assertThat(aeqReadV1Entered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(buffer.isFlushLocked()).isTrue();

      // Client updates "k" -> v2 while AEQ is paused inside flushLock holding stale v1
      liveRegionValues.put("k", new Object[] {v2Fresh, "books"});
      buffer.put("k", v2Fresh, Map.of("category", "books"));

      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);

      Future<?> pathBFuture = pool.submit(() -> new DistributedHybridKnnFunction().execute(
          mockContext));

      // Let Path B contend on flushLock (must drop pathBWrite so AEQ evictCommitted won't
      // deadlock), then release AEQ.
      Thread.sleep(30L);
      assertThat(pathBFuture.isDone()).isFalse();
      allowAeqToProceed.countDown();

      assertThat(aeqFuture.get(5, TimeUnit.SECONDS)).isTrue();
      pathBFuture.get(5, TimeUnit.SECONDS);

      assertThat(maxConcurrentFlushers.get()).isEqualTo(1);
      assertThat(buffer.isFlushLocked()).isFalse();
      assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();
      assertThat(buffer.getTotalSize()).isEqualTo(0);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("k");
      float expectedScoreV2 =
          VectorSimilarityScorer.score(queryVec, v2Fresh, VectorSimilarityFunction.COSINE);
      assertThat(hits.get(0).getScore()).isCloseTo(expectedScoreV2, within(1e-4f));

      // Sub-case (b): Competing flushBucket abortFlush (post-commit IOException) vs concurrent
      // AEQ LuceneEventListener batch MUST serialize strictly under flushLock!
      buffer.put("k-abort", v2Fresh, Map.of("category", "books"));
      liveRegionValues.put("k-abort", new Object[] {v2Fresh, "books"});
      CountDownLatch abortFlushInsideCommit = new CountDownLatch(1);
      CountDownLatch allowAbortToThrow = new CountDownLatch(1);
      AtomicBoolean failFirstCommit = new AtomicBoolean(true);
      java.util.concurrent.atomic.AtomicInteger subBActive =
          new java.util.concurrent.atomic.AtomicInteger(0);
      java.util.concurrent.atomic.AtomicInteger subBMaxConcurrent =
          new java.util.concurrent.atomic.AtomicInteger(0);

      IndexRepositoryImpl abortingRepo = new IndexRepositoryImpl(
          mockBucketRegion, writer, serializer, mockStats, mockBucketRegion, null, "lock",
          mockIndex) {
        @Override
        public synchronized void commitAndRefreshBlocking() throws IOException {
          int active = subBActive.incrementAndGet();
          subBMaxConcurrent.accumulateAndGet(active, Math::max);
          try {
            if (failFirstCommit.compareAndSet(true, false)) {
              abortFlushInsideCommit.countDown();
              try {
                allowAbortToThrow.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
              }
              throw new IOException("injected post-update refresh failure");
            }
            super.commitAndRefreshBlocking();
          } finally {
            subBActive.decrementAndGet();
          }
        }
      };

      Region<Object, Object> aeqRegionB = mock(Region.class);
      when(aeqRegionB.getFullPath()).thenReturn(REGION_PATH);
      when(aeqRegionB.getEntry("k-abort")).thenAnswer(inv -> {
        EntrySnapshot es = mock(EntrySnapshot.class);
        when(es.getRawValue(true)).thenReturn(liveRegionValues.get("k-abort"));
        return es;
      });
      when(mockRepoManager.getRepository(eq(aeqRegionB), eq("k-abort"), any()))
          .thenReturn(abortingRepo);
      AsyncEvent aeqEventB = mock(AsyncEvent.class);
      when(aeqEventB.getRegion()).thenReturn(aeqRegionB);
      when(aeqEventB.getKey()).thenReturn("k-abort");

      Future<?> failingFlushFuture = pool.submit(() -> {
        assertThatThrownBy(() -> registry.flushBucket(REGION_PATH, INDEX_NAME, 0, abortingRepo,
            entry -> liveRegionValues.get(entry.getKey()))).isInstanceOf(IOException.class);
      });
      assertThat(abortFlushInsideCommit.await(5, TimeUnit.SECONDS)).isTrue();

      Future<Boolean> aeqWaitFuture =
          pool.submit(() -> aeqListener.processEvents(List.of(aeqEventB)));
      Thread.sleep(25L);
      // AEQ MUST block on flushLock until failingFlush finishes abortFlush() and unlocks!
      assertThat(aeqWaitFuture.isDone()).isFalse();

      allowAbortToThrow.countDown();
      failingFlushFuture.get(5, TimeUnit.SECONDS);
      assertThat(aeqWaitFuture.get(5, TimeUnit.SECONDS)).isTrue();

      assertThat(subBMaxConcurrent.get()).isEqualTo(1);
      assertThat(buffer.isFlushing()).isFalse();
      assertThat(buffer.isFlushLocked()).isFalse();
      assertThat(buffer.getTotalSize()).isEqualTo(0);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void writerPausedBetweenBucketUpdateAndTier0PinNeverDeadlocksOrLeaksDuringPathAAndPathBDrain()
      throws Exception {
    float[] queryVec = new float[] {1f, 0f, 0f, 0f};
    float[] v1 = new float[] {0.40f, (float) Math.sqrt(1.0 - 0.16), 0f, 0f};
    float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99), 0f, 0f};
    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    float expectedScoreV1 =
        VectorSimilarityScorer.score(queryVec, v1, VectorSimilarityFunction.COSINE);
    float expectedScoreV2 =
        VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.YES));
      return Collections.singletonList(doc);
    };

    // Sub-case (a): Path B (unsupported FuzzyQuery) while writer w2 ALREADY updated BucketRegion
    // to v2 and holds the RegionEntry lock while paused/blocked before acquiring
    // pathBBarrierLock.readLock() in Tier0VectorDeltaBuffer.put().
    // Path B MUST drain strictly the immutable FlushBatch payload (v1), NEVER touch BucketRegion
    // (zero deadlock!), NEVER leak unpinned v2, and unblock w2 cleanly.
    Tier0VectorRegistry.removeCache(mockCache);
    Tier0VectorRegistry registryB = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> bufferB =
        registryB.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    bufferB.put("k", v1, Map.of("category", "books"), payloadV1);

    Object regionEntryLock = new Object();
    java.util.concurrent.ConcurrentHashMap<Object, Object[]> liveBucketB =
        new java.util.concurrent.ConcurrentHashMap<>();
    liveBucketB.put("k", payloadV1);

    when(mockRegion.getEntry("k")).thenAnswer(inv -> {
      throw new AssertionError("Path B must NEVER read live BucketRegion when DeltaEntry holds "
          + "immutable regionValue");
    });
    when(mockRegion.get("k")).thenAnswer(inv -> {
      throw new AssertionError("Path B must NEVER read live BucketRegion when DeltaEntry holds "
          + "immutable regionValue");
    });

    CountDownLatch w2UpdatedBucketHoldingEntryLock = new CountDownLatch(1);
    CountDownLatch pathBHoldsWriteBarrier = new CountDownLatch(1);
    CountDownLatch allowPathBToContinue = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repoB = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex) {
        @Override
        public void update(Object key, Object value) throws IOException {
          if (bufferB.isPathBWriteHeldByCurrentThread()) {
            pathBHoldsWriteBarrier.countDown();
            try {
              allowPathBToContinue.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ie) {
              Thread.currentThread().interrupt();
            }
          }
          super.update(key, value);
        }
      };
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repoB));

      Future<?> writerW2 = pool.submit(() -> {
        synchronized (regionEntryLock) {
          // Writer updates BucketRegion to v2, then waits to pin Tier-0 while holding entry lock.
          liveBucketB.put("k", payloadV2);
          w2UpdatedBucketHoldingEntryLock.countDown();
          try {
            assertThat(pathBHoldsWriteBarrier.await(5, TimeUnit.SECONDS)).isTrue();
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return;
          }
          // Release Path B so Path B finishes draining while w2 blocks on pathBBarrierLock.readLock
          allowPathBToContinue.countDown();
          bufferB.put("k", v2, Map.of("category", "books"), payloadV2);
        }
      });

      assertThat(w2UpdatedBucketHoldingEntryLock.await(5, TimeUnit.SECONDS)).isTrue();

      ResultSender<TopEntriesCollector> pathBSender1 = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender1);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);

      new DistributedHybridKnnFunction().execute(mockContext);
      writerW2.get(5, TimeUnit.SECONDS);

      ArgumentCaptor<TopEntriesCollector> captorB1 =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender1).lastResult(captorB1.capture());
      List<EntryScore<Object>> hitsB1 = captorB1.getValue().getEntries().getHits();
      assertThat(hitsB1).extracting(EntryScore::getKey).containsExactly("k");
      assertThat(hitsB1.get(0).getScore()).isCloseTo(expectedScoreV1, within(1e-4f));

      // After w2 finishes pinning v2 into Tier-0, subsequent Path-B query observes v2.
      ResultSender<TopEntriesCollector> pathBSender2 = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender2);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> captorB2 =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender2).lastResult(captorB2.capture());
      List<EntryScore<Object>> hitsB2 = captorB2.getValue().getEntries().getHits();
      assertThat(hitsB2.get(0).getScore()).isCloseTo(expectedScoreV2, within(1e-4f));
    } finally {
      pool.shutdownNow();
    }

    // Sub-case (b): Path A (LuceneEventListener) while writer w2 ALREADY updated BucketRegion to
    // v2 and is PAUSED before pinning Tier-0 -> Path A MUST drain immutable boundEntry (v1) without
    // reading BucketRegion, commit v1, evict w1, and a concurrent hybrid read before w2's pin MUST
    // observe v1 (zero unpinned v2 leakage!).
    Tier0VectorRegistry.removeCache(mockCache);
    Tier0VectorRegistry registryA = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> bufferA =
        registryA.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    bufferA.put("k", v1, Map.of("category", "books"), payloadV1);

    BucketRegion mockBucketA = mock(BucketRegion.class);
    when(mockBucketA.getId()).thenReturn(0);
    when(mockBucketA.isDestroyed()).thenReturn(false);

    Region<Object, Object> aeqRegionA = mock(Region.class);
    when(aeqRegionA.getFullPath()).thenReturn(REGION_PATH);
    when(aeqRegionA.getEntry("k")).thenAnswer(inv -> {
      throw new AssertionError("Path A must NEVER read live BucketRegion when DeltaEntry holds "
          + "immutable regionValue");
    });

    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repoA = new IndexRepositoryImpl(
          mockBucketA, writer, serializer, mockStats, mockBucketA, null, "lock", mockIndex);
      when(mockRepoManager.getIndex()).thenReturn(mockIndex);
      when(mockRepoManager.getRepository(eq(aeqRegionA), eq("k"), any())).thenReturn(repoA);
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repoA));

      AsyncEvent aeqEventV1 = mock(AsyncEvent.class);
      when(aeqEventV1.getRegion()).thenReturn(aeqRegionA);
      when(aeqEventV1.getKey()).thenReturn("k");

      // w2 has updated BucketRegion to v2, but is paused BEFORE calling bufferA.put(v2)!
      LuceneEventListener aeqListener = new LuceneEventListener(mockCache, mockRepoManager);
      assertThat(aeqListener.processEvents(List.of(aeqEventV1))).isTrue();
      assertThat(bufferA.getTotalSize()).isEqualTo(0);

      // Hybrid read while w2 is STILL paused before pin sees strictly v1 (zero v2 leakage)
      ResultSender<TopEntriesCollector> pathASender1 = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathASender1);
      HybridKnnQueryContext ctxA = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(ctxA);

      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> captorA1 =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathASender1).lastResult(captorA1.capture());
      List<EntryScore<Object>> hitsA1 = captorA1.getValue().getEntries().getHits();
      assertThat(hitsA1.get(0).getScore()).isCloseTo(expectedScoreV1, within(1e-4f));

      // Now w2 resumes and pins v2 into Tier-0 -> hybrid read immediately observes v2!
      bufferA.put("k", v2, Map.of("category", "books"), payloadV2);
      ResultSender<TopEntriesCollector> pathASender2 = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathASender2);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> captorA2 =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathASender2).lastResult(captorA2.capture());
      List<EntryScore<Object>> hitsA2 = captorA2.getValue().getEntries().getHits();
      assertThat(hitsA2.get(0).getScore()).isCloseTo(expectedScoreV2, within(1e-4f));

      // Sub-case (c): If w2 pins seq2 DURING w1's repo.update/commit, evictCommittedEntries MUST
      // NOT evict w2 under w1's flush!
      Tier0VectorRegistry.removeCache(mockCache);
      Tier0VectorRegistry registryC = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> bufferC =
          registryC.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      long seq1 = bufferC.put("k", v1, Map.of("category", "books"), payloadV1);
      long[] seq2Holder = new long[] {-1L};

      IndexRepositoryImpl repoC = new IndexRepositoryImpl(
          mockBucketA, writer, serializer, mockStats, mockBucketA, null, "lock", mockIndex) {
        @Override
        public void update(Object key, Object value) throws IOException {
          super.update(key, value);
          // w2 pins strictly after Path A read boundEntry(w1) and before evictCommittedEntries
          seq2Holder[0] = bufferC.put("k", v2, Map.of("category", "books"), payloadV2);
        }
      };
      when(mockRepoManager.getRepository(eq(aeqRegionA), eq("k"), any())).thenReturn(repoC);
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repoC));

      assertThat(aeqListener.processEvents(List.of(aeqEventV1))).isTrue();
      assertThat(seq2Holder[0]).isGreaterThan(seq1);
      // w2 MUST survive in Tier-0 with exact sequence seq2 and payload v2!
      assertThat(bufferC.getTotalSize()).isEqualTo(1);
      assertThat(bufferC.getEntry("k").getSequence()).isEqualTo(seq2Holder[0]);
      assertThat(bufferC.getEntry("k").getRegionValue()).isSameAs(payloadV2);

      ResultSender<TopEntriesCollector> pathCSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathCSender);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> captorC =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathCSender).lastResult(captorC.capture());
      List<EntryScore<Object>> hitsC = captorC.getValue().getEntries().getHits();
      assertThat(hitsC.get(0).getScore()).isCloseTo(expectedScoreV2, within(1e-4f));
    }
  }

  /**
   * Verifies Theorem 2(1) Path-A version fencing and post-commit/pre-refresh recovery across all
   * three v19 schedules: (a) writer paused between AEQ enqueue and Tier-0 pin while Path A runs
   * (zero pre-pin publication); (b) delayed stale AEQ event arriving after Path B committed and
   * evicted a newer value, a delete, and a delete+recreate (zero stale regression or resurrection);
   * and (c) interruption strictly after {@code IndexWriter.commit()} and before
   * {@code SearcherManager.maybeRefreshBlocking()} / eviction under {@code flushLock} on both Path
   * B and Path A (zero visibility loss, zero duplicate hits, and clean retry recovery).
   */
  @Test
  @SuppressWarnings("unchecked")
  public void pathAEnforcesPrePinFenceStaleAeqRegressionRejectionAndPostCommitPreRefreshRecovery()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.4f, 0.9165151f};
    float[] v2 = new float[] {0.95f, 0.3122499f};
    float[] v3 = new float[] {0.99f, 0.14106736f};
    float scoreV1 = VectorSimilarityScorer.score(queryVec, v1, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    float scoreV3 = VectorSimilarityScorer.score(queryVec, v3, VectorSimilarityFunction.COSINE);
    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    Object[] payloadV3 = new Object[] {v3, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketRegion mockBucket = mock(BucketRegion.class);
    when(mockBucket.getId()).thenReturn(0);
    when(mockBucket.isDestroyed()).thenReturn(false);

    Region<Object, Object> aeqRegion = mock(Region.class);
    when(aeqRegion.getFullPath()).thenReturn(REGION_PATH);
    when(aeqRegion.getEntry(any())).thenAnswer(inv -> {
      throw new AssertionError("Path A must never read live BucketRegion on a Tier-0 bucket");
    });

    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    registry.markIndexManaged(REGION_PATH, INDEX_NAME);

    java.util.concurrent.atomic.AtomicInteger repoUpdates =
        new java.util.concurrent.atomic.AtomicInteger(0);
    java.util.concurrent.atomic.AtomicInteger repoDeletes =
        new java.util.concurrent.atomic.AtomicInteger(0);
    java.util.concurrent.atomic.AtomicInteger repoCommits =
        new java.util.concurrent.atomic.AtomicInteger(0);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockBucket, writer, serializer, mockStats, mockBucket, null, "lock", mockIndex) {
        @Override
        public void update(Object key, Object value) throws IOException {
          repoUpdates.incrementAndGet();
          super.update(key, value);
        }

        @Override
        public void delete(Object key) throws IOException {
          repoDeletes.incrementAndGet();
          super.delete(key);
        }

        @Override
        public synchronized void commit() throws IOException {
          repoCommits.incrementAndGet();
          super.commit();
        }

        @Override
        public synchronized void commitAndRefreshBlocking() throws IOException {
          repoCommits.incrementAndGet();
          super.commitAndRefreshBlocking();
        }
      };

      when(mockRepoManager.getRepository(eq(aeqRegion), any(), any())).thenReturn(repo);
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      LuceneEventListener aeqListener = new LuceneEventListener(mockCache, mockRepoManager);
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      HybridKnnQueryContext pathBCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();

      // Schedule (a): Pre-pin fence on BOTH cold-start (buffer == null) and post-pin empty slot.
      EventID idCold = new EventID(new byte[] {1}, 1L, 1L);
      GatewaySenderEventImpl coldEvent = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(coldEvent).getRegion();
      when(coldEvent.getKey()).thenReturn("k-prepin");
      when(coldEvent.getOperation()).thenReturn(Operation.CREATE);
      when(coldEvent.getDeserializedValue()).thenReturn(payloadV1);
      when(coldEvent.getEventId()).thenReturn(idCold);

      long epochBeforeCold = repo.getSearcherEpoch();
      assertThat(aeqListener.processEvents(List.of(coldEvent))).isFalse();
      assertThat(repoUpdates.get()).isEqualTo(0);
      assertThat(repoDeletes.get()).isEqualTo(0);
      assertThat(repoCommits.get()).isEqualTo(0);
      assertThat(repo.getSearcherEpoch()).isEqualTo(epochBeforeCold);
      assertThat(registry.getDeferredUnpinnedAeqEventsCount()).isEqualTo(1L);

      // Hybrid read observes zero unpinned publication.
      ResultSender<TopEntriesCollector> prePinSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(prePinSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> prePinCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(prePinSender).lastResult(prePinCaptor.capture());
      List<EntryScore<Object>> prePinHits = prePinCaptor.getValue().getEntries().getHits();
      assertThat(prePinHits).isEmpty();

      // Once writer pins k-prepin into Tier-0, AEQ retry commits cleanly and returns true.
      Tier0VectorDeltaBuffer<Object> buffer =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      buffer.put("k-prepin", v1, Map.of("category", "books"), payloadV1, idCold);
      assertThat(aeqListener.processEvents(List.of(coldEvent))).isTrue();
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getPinnedEventSequence(idCold)).isEqualTo(-1L);

      // Also verify pre-pin fence when buffer already exists (post-eviction empty slot for
      // k-prepin2)
      EventID idPostEvict = new EventID(new byte[] {1}, 1L, 2L);
      GatewaySenderEventImpl postEvictUnpinned = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(postEvictUnpinned).getRegion();
      when(postEvictUnpinned.getKey()).thenReturn("k-prepin2");
      when(postEvictUnpinned.getOperation()).thenReturn(Operation.CREATE);
      when(postEvictUnpinned.getDeserializedValue()).thenReturn(payloadV2);
      when(postEvictUnpinned.getEventId()).thenReturn(idPostEvict);
      int updatesBefore = repoUpdates.get();
      int commitsBefore = repoCommits.get();
      assertThat(aeqListener.processEvents(List.of(postEvictUnpinned))).isFalse();
      assertThat(repoUpdates.get()).isEqualTo(updatesBefore);
      assertThat(repoCommits.get()).isEqualTo(commitsBefore);

      // Schedule (b): Delayed stale AEQ events arriving after Path B committed & evicted newer
      // overwrite v2, delete tombstone, and recreate v3.
      EventID idW1 = new EventID(new byte[] {1}, 2L, 10L);
      EventID idW2 = new EventID(new byte[] {1}, 2L, 11L);
      EventID idDel = new EventID(new byte[] {1}, 2L, 12L);
      EventID idW3 = new EventID(new byte[] {1}, 2L, 13L);

      long seqW1 = buffer.put("k-stale", v1, Map.of("category", "books"), payloadV1, idW1);
      long seqW2 = buffer.put("k-stale", v2, Map.of("category", "books"), payloadV2, idW2);
      assertThat(seqW2).isGreaterThan(seqW1);

      // Path B commits & evicts v2 -> Tier-0 empty and maxCommittedSequence("k-stale") == seqW2.
      ResultSender<TopEntriesCollector> pathBSenderW2 = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSenderW2);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getMaxCommittedSequence("k-stale")).isEqualTo(seqW2);

      GatewaySenderEventImpl staleEventW1 = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(staleEventW1).getRegion();
      when(staleEventW1.getKey()).thenReturn("k-stale");
      when(staleEventW1.getOperation()).thenReturn(Operation.CREATE);
      when(staleEventW1.getDeserializedValue()).thenReturn(payloadV1);
      when(staleEventW1.getEventId()).thenReturn(idW1);

      int updatesPreStale = repoUpdates.get();
      int deletesPreStale = repoDeletes.get();
      int commitsPreStale = repoCommits.get();
      assertThat(aeqListener.processEvents(List.of(staleEventW1))).isTrue();
      assertThat(repoUpdates.get()).isEqualTo(updatesPreStale);
      assertThat(repoDeletes.get()).isEqualTo(deletesPreStale);
      assertThat(repoCommits.get()).isEqualTo(commitsPreStale);
      assertThat(registry.getStaleAeqEventsDroppedCount()).isEqualTo(1L);
      assertThat(buffer.getPinnedEventSequence(idW1)).isEqualTo(-1L);

      // Hybrid read still observes v2 (zero regression to v1).
      ResultSender<TopEntriesCollector> afterStaleW1Sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(afterStaleW1Sender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> afterStaleW1Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(afterStaleW1Sender).lastResult(afterStaleW1Captor.capture());
      List<EntryScore<Object>> afterStaleW1Hits =
          afterStaleW1Captor.getValue().getEntries().getHits();
      assertThat(afterStaleW1Hits).filteredOn(h -> "k-stale".equals(h.getKey()))
          .singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f)));

      // Delete k-stale via Path B -> delayed put event idW2 MUST NOT resurrect deleted key!
      long seqDel = buffer.destroy("k-stale", idDel);
      assertThat(seqDel).isGreaterThan(seqW2);
      ResultSender<TopEntriesCollector> pathBSenderDel = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSenderDel);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getMaxCommittedSequence("k-stale")).isEqualTo(seqDel);

      GatewaySenderEventImpl staleEventW2 = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(staleEventW2).getRegion();
      when(staleEventW2.getKey()).thenReturn("k-stale");
      when(staleEventW2.getOperation()).thenReturn(Operation.UPDATE);
      when(staleEventW2.getDeserializedValue()).thenReturn(payloadV2);
      when(staleEventW2.getEventId()).thenReturn(idW2);
      int updatesPreResurrect = repoUpdates.get();
      assertThat(aeqListener.processEvents(List.of(staleEventW2))).isTrue();
      assertThat(repoUpdates.get()).isEqualTo(updatesPreResurrect);
      assertThat(registry.getStaleAeqEventsDroppedCount()).isEqualTo(2L);

      // Recreate k-stale with v3 via Path B -> delayed destroy event idDel MUST NOT wipe out v3!
      long seqW3 = buffer.put("k-stale", v3, Map.of("category", "books"), payloadV3, idW3);
      assertThat(seqW3).isGreaterThan(seqDel);
      ResultSender<TopEntriesCollector> pathBSenderW3 = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSenderW3);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getMaxCommittedSequence("k-stale")).isEqualTo(seqW3);

      GatewaySenderEventImpl staleEventDel = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(staleEventDel).getRegion();
      when(staleEventDel.getKey()).thenReturn("k-stale");
      when(staleEventDel.getOperation()).thenReturn(Operation.DESTROY);
      when(staleEventDel.getEventId()).thenReturn(idDel);
      int deletesPreWipe = repoDeletes.get();
      assertThat(aeqListener.processEvents(List.of(staleEventDel))).isTrue();
      assertThat(repoDeletes.get()).isEqualTo(deletesPreWipe);
      assertThat(registry.getStaleAeqEventsDroppedCount()).isEqualTo(3L);

      ResultSender<TopEntriesCollector> afterRecreateSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(afterRecreateSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> afterRecreateCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(afterRecreateSender).lastResult(afterRecreateCaptor.capture());
      List<EntryScore<Object>> afterRecreateHits =
          afterRecreateCaptor.getValue().getEntries().getHits();
      assertThat(afterRecreateHits).filteredOn(h -> "k-stale".equals(h.getKey()))
          .singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV3, within(1e-4f)));

      // Schedule (c): Failure strictly AFTER IndexWriter.commit() succeeds and BEFORE
      // SearcherManager.maybeRefreshBlocking() / eviction on BOTH Path B and Path A.
      EventID idPostCommitB = new EventID(new byte[] {1}, 3L, 20L);
      long seqPostCommitB =
          buffer.put("k-postcommit-b", v1, Map.of("category", "books"), payloadV1, idPostCommitB);
      AtomicBoolean failOnce = new AtomicBoolean(true);
      IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(() -> {
        if (failOnce.compareAndSet(true, false)) {
          throw new RuntimeException("simulated interruption after commit before refresh (Path B)");
        }
      });

      ResultSender<TopEntriesCollector> failPathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(failPathBSender);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      boolean threwPathB = false;
      try {
        new DistributedHybridKnnFunction().execute(mockContext);
      } catch (RuntimeException expected) {
        threwPathB = true;
        Throwable root = expected;
        while (root.getCause() != null) {
          root = root.getCause();
        }
        assertThat(expected.getMessage() + " | " + root.getMessage())
            .contains("simulated interruption");
      } finally {
        IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(null);
      }
      assertThat(threwPathB).isTrue();

      // Even searcherEpoch, released flushLock, E_flushing cleared, entry restored to E_active,
      // and committedKeySequences NOT prematurely advanced.
      assertThat(repo.getSearcherEpoch() & 1L).isEqualTo(0L);
      assertThat(buffer.isFlushLocked()).isFalse();
      assertThat(buffer.isFlushing()).isFalse();
      assertThat(buffer.getEntry("k-postcommit-b")).isNotNull();
      assertThat(buffer.getEntry("k-postcommit-b").getSequence()).isEqualTo(seqPostCommitB);
      assertThat(buffer.getMaxCommittedSequence("k-postcommit-b")).isEqualTo(0L);

      // Immediate hybrid read observes k-postcommit-b with zero visibility loss & zero duplicates.
      ResultSender<TopEntriesCollector> midRecoverSenderB = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(midRecoverSenderB);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> midRecoverCaptorB =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(midRecoverSenderB).lastResult(midRecoverCaptorB.capture());
      List<EntryScore<Object>> midRecoverHitsB =
          midRecoverCaptorB.getValue().getEntries().getHits();
      assertThat(midRecoverHitsB).filteredOn(h -> "k-postcommit-b".equals(h.getKey()))
          .singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV1, within(1e-4f)));

      // Clean Path-B retry refreshes searcherManager, records committed sequence, drains Tier-0.
      ResultSender<TopEntriesCollector> retryPathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(retryPathBSender);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getEntry("k-postcommit-b")).isNull();
      assertThat(buffer.getMaxCommittedSequence("k-postcommit-b")).isEqualTo(seqPostCommitB);

      // Now Path A failure strictly after writer.commit() before maybeRefreshBlocking()/eviction.
      EventID idPostCommitA = new EventID(new byte[] {1}, 3L, 21L);
      long seqPostCommitA =
          buffer.put("k-postcommit-a", v2, Map.of("category", "books"), payloadV2, idPostCommitA);
      GatewaySenderEventImpl postCommitAEvent = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(postCommitAEvent).getRegion();
      when(postCommitAEvent.getKey()).thenReturn("k-postcommit-a");
      when(postCommitAEvent.getOperation()).thenReturn(Operation.CREATE);
      when(postCommitAEvent.getDeserializedValue()).thenReturn(payloadV2);
      when(postCommitAEvent.getEventId()).thenReturn(idPostCommitA);

      AtomicBoolean failOnceA = new AtomicBoolean(true);
      IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(() -> {
        if (failOnceA.compareAndSet(true, false)) {
          throw new RuntimeException("simulated interruption after commit before refresh (Path A)");
        }
      });
      try {
        assertThatThrownBy(() -> aeqListener.processEvents(List.of(postCommitAEvent)))
            .isInstanceOf(RuntimeException.class)
            .hasMessageContaining("simulated interruption");
      } finally {
        IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(null);
      }

      assertThat(repo.getSearcherEpoch() & 1L).isEqualTo(0L);
      assertThat(buffer.isFlushLocked()).isFalse();
      assertThat(buffer.getEntry("k-postcommit-a")).isNotNull();
      assertThat(buffer.getPinnedEventSequence(idPostCommitA)).isEqualTo(seqPostCommitA);
      assertThat(buffer.getMaxCommittedSequence("k-postcommit-a")).isEqualTo(0L);

      // Immediate hybrid read observes k-postcommit-a cleanly with zero loss and zero duplicates.
      ResultSender<TopEntriesCollector> midRecoverSenderA = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(midRecoverSenderA);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> midRecoverCaptorA =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(midRecoverSenderA).lastResult(midRecoverCaptorA.capture());
      List<EntryScore<Object>> midRecoverHitsA =
          midRecoverCaptorA.getValue().getEntries().getHits();
      assertThat(midRecoverHitsA).filteredOn(h -> "k-postcommit-a".equals(h.getKey()))
          .singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f)));

      // Retry under flushLock succeeds, drains Tier-0 cleanly to 0, and acknowledges idPostCommitA.
      assertThat(aeqListener.processEvents(List.of(postCommitAEvent))).isTrue();
      assertThat(buffer.getEntry("k-postcommit-a")).isNull();
      assertThat(buffer.getMaxCommittedSequence("k-postcommit-a")).isEqualTo(seqPostCommitA);
      assertThat(buffer.getPinnedEventSequence(idPostCommitA)).isEqualTo(-1L);

      ResultSender<TopEntriesCollector> finalSenderA = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(finalSenderA);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> finalCaptorA =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(finalSenderA).lastResult(finalCaptorA.capture());
      List<EntryScore<Object>> finalHitsA = finalCaptorA.getValue().getEntries().getHits();
      assertThat(finalHitsA).filteredOn(h -> "k-postcommit-a".equals(h.getKey()))
          .singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f)));
    }
  }

  /**
   * Verifies Theorem 2(1) replicate-before-pin crash boundary adoption across primary promotion:
   * when an old primary synchronously replicates BOTH an overwrite ({@code k-ov: v1 -> v2}) and a
   * delete ({@code k-del: v1 -> tombstone}) to the backup bucket and crashes strictly BEFORE
   * pinning either write into Tier-0 (even if the replicated shadow AEQ events were lost),
   * {@code afterPrimary} adopts both replicated states into the promoted primary's Tier-0 buffer
   * at {@code t_adopt} strictly BEFORE opening {@code hydrationLatch}, so a concurrent reader
   * running across promotion blocks until {@code t_adopt} and observes strictly the atomic adopted
   * cut ({@code k-ov=v2}, {@code k-del} absent, {@code k-base=vBase}) with zero stale leakage or
   * tombstone ghosts, and subsequent Path-B drain flushes cleanly to {@code 0}.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void primaryCrashBetweenSyncReplicationAndTier0PinAdoptsOverwriteAndDeleteAcrossPromotion()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.40f, 0.9165151f};
    float[] v2 = new float[] {0.99f, 0.14106736f};
    float[] vBase = new float[] {0.70f, 0.71414284f};
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);

    Object[] payloadOvV1 = new Object[] {v1, "books"};
    Object[] payloadOvV2 = new Object[] {v2, "books"};
    Object[] payloadDelV1 = new Object[] {v1, "books"};
    Object[] payloadBase = new Object[] {vBase, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    // Promoted backup PartitionedRegion & BucketRegion holding synchronously replicated v2 for
    // k-ov, tombstone for k-del, and unchanged vBase for k-base, while Lucene .files still holds
    // pre-crash committed v1 for k-ov and k-del (primary crashed strictly after sync replication
    // and strictly before Tier-0 pin).
    CountDownLatch hydrationEntered = new CountDownLatch(1);
    CountDownLatch allowHydrationFinish = new CountDownLatch(1);

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    EntrySnapshot esOvV2 = mock(EntrySnapshot.class);
    when(esOvV2.getRawValue(true)).thenReturn(payloadOvV2);
    EntrySnapshot esBase = mock(EntrySnapshot.class);
    when(esBase.getRawValue(true)).thenReturn(payloadBase);

    RegionEntry reTombDel = mock(RegionEntry.class);
    when(reTombDel.isTombstone()).thenReturn(true);
    when(reTombDel.getKey()).thenReturn("k-del");
    RegionMap regionMap = mock(RegionMap.class);
    when(regionMap.regionEntries()).thenReturn(Collections.singleton(reTombDel));

    BucketRegion promotedBucket = mock(BucketRegion.class);
    when(promotedBucket.getId()).thenReturn(0);
    when(promotedBucket.isDestroyed()).thenReturn(false);
    when(promotedBucket.isEmpty()).thenReturn(false);
    when(promotedBucket.getBucketAdvisor()).thenReturn(advisor);
    when(promotedBucket.getEntry("k-ov")).thenReturn(esOvV2);
    when(promotedBucket.getEntry("k-base")).thenReturn(esBase);
    when(promotedBucket.getEntry("k-del")).thenReturn(null);
    when(promotedBucket.getRegionMap()).thenReturn(regionMap);
    when(promotedBucket.keySet()).thenAnswer(inv -> {
      hydrationEntered.countDown();
      allowHydrationFinish.await(5, TimeUnit.SECONDS);
      return Set.of("k-ov", "k-base");
    });

    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenReturn(promotedBucket);

    PartitionedRegion promotedPr = mock(PartitionedRegion.class);
    when(promotedPr.getFullPath()).thenReturn(REGION_PATH);
    when(promotedPr.getRegionService()).thenReturn(mockCache);
    when(promotedPr.getDataStore()).thenReturn(dataStore);
    when(promotedPr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(promotedPr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(promotedPr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          promotedBucket, writer, serializer, mockStats, promotedBucket, null, "lock", mockIndex);
      // Pre-crash committed Lucene segment holds stale v1 for k-ov and k-del, plus k-base.
      repo.update("k-ov", payloadOvV1);
      repo.update("k-del", payloadDelV1);
      repo.update("k-base", payloadBase);
      repo.commitAndRefreshBlocking();

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // Trigger primary promotion hydration on promoted backup; pauses mid-adoption while holding
      // hydrationLatch (strictly before t_adopt).
      Future<?> promotionFuture = pool.submit(() -> partitionListener.afterPrimary(0));
      assertThat(hydrationEntered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isTrue();

      // Launch a concurrent hybrid k-NN reader across promotion -> MUST block on hydrationLatch
      // until adoption completes at t_adopt (never exposing stale pre-adoption v1 or k-del ghost!).
      ResultSender<TopEntriesCollector> readerSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(readerSender);
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(hybridCtx);

      Future<?> readerFuture = pool.submit(() -> new DistributedHybridKnnFunction().execute(
          mockContext));
      Thread.sleep(40L);
      assertThat(readerFuture.isDone()).isFalse();

      // Release hydration -> adopts k-ov=v2 and k-del=tombstone into Tier-0 at t_adopt and opens
      // hydrationLatch.
      allowHydrationFinish.countDown();
      promotionFuture.get(5, TimeUnit.SECONDS);
      readerFuture.get(5, TimeUnit.SECONDS);

      assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isFalse();
      assertThat(registry.getHydrationWaitCount()).isGreaterThanOrEqualTo(1L);

      ArgumentCaptor<TopEntriesCollector> readerCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(readerSender).lastResult(readerCaptor.capture());
      List<EntryScore<Object>> adoptedHits = readerCaptor.getValue().getEntries().getHits();
      assertThat(adoptedHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(adoptedHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(adoptedHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // Verify Path B drains the adopted cut cleanly to 0 while preserving k-ov=v2 & k-del absent.
      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);

      Tier0VectorDeltaBuffer<Object> promotedBuf =
          registry.getBuffer(REGION_PATH, INDEX_NAME, 0);
      assertThat(promotedBuf.getTotalSize()).isEqualTo(0);

      ArgumentCaptor<TopEntriesCollector> pathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender).lastResult(pathBCaptor.capture());
      List<EntryScore<Object>> drainedHits = pathBCaptor.getValue().getEntries().getHits();
      assertThat(drainedHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(drainedHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(drainedHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));
    } finally {
      allowHydrationFinish.countDown();
      pool.shutdownNow();
    }
  }

  /**
   * Verifies Theorem 2(1) v21/v22 unified promotion-scan committed-sequence fence: when a slow
   * promotion scan captures a stale pre-promotion value or tombstone BEFORE a new-term write
   * ({@code seq >= LIVE_SEQUENCE_START (1L)}) pins, flushes to Lucene, and evicts from Tier-0
   * (leaving Tier-0 empty for that key), {@code putIfSequenceBefore},
   * {@code deleteIfSequenceBefore} at {@code promotionStartSeq = LIVE_SEQUENCE_START (1L)},
   * {@code putIfAbsent}, and {@code deleteIfAbsent} MUST reject the stale install using
   * {@code committedKeySequences >= 1L} across overwrite, delete, and delete/recreate
   * interleavings.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void promotionScanRejectsStaleCapturedValueAfterNewTermWriteFlushesAndEvicts()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.40f, 0.9165151f};
    float[] v2 = new float[] {0.95f, 0.3122499f};
    float[] v3 = new float[] {0.99f, 0.14106736f};
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    float scoreV3 = VectorSimilarityScorer.score(queryVec, v3, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    Object[] payloadV3 = new Object[] {v3, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    BucketRegion promotedBucket = mock(BucketRegion.class);
    when(promotedBucket.getId()).thenReturn(0);
    when(promotedBucket.isDestroyed()).thenReturn(false);
    when(promotedBucket.isEmpty()).thenReturn(false);
    when(promotedBucket.getBucketAdvisor()).thenReturn(advisor);

    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenReturn(promotedBucket);

    PartitionedRegion promotedPr = mock(PartitionedRegion.class);
    when(promotedPr.getFullPath()).thenReturn(REGION_PATH);
    when(promotedPr.getRegionService()).thenReturn(mockCache);
    when(promotedPr.getDataStore()).thenReturn(dataStore);
    when(promotedPr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(promotedPr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          promotedBucket, writer, serializer, mockStats, promotedBucket, null, "lock", mockIndex);
      repo.update("k-ov", payloadV1);
      repo.update("k-del", payloadV1);
      repo.commitAndRefreshBlocking();

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // Wire slow promotion scan: when afterPrimary reads stale v1 for k-ov/k-del and stale
      // tombstone for k-recreate, simulate new-term writes (v2 overwrite, destroy, v3 recreate)
      // pinning, flushing to Lucene via flushBuffer, and evicting from Tier-0 BEFORE the scan
      // returns its captured stale values to putIfSequenceBefore / deleteIfSequenceBefore!
      EntrySnapshot esStaleOv = mock(EntrySnapshot.class);
      when(esStaleOv.getRawValue(true)).thenAnswer(inv -> {
        Tier0VectorDeltaBuffer<Object> buf =
            registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
        long seqOv = buf.put("k-ov", v2, Map.of("category", "books"), payloadV2);
        assertThat(seqOv).isGreaterThanOrEqualTo(1L);
        registry.flushBuffer(buf, repo, Tier0VectorDeltaBuffer.DeltaEntry::getRegionValue, false);
        assertThat(buf.getEntry("k-ov")).isNull();
        assertThat(buf.getMaxCommittedSequence("k-ov")).isEqualTo(seqOv);
        return payloadV1;
      });
      EntrySnapshot esStaleDel = mock(EntrySnapshot.class);
      when(esStaleDel.getRawValue(true)).thenAnswer(inv -> {
        Tier0VectorDeltaBuffer<Object> buf =
            registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
        long seqDel = buf.destroy("k-del");
        assertThat(seqDel).isGreaterThanOrEqualTo(1L);
        registry.flushBuffer(buf, repo, Tier0VectorDeltaBuffer.DeltaEntry::getRegionValue, false);
        assertThat(buf.getEntry("k-del")).isNull();
        assertThat(buf.getMaxCommittedSequence("k-del")).isEqualTo(seqDel);
        return payloadV1;
      });
      RegionEntry reStaleTomb = mock(RegionEntry.class);
      when(reStaleTomb.isTombstone()).thenReturn(true);
      when(reStaleTomb.getKey()).thenAnswer(inv -> {
        Tier0VectorDeltaBuffer<Object> buf =
            registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
        long seqRecreate = buf.put("k-recreate", v3, Map.of("category", "books"), payloadV3);
        assertThat(seqRecreate).isGreaterThanOrEqualTo(1L);
        registry.flushBuffer(buf, repo, Tier0VectorDeltaBuffer.DeltaEntry::getRegionValue, false);
        assertThat(buf.getEntry("k-recreate")).isNull();
        assertThat(buf.getMaxCommittedSequence("k-recreate")).isEqualTo(seqRecreate);
        return "k-recreate";
      });
      RegionMap regionMap = mock(RegionMap.class);
      when(regionMap.regionEntries()).thenReturn(Collections.singleton(reStaleTomb));

      when(promotedBucket.keySet()).thenReturn(Set.of("k-ov", "k-del"));
      when(promotedBucket.getEntry("k-ov")).thenReturn(esStaleOv);
      when(promotedBucket.getEntry("k-del")).thenReturn(esStaleDel);
      when(promotedBucket.getEntry("k-recreate")).thenReturn(null);
      when(promotedBucket.getRegionMap()).thenReturn(regionMap);

      Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
          INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
      PartitionListener partitionListener = listener.createPartitionListener();
      partitionListener.afterRegionCreate(promotedPr);

      // Run afterPrimary: EVERY stale captured install MUST be rejected even though Tier-0 is
      // empty for all three keys after their new-term flushes evicted!
      partitionListener.afterPrimary(0);

      Tier0VectorDeltaBuffer<Object> buf = registry.getBuffer(REGION_PATH, INDEX_NAME, 0);
      assertThat(buf.getTotalSize()).isEqualTo(0);

      // Also verify direct calls to putIfSequenceBefore / deleteIfSequenceBefore at
      // promotionStartSeq = LIVE_SEQUENCE_START (1L) and putIfAbsent / deleteIfAbsent return -1L
      // on all three already-committed keys.
      final long promoStart = Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START;
      assertThat(
          buf.putIfSequenceBefore("k-ov", v1, Map.of("category", "books"), promoStart, payloadV1))
              .isEqualTo(-1L);
      assertThat(buf.putIfAbsent("k-ov", v1, Map.of("category", "books"), payloadV1))
          .isEqualTo(-1L);
      assertThat(
          buf.putIfSequenceBefore("k-del", v1, Map.of("category", "books"), promoStart, payloadV1))
              .isEqualTo(-1L);
      assertThat(buf.deleteIfSequenceBefore("k-recreate", promoStart)).isEqualTo(-1L);
      assertThat(buf.deleteIfAbsent("k-recreate")).isEqualTo(-1L);
      assertThat(buf.getTotalSize()).isEqualTo(0);

      // Hybrid search observes strictly the new-term committed values: k-recreate=v3, k-ov=v2,
      // and k-del absent (zero stale overwrite, zero resurrection, zero wipeout!).
      ResultSender<TopEntriesCollector> sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(sender);
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 10)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(sender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("k-recreate", "k-ov");
      assertThat(hits.get(0).getScore()).isCloseTo(scoreV3, within(1e-4f));
      assertThat(hits.get(1).getScore()).isCloseTo(scoreV2, within(1e-4f));
    }
  }

  /**
   * Verifies Theorem 2(2) Path-B full drain with {@code > B_max} ({@code 1,200}) pending Tier-0
   * keys after a simulated post-commit/pre-refresh interruption:
   * <ol>
   * <li>First Path-B ({@code FuzzyQuery}) fails strictly after {@code IndexWriter.commit()} and
   * before {@code SearcherManager.maybeRefreshBlocking()}: {@code searcherEpoch} returns to even,
   * {@code flushLock} and {@code pathBBarrierLock} release cleanly, {@code abortFlush} restores
   * all {@code 1,200} pending keys to {@code E_active} with {@code committedKeySequences == 0},
   * and an immediate Path-A hybrid query sees exact top-k matches with zero lost visibility.</li>
   * <li>Second Path-B ({@code FuzzyQuery}) drains BOTH {@code E_flushing} and {@code E_active}
   * completely ({@code buffer.getTotalSize() == 0}, {@code !buffer.isFlushing()},
   * {@code T_mask = empty}) before acquiring the refreshed {@code IndexSearcher}, returning exact
   * top-k matches with zero tombstoned ghosts.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void pathBDrainsAllKeysAboveBMaxAfterPostCommitPreRefreshInterruption() throws Exception {
    final int totalPendingKeys = 1_200; // > B_max (1,024) and > MAX_INLINE_MASK_TERMS (512)
    final int k = 5;
    float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] staleDeletedVec = new float[] {0.9999f, 0.0141f, 0.0f, 0.0f};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);
      // Seed 10 pre-committed high-scoring keys in Lucene that will be tombstoned in the 1,200-key
      // pending delta batch so we verify tombstones also drain cleanly with zero ghosts.
      for (int i = 0; i < 10; i++) {
        repo.update("del-" + i, new Object[] {staleDeletedVec, "books"});
      }
      repo.commitAndRefreshBlocking();
      assertThat(repo.getSearcherEpoch() & 1L).isEqualTo(0L);

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> buffer =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

      // Populate 1,190 live pending puts + 10 pending tombstones = 1,200 total keys (> B_max).
      // Keys top-0 .. top-4 have strictly highest cosine similarity to queryVec.
      List<String> expectedTopKeys = new ArrayList<>(k);
      for (int i = 0; i < totalPendingKeys - 10; i++) {
        String key;
        float x;
        if (i < k) {
          key = "top-" + i;
          x = 0.995f - i * 0.002f;
          expectedTopKeys.add(key);
        } else {
          key = "bulk-" + i;
          x = 0.10f + 0.50f * ((float) (i % 100) / 100.0f);
        }
        float y = (float) Math.sqrt(Math.max(0.0, 1.0 - (double) x * x));
        float[] vec = new float[] {x, y, 0.0f, 0.0f};
        Object[] payload = new Object[] {vec, "books"};
        buffer.put(key, vec, Map.of("category", "books"), payload);
      }
      for (int i = 0; i < 10; i++) {
        buffer.destroy("del-" + i);
      }
      assertThat(buffer.getTotalSize()).isEqualTo(totalPendingKeys);

      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, k)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();

      // Phase 1: Interrupt Path-B flush strictly AFTER IndexWriter.commit() and BEFORE
      // SearcherManager.maybeRefreshBlocking().
      AtomicBoolean failOnce = new AtomicBoolean(true);
      IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(() -> {
        if (failOnce.compareAndSet(true, false)) {
          throw new RuntimeException(
              "simulated post-commit pre-refresh interruption (> B_max Path B)");
        }
      });
      ResultSender<TopEntriesCollector> failSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(failSender);
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      boolean threw = false;
      try {
        new DistributedHybridKnnFunction().execute(mockContext);
      } catch (RuntimeException expected) {
        threw = true;
      } finally {
        IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(null);
      }
      assertThat(threw).isTrue();

      // Post-interruption invariants: even searcherEpoch, locks released, all 1,200 keys restored
      // into E_active via abortFlush, E_flushing empty, committedKeySequences untouched.
      assertThat(repo.getSearcherEpoch() & 1L).isEqualTo(0L);
      assertThat(buffer.isFlushLocked()).isFalse();
      assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();
      assertThat(buffer.isFlushing()).isFalse();
      assertThat(buffer.getActiveSize()).isEqualTo(totalPendingKeys);
      assertThat(buffer.getTotalSize()).isEqualTo(totalPendingKeys);
      assertThat(buffer.getMaxCommittedSequence("top-0")).isEqualTo(0L);
      assertThat(buffer.getMaxCommittedSequence("del-0")).isEqualTo(0L);

      // Immediate supported-filter hybrid read (oversample fallback since 1,200 > 512) MUST still
      // observe exact top-5 with zero lost visibility and zero deleted ghosts.
      ResultSender<TopEntriesCollector> midSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(midSender);
      HybridKnnQueryContext supportedCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, k)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(supportedCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> midCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(midSender).lastResult(midCaptor.capture());
      List<EntryScore<Object>> midHits = midCaptor.getValue().getEntries().getHits();
      assertThat(midHits).extracting(EntryScore::getKey)
          .containsExactlyElementsOf(expectedTopKeys);

      // Phase 2: Retry Path-B FuzzyQuery -> drains ALL 1,200 pending keys (both E_active and
      // E_flushing completely empty, T_mask = empty) and returns exact top-5 from Lucene.
      ResultSender<TopEntriesCollector> retrySender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(retrySender);
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);

      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getActiveSize()).isEqualTo(0);
      assertThat(buffer.getFlushingSize()).isEqualTo(0);
      assertThat(buffer.isFlushing()).isFalse();
      assertThat(buffer.snapshot().getMaskedKeys()).isEmpty();
      assertThat(buffer.getMaxCommittedSequence("top-0")).isGreaterThanOrEqualTo(1L);
      assertThat(buffer.getMaxCommittedSequence("del-0")).isGreaterThanOrEqualTo(1L);

      ArgumentCaptor<TopEntriesCollector> retryCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(retrySender).lastResult(retryCaptor.capture());
      List<EntryScore<Object>> retryHits = retryCaptor.getValue().getEntries().getHits();
      assertThat(retryHits).extracting(EntryScore::getKey)
          .containsExactlyElementsOf(expectedTopKeys);
    }
  }

  /**
   * Verifies Theorem 2(1) / Algorithm 1 R2 M1: when all 16 optimistic attempts capture a stale
   * Tier-0 snapshot ({@code x=v1}) and suffer searcher-epoch mismatches, and on the 16th mismatch
   * a concurrent flush commits {@code (x=v2, y)} into Lucene and completely empties the Tier-0
   * buffer, the write-barrier fallback path MUST unconditionally reset {@code tier0Snapshot} and
   * {@code maskedKeys} before acquiring the refreshed {@code IndexSearcher} — returning strictly
   * {@code (x=v2, y)} from Lucene with zero stale {@code x=v1} leakage or masking of {@code x=v2}.
   * Also verifies the direct unsupported-filter Path B with an already-empty buffer.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void pathBAlreadyEmptyFallbackAfterOptimisticEpochMismatchResetsMaskAndReturnsFreshSearcherOnly()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] v0 = new float[] {0.20f, (float) Math.sqrt(1.0 - 0.04), 0.0f, 0.0f};
    float[] v1 = new float[] {0.75f, (float) Math.sqrt(1.0 - 0.75 * 0.75), 0.0f, 0.0f};
    float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99), 0.0f, 0.0f};
    float[] vY = new float[] {0.90f, (float) Math.sqrt(1.0 - 0.81), 0.0f, 0.0f};
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    float scoreY = VectorSimilarityScorer.score(queryVec, vY, VectorSimilarityFunction.COSINE);

    Object[] payloadV0 = new Object[] {v0, "books"};
    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    Object[] payloadY = new Object[] {vY, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl delegate = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);
      delegate.update("x", payloadV0);
      delegate.commitAndRefreshBlocking();

      Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> buffer =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      buffer.put("x", v1, Map.of("category", "books"), payloadV1);

      java.util.concurrent.atomic.AtomicInteger queryAttempts =
          new java.util.concurrent.atomic.AtomicInteger(0);
      AtomicBoolean fallbackBarrierHeld = new AtomicBoolean(false);
      AtomicBoolean fallbackBufferWasEmpty = new AtomicBoolean(false);

      IndexRepository contendedRepo = new IndexRepository() {
        @Override
        public void create(Object key, Object value) throws IOException {
          delegate.create(key, value);
        }

        @Override
        public void update(Object key, Object value) throws IOException {
          delegate.update(key, value);
        }

        @Override
        public void delete(Object key) throws IOException {
          delegate.delete(key);
        }

        @Override
        public void query(Query query, int limit, IndexResultCollector collector)
            throws IOException {
          delegate.query(query, limit, collector);
        }

        @Override
        public void query(Query query, int limit, IndexResultCollector collector,
            Runnable onSearcherAcquired) throws IOException {
          delegate.query(query, limit, collector, onSearcherAcquired);
        }

        @Override
        public long getSearcherEpoch() {
          return delegate.getSearcherEpoch();
        }

        @Override
        public boolean tryQueryAtEpoch(long expectedEpoch, Query query, int limit,
            IndexResultCollector collector, Runnable onSearcherAcquired) throws IOException {
          int call = queryAttempts.incrementAndGet();
          if (call < DistributedHybridKnnFunction.MAX_OPTIMISTIC_SEARCHER_EPOCH_RETRIES) {
            // Advance epoch without emptying Tier-0 so attempts 1..15 keep seeing stale x=v1.
            delegate.commitAndRefreshBlocking();
            return false;
          }
          if (call == DistributedHybridKnnFunction.MAX_OPTIMISTIC_SEARCHER_EPOCH_RETRIES) {
            // On the final optimistic attempt (after it snapshotted stale x=v1!), commit x=v2
            // and y into Lucene and completely empty Tier-0 so Path-B fallback sees an empty
            // buffer!
            long seqX = buffer.put("x", v2, Map.of("category", "books"), payloadV2);
            long seqY = buffer.put("y", vY, Map.of("category", "books"), payloadY);
            delegate.update("x", payloadV2);
            delegate.update("y", payloadY);
            delegate.commitAndRefreshBlocking();
            buffer.evictCommitted(Map.of("x", seqX, "y", seqY));
            assertThat(buffer.getTotalSize()).isEqualTo(0);
            return false;
          }
          // Fallback write-barrier attempt (#17): buffer is ALREADY empty!
          fallbackBarrierHeld.set(buffer.isPathBWriteHeldByCurrentThread());
          fallbackBufferWasEmpty.set(buffer.getTotalSize() == 0);
          return delegate.tryQueryAtEpoch(
              expectedEpoch, query, limit, collector, onSearcherAcquired);
        }

        @Override
        public void commit() throws IOException {
          delegate.commit();
        }

        @Override
        public void commitAndRefreshBlocking() throws IOException {
          delegate.commitAndRefreshBlocking();
        }

        @Override
        public Region<?, ?> getRegion() {
          return delegate.getRegion();
        }

        @Override
        public boolean isClosed() {
          return delegate.isClosed();
        }

        @Override
        public IndexWriter getWriter() {
          return delegate.getWriter();
        }

        @Override
        public void cleanup() {
          delegate.cleanup();
        }
      };

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, contendedRepo));
      ResultSender<TopEntriesCollector> fallbackSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(fallbackSender);

      HybridKnnQueryContext supportedCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(supportedCtx);

      new DistributedHybridKnnFunction().execute(mockContext);

      assertThat(queryAttempts.get())
          .isEqualTo(DistributedHybridKnnFunction.MAX_OPTIMISTIC_SEARCHER_EPOCH_RETRIES + 1);
      assertThat(fallbackBarrierHeld.get()).isTrue();
      assertThat(fallbackBufferWasEmpty.get()).isTrue();
      assertThat(buffer.isPathBWriteHeldByCurrentThread()).isFalse();

      ArgumentCaptor<TopEntriesCollector> fallbackCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(fallbackSender).lastResult(fallbackCaptor.capture());
      List<EntryScore<Object>> fallbackHits = fallbackCaptor.getValue().getEntries().getHits();
      // Strictly (x=v2, y) from fresh Lucene searcher — NEVER stale x=v1 or masked x=v2!
      assertThat(fallbackHits).extracting(EntryScore::getKey).containsExactly("x", "y");
      assertThat(fallbackHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(fallbackHits.get(1).getScore()).isCloseTo(scoreY, within(1e-4f));

      // Also exercise direct unsupported-filter Path B (FuzzyQuery) when buffer starts already
      // empty: T_mask MUST be empty and fresh searcher returns strictly (x=v2, y).
      ResultSender<TopEntriesCollector> directEmptyPathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(directEmptyPathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> directCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(directEmptyPathBSender).lastResult(directCaptor.capture());
      List<EntryScore<Object>> directHits = directCaptor.getValue().getEntries().getHits();
      assertThat(directHits).extracting(EntryScore::getKey).containsExactly("x", "y");
      assertThat(directHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(directHits.get(1).getScore()).isCloseTo(scoreY, within(1e-4f));
    }
  }

  /**
   * Verifies Theorem 2(1) R1 M1 cross-epoch seal-to-commit hydration fence: when a promotion scan
   * reads stale pre-promotion state ({@code w1} / stale tombstone) and pauses while new-term
   * mutations ({@code w2} overwrite, {@code destroy}, recreate) install into {@code E_active} and
   * are sealed into {@code E_flushing} via {@code beginFlush()} (so {@code E_active} is EMPTY and
   * {@code committedKeySequences} is STILL {@code 0L}), resuming the scan in that seal-to-commit
   * window MUST deterministically reject every stale install ({@code -1L}) via atomic
   * {@code evictionLock} cross-epoch checking, so zero stale entries enter {@code E_active} or
   * survive {@code completeFlush}.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void promotionScanPausedAfterReadingW1RejectsStaleInstallInSealToCommitWindow()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] w1 = new float[] {0.35f, (float) Math.sqrt(1.0 - 0.35 * 0.35)};
    float[] w2 = new float[] {0.98f, (float) Math.sqrt(1.0 - 0.98 * 0.98)};
    float[] w3 = new float[] {0.95f, (float) Math.sqrt(1.0 - 0.95 * 0.95)};
    float scoreW2 = VectorSimilarityScorer.score(queryVec, w2, VectorSimilarityFunction.COSINE);
    float scoreW3 = VectorSimilarityScorer.score(queryVec, w3, VectorSimilarityFunction.COSINE);

    Object[] payloadW1 = new Object[] {w1, "books"};
    Object[] payloadW2 = new Object[] {w2, "books"};
    Object[] payloadW3 = new Object[] {w3, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    BucketRegion promotedBucket = mock(BucketRegion.class);
    when(promotedBucket.getId()).thenReturn(0);
    when(promotedBucket.isDestroyed()).thenReturn(false);
    when(promotedBucket.isEmpty()).thenReturn(false);
    when(promotedBucket.getBucketAdvisor()).thenReturn(advisor);

    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenReturn(promotedBucket);

    PartitionedRegion promotedPr = mock(PartitionedRegion.class);
    when(promotedPr.getFullPath()).thenReturn(REGION_PATH);
    when(promotedPr.getRegionService()).thenReturn(mockCache);
    when(promotedPr.getDataStore()).thenReturn(dataStore);
    when(promotedPr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(promotedPr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          promotedBucket, writer, serializer, mockStats, promotedBucket, null, "lock", mockIndex);
      repo.update("k-live", payloadW1);
      repo.update("k-del", payloadW1);
      repo.commitAndRefreshBlocking();

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // Pause the promotion scan right after reading stale w1 for k-live: install all 3 new-term
      // mutations (k-live=w2, k-del=destroy, k-tomb-race=w3) and seal them into E_flushing via
      // beginFlush() WITHOUT advancing committedKeySequences (exact seal-to-commit window!).
      final Tier0VectorDeltaBuffer.FlushBatch<Object>[] sealedBatch =
          new Tier0VectorDeltaBuffer.FlushBatch[1];
      final AtomicBoolean sealedOnce = new AtomicBoolean(false);
      Runnable sealNewTermWritesIntoFlushing = () -> {
        if (sealedOnce.compareAndSet(false, true)) {
          Tier0VectorDeltaBuffer<Object> buf =
              registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
          long s1 = buf.put("k-live", w2, Map.of("category", "books"), payloadW2);
          long s2 = buf.destroy("k-del");
          long s3 = buf.put("k-tomb-race", w3, Map.of("category", "books"), payloadW3);
          assertThat(s1).isGreaterThanOrEqualTo(Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START);
          assertThat(s2).isGreaterThanOrEqualTo(Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START);
          assertThat(s3).isGreaterThanOrEqualTo(Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START);
          sealedBatch[0] = buf.beginFlush();
          assertThat(sealedBatch[0]).isNotNull();
          // Confirm exact seal-to-commit window: E_active is EMPTY, E_flushing holds all 3 keys,
          // and committedKeySequences is STILL 0L for all 3 keys!
          assertThat(buf.getActiveSize()).isEqualTo(0);
          assertThat(buf.getFlushingSize()).isEqualTo(3);
          assertThat(buf.getMaxCommittedSequence("k-live")).isEqualTo(0L);
          assertThat(buf.getMaxCommittedSequence("k-del")).isEqualTo(0L);
          assertThat(buf.getMaxCommittedSequence("k-tomb-race")).isEqualTo(0L);
        }
      };

      EntrySnapshot esStaleLive = mock(EntrySnapshot.class);
      when(esStaleLive.getRawValue(true)).thenAnswer(inv -> {
        sealNewTermWritesIntoFlushing.run();
        return payloadW1;
      });
      EntrySnapshot esStaleDel = mock(EntrySnapshot.class);
      when(esStaleDel.getRawValue(true)).thenAnswer(inv -> {
        sealNewTermWritesIntoFlushing.run();
        return payloadW1;
      });
      RegionEntry reStaleTomb = mock(RegionEntry.class);
      when(reStaleTomb.isTombstone()).thenReturn(true);
      when(reStaleTomb.getKey()).thenReturn("k-tomb-race");
      RegionMap regionMap = mock(RegionMap.class);
      when(regionMap.regionEntries()).thenReturn(Collections.singleton(reStaleTomb));

      when(promotedBucket.keySet()).thenReturn(Set.of("k-live", "k-del"));
      when(promotedBucket.getEntry("k-live")).thenReturn(esStaleLive);
      when(promotedBucket.getEntry("k-del")).thenReturn(esStaleDel);
      when(promotedBucket.getEntry("k-tomb-race")).thenReturn(null);
      when(promotedBucket.getRegionMap()).thenReturn(regionMap);

      Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
          INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
      PartitionListener partitionListener = listener.createPartitionListener();
      partitionListener.afterRegionCreate(promotedPr);

      // Run afterPrimary while all 3 new-term entries sit sealed in E_flushing (committed == 0L).
      partitionListener.afterPrimary(0);

      Tier0VectorDeltaBuffer<Object> buf = registry.getBuffer(REGION_PATH, INDEX_NAME, 0);
      assertThat(sealedBatch[0]).isNotNull();
      // ZERO stale entries may have entered E_active during the seal-to-commit window!
      assertThat(buf.getActiveSize()).isEqualTo(0);
      assertThat(buf.getFlushingSize()).isEqualTo(3);

      // Direct calls in the seal-to-commit window also deterministically return -1L.
      long promoStart = Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START;
      assertThat(buf.putIfSequenceBefore("k-live", w1, Map.of("category", "books"), promoStart,
          payloadW1)).isEqualTo(-1L);
      assertThat(buf.putIfSequenceBefore("k-del", w1, Map.of("category", "books"), promoStart,
          payloadW1)).isEqualTo(-1L);
      assertThat(buf.deleteIfSequenceBefore("k-tomb-race", promoStart)).isEqualTo(-1L);
      assertThat(buf.getActiveSize()).isEqualTo(0);

      // Complete the sealed flush -> buffer drains completely to 0 with ZERO surviving stale w1!
      for (Tier0VectorDeltaBuffer.DeltaEntry<Object> entry : sealedBatch[0].getEntries().values()) {
        if (entry.isTombstone()) {
          repo.delete(entry.getKey());
        } else {
          repo.update(entry.getKey(), entry.getRegionValue());
        }
      }
      repo.commitAndRefreshBlocking();
      buf.completeFlush(sealedBatch[0].getEpoch());

      assertThat(buf.getTotalSize()).isEqualTo(0);
      assertThat(buf.getMaxCommittedSequence("k-live")).isGreaterThanOrEqualTo(promoStart);
      assertThat(buf.getMaxCommittedSequence("k-del")).isGreaterThanOrEqualTo(promoStart);
      assertThat(buf.getMaxCommittedSequence("k-tomb-race")).isGreaterThanOrEqualTo(promoStart);

      ResultSender<TopEntriesCollector> sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(sender);
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 10)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(sender).lastResult(captor.capture());
      List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
      assertThat(hits).extracting(EntryScore::getKey).containsExactly("k-live", "k-tomb-race");
      assertThat(hits.get(0).getScore()).isCloseTo(scoreW2, within(1e-4f));
      assertThat(hits.get(1).getScore()).isCloseTo(scoreW3, within(1e-4f));
    }
  }

  /**
   * Verifies Theorem 2(1) R2 M2: when a new-term writer {@code w2} updates {@code BucketRegion}
   * and pauses strictly BEFORE pinning Tier-0 ({@code recordPut}) while {@code afterPrimary} runs,
   * the authoritative promotion scan adopts {@code w2} at {@code t_adopt}
   * ({@code inv(w2) < t_adopt < resp(w2)}) before releasing {@code hydrationLatch}. An immediate
   * hybrid k-NN read right after {@code hydrationLatch} opens (while {@code w2} is still paused
   * before {@code recordPut}) observes strictly the consistent adopted state {@code w2}, and
   * resuming {@code w2}'s delayed {@code recordPut} is an idempotent {@code seq >= 1} pin that
   * drains cleanly to {@code 0} across Path A and Path B with zero duplicates or stale leakage.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void promotionScanAdoptsNewTermWritePausedBeforePinAtHydrationLatchAndPinIsIdempotent()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.40f, (float) Math.sqrt(1.0 - 0.16)};
    float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99)};
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    EntrySnapshot esV2 = mock(EntrySnapshot.class);
    when(esV2.getRawValue(true)).thenReturn(payloadV2);

    BucketRegion promotedBucket = mock(BucketRegion.class);
    when(promotedBucket.getId()).thenReturn(0);
    when(promotedBucket.isDestroyed()).thenReturn(false);
    when(promotedBucket.isEmpty()).thenReturn(false);
    when(promotedBucket.getBucketAdvisor()).thenReturn(advisor);
    when(promotedBucket.keySet()).thenReturn(Set.of("k-paused-pin"));
    when(promotedBucket.getEntry("k-paused-pin")).thenReturn(esV2);

    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenReturn(promotedBucket);

    PartitionedRegion promotedPr = mock(PartitionedRegion.class);
    when(promotedPr.getFullPath()).thenReturn(REGION_PATH);
    when(promotedPr.getRegionService()).thenReturn(mockCache);
    when(promotedPr.getDataStore()).thenReturn(dataStore);
    when(promotedPr.isDestroyed()).thenReturn(false);
    KeyInfo keyInfo0 = mock(KeyInfo.class);
    when(keyInfo0.getBucketId()).thenReturn(0);
    when(promotedPr.getKeyInfo(eq("k-paused-pin"), any())).thenReturn(keyInfo0);

    when(mockContext.getDataSet()).thenReturn(promotedPr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(promotedPr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    CountDownLatch writerPausedBeforePin = new CountDownLatch(1);
    CountDownLatch allowWriterPin = new CountDownLatch(1);

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          promotedBucket, writer, serializer, mockStats, promotedBucket, null, "lock", mockIndex);
      repo.update("k-paused-pin", payloadV1);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));
      when(mockRepoManager.getRepository(any(), any(), any())).thenReturn(repo);

      // New-term writer w2 updates BucketRegion (reflected by esV2 above) and pauses strictly
      // BEFORE recordPut inside Tier0VectorBucketListener.afterUpdate.
      EventID idW2 = new EventID(new byte[] {1, 2}, 7L, 101L);
      EntryEventImpl entryEventW2 = mock(EntryEventImpl.class);
      doReturn(promotedPr).when(entryEventW2).getRegion();
      when(entryEventW2.getKey()).thenReturn("k-paused-pin");
      when(entryEventW2.getNewValue()).thenReturn(payloadV2);
      when(entryEventW2.getEventId()).thenReturn(idW2);

      Tier0VectorBucketListener.setBeforeRecordPutHookForTest((bId, k) -> {
        if (bId == 0 && "k-paused-pin".equals(k)) {
          writerPausedBeforePin.countDown();
          try {
            allowWriterPin.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
          }
        }
      });

      Future<?> writerFuture =
          pool.submit(() -> listener.afterUpdate((EntryEventImpl) entryEventW2));
      assertThat(writerPausedBeforePin.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(writerFuture.isDone()).isFalse();

      // While w2 is paused before recordPut, afterPrimary runs, adopts v2 at t_adopt, and opens
      // hydrationLatch.
      partitionListener.afterPrimary(0);
      assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isFalse();

      Tier0VectorDeltaBuffer<Object> buf = registry.getBuffer(REGION_PATH, INDEX_NAME, 0);
      assertThat(buf).isNotNull();
      long adoptedSeq = buf.getKeySequence("k-paused-pin");
      assertThat(adoptedSeq).isGreaterThanOrEqualTo(Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START);
      assertThat(buf.getPinnedEventSequence(idW2)).isEqualTo(-1L);

      // Immediate read right after hydrationLatch opens (w2 STILL paused before recordPut!):
      // MUST observe strictly adopted v2 (linearized at t_adopt, zero stale v1!).
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      ResultSender<TopEntriesCollector> immediateSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(immediateSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> immediateCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(immediateSender).lastResult(immediateCaptor.capture());
      List<EntryScore<Object>> immediateHits = immediateCaptor.getValue().getEntries().getHits();
      assertThat(immediateHits).extracting(EntryScore::getKey).containsExactly("k-paused-pin");
      assertThat(immediateHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));

      // Resume w2's delayed recordPut -> idempotent seq >= 1 pin preserving v2 and pinning idW2.
      allowWriterPin.countDown();
      writerFuture.get(5, TimeUnit.SECONDS);

      long pinnedSeq = buf.getKeySequence("k-paused-pin");
      assertThat(pinnedSeq).isGreaterThan(adoptedSeq);
      assertThat(buf.getPinnedEventSequence(idW2)).isEqualTo(pinnedSeq);
      assertThat(buf.getTotalSize()).isEqualTo(1);

      // Path-A AEQ drain commits v2 cleanly and evicts Tier-0 to 0.
      GatewaySenderEventImpl aeqEventW2 = mock(GatewaySenderEventImpl.class);
      doReturn(promotedPr).when(aeqEventW2).getRegion();
      when(aeqEventW2.getKey()).thenReturn("k-paused-pin");
      when(aeqEventW2.getOperation()).thenReturn(Operation.UPDATE);
      when(aeqEventW2.getDeserializedValue()).thenReturn(payloadV2);
      when(aeqEventW2.getEventId()).thenReturn(idW2);
      LuceneEventListener aeqListener = new LuceneEventListener(mockCache, mockRepoManager);
      assertThat(aeqListener.processEvents(List.of(aeqEventW2))).isTrue();
      assertThat(buf.getTotalSize()).isEqualTo(0);
      assertThat(buf.getMaxCommittedSequence("k-paused-pin")).isEqualTo(pinnedSeq);

      // Post-drain Path-A and Path-B queries both return strictly k-paused-pin = v2.
      ResultSender<TopEntriesCollector> postPinSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(postPinSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> postPinCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(postPinSender).lastResult(postPinCaptor.capture());
      List<EntryScore<Object>> postPinHits = postPinCaptor.getValue().getEntries().getHits();
      assertThat(postPinHits).extracting(EntryScore::getKey).containsExactly("k-paused-pin");
      assertThat(postPinHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));

      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> pathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender).lastResult(pathBCaptor.capture());
      List<EntryScore<Object>> pathBHits = pathBCaptor.getValue().getEntries().getHits();
      assertThat(pathBHits).extracting(EntryScore::getKey).containsExactly("k-paused-pin");
      assertThat(pathBHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
    } finally {
      allowWriterPin.countDown();
      Tier0VectorBucketListener.setBeforeRecordPutHookForTest(null);
      pool.shutdownNow();
    }
  }

  /**
   * Verifies Theorem 2(1) v24 (R1 M1 + R2 M1) promotion cut linearization at {@code t_hyd}
   * (immediately before {@code hydrationLatch.countDown()}) and chained second-promotion
   * persistence:
   * <ol>
   * <li>Promotion begins and advances {@code ownershipGeneration} at {@code t_gen_change} while
   * holding {@code hydrationLatch}.</li>
   * <li>Strictly AFTER {@code t_gen_change} ({@code inv(w2) > t_gen_change}), writer {@code w2}
   * updates {@code BucketRegion} for {@code k2} ({@code v1 -> v2}) and pauses strictly BEFORE
   * {@code recordPut}.</li>
   * <li>The authoritative scan observes {@code (k1=vBase, k2=v2)} at {@code t_scan < t_hyd},
   * installs both into Tier-0, and releases {@code hydrationLatch} at {@code t_hyd} while
   * {@code w2} is still paused before {@code recordPut}
   * ({@code t_gen_change < inv(w2) < t_scan < t_hyd < resp(w2)}).</li>
   * <li>A concurrent reader blocked on {@code hydrationLatch} wakes strictly after {@code t_hyd}
   * and observes the atomic multi-key cut {@code (k2=v2, k1=vBase)} with zero stale
   * {@code v1}.</li>
   * <li>Resuming {@code w2}'s delayed {@code recordPut} is an idempotent {@code seq >= 1} pin, and
   * a later overwrite {@code w2'} ({@code k2 -> v3}) monotonically supersedes {@code v2}.</li>
   * <li>{@code readEntryValueWithoutDeserializingPdx} synchronizes on the per-key
   * {@code RegionEntry} monitor (blocking while a writer holds {@code synchronized(re)} across
   * local mutation -> sync backup replication -> {@code recordPut}).</li>
   * <li>A subsequent second promotion ({@code afterSecondary -> afterPrimary} on a second backup
   * holding replicated {@code (k1=vBase, k2=v3)} while Lucene still has stale {@code v1})
   * preserves {@code (k2=v3, k1=vBase)} and drains cleanly to {@code 0}.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void postGenerationChangePrePinWriterLinearizesAtHydrationLatchPreservesMultiKeyCutAndSurvivesSecondPromotion()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1Old = new float[] {0.35f, (float) Math.sqrt(1.0 - 0.35 * 0.35)};
    float[] vBase = new float[] {0.70f, (float) Math.sqrt(1.0 - 0.70 * 0.70)};
    float[] v2 = new float[] {0.95f, (float) Math.sqrt(1.0 - 0.95 * 0.95)};
    float[] v3 = new float[] {0.995f, (float) Math.sqrt(1.0 - 0.995 * 0.995)};
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    float scoreV3 = VectorSimilarityScorer.score(queryVec, v3, VectorSimilarityFunction.COSINE);

    Object[] payloadV1Old = new Object[] {v1Old, "books"};
    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    Object[] payloadV3 = new Object[] {v3, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    java.util.concurrent.atomic.AtomicReference<Object[]> k2BucketValue =
        new java.util.concurrent.atomic.AtomicReference<>(payloadV1Old);
    EntrySnapshot esK1 = mock(EntrySnapshot.class);
    when(esK1.getRawValue(true)).thenReturn(payloadBase);
    EntrySnapshot esK2 = mock(EntrySnapshot.class);
    when(esK2.getRawValue(true)).thenAnswer(inv -> k2BucketValue.get());

    BucketRegion promotedBucket = mock(BucketRegion.class);
    when(promotedBucket.getId()).thenReturn(0);
    when(promotedBucket.isDestroyed()).thenReturn(false);
    when(promotedBucket.isEmpty()).thenReturn(false);
    when(promotedBucket.getBucketAdvisor()).thenReturn(advisor);
    when(promotedBucket.keySet()).thenReturn(Set.of("k1", "k2"));
    when(promotedBucket.getEntry("k1")).thenReturn(esK1);
    when(promotedBucket.getEntry("k2")).thenReturn(esK2);

    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenReturn(promotedBucket);

    PartitionedRegion promotedPr = mock(PartitionedRegion.class);
    when(promotedPr.getFullPath()).thenReturn(REGION_PATH);
    when(promotedPr.getRegionService()).thenReturn(mockCache);
    when(promotedPr.getDataStore()).thenReturn(dataStore);
    when(promotedPr.isDestroyed()).thenReturn(false);
    KeyInfo keyInfo0 = mock(KeyInfo.class);
    when(keyInfo0.getBucketId()).thenReturn(0);
    when(promotedPr.getKeyInfo(eq("k2"), any())).thenReturn(keyInfo0);

    when(mockContext.getDataSet()).thenReturn(promotedPr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(promotedPr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    long genBeforePromotion = registry.getOwnershipGeneration(REGION_PATH, INDEX_NAME, 0);

    java.util.concurrent.atomic.AtomicLong tGenChange =
        new java.util.concurrent.atomic.AtomicLong();
    java.util.concurrent.atomic.AtomicLong tInvW2 = new java.util.concurrent.atomic.AtomicLong();
    java.util.concurrent.atomic.AtomicLong tHyd = new java.util.concurrent.atomic.AtomicLong();
    java.util.concurrent.atomic.AtomicLong tRespW2 = new java.util.concurrent.atomic.AtomicLong();
    CountDownLatch genChangedLatch = new CountDownLatch(1);
    CountDownLatch allowScanProceed = new CountDownLatch(1);
    CountDownLatch writerPausedBeforePin = new CountDownLatch(1);
    CountDownLatch allowWriterPin = new CountDownLatch(1);

    ExecutorService pool = Executors.newFixedThreadPool(3);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          promotedBucket, writer, serializer, mockStats, promotedBucket, null, "lock", mockIndex);
      repo.update("k1", payloadBase);
      repo.update("k2", payloadV1Old);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      Tier0VectorBucketListener.setAfterBeginHydrationHookForTest(bId -> {
        if (bId == 0) {
          assertThat(registry.getOwnershipGeneration(REGION_PATH, INDEX_NAME, 0))
              .isGreaterThan(genBeforePromotion);
          assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isTrue();
          tGenChange.set(System.nanoTime());
          genChangedLatch.countDown();
          try {
            allowScanProceed.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
          }
        }
      });

      Tier0VectorBucketListener.setBeforeRecordPutHookForTest((bId, k) -> {
        if (bId == 0 && "k2".equals(k)) {
          writerPausedBeforePin.countDown();
          try {
            allowWriterPin.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
          }
        }
      });

      // 1. Start afterPrimary -> advances ownershipGeneration (t_gen_change), holds hydrationLatch
      Future<?> promoFuture = pool.submit(() -> {
        partitionListener.afterPrimary(0);
        tHyd.set(System.nanoTime());
      });
      assertThat(genChangedLatch.await(5, TimeUnit.SECONDS)).isTrue();

      // 2. Launch a concurrent reader while hydrationLatch is held -> MUST block until t_hyd!
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      ResultSender<TopEntriesCollector> concurrentReaderSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(concurrentReaderSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      Future<?> readerFuture =
          pool.submit(() -> new DistributedHybridKnnFunction().execute(mockContext));
      Thread.sleep(30L);
      assertThat(readerFuture.isDone()).isFalse();

      // 3. Strictly AFTER t_gen_change, invoke writer w2 -> updates BucketRegion to v2 and pauses
      // strictly BEFORE recordPut!
      EventID idW2 = new EventID(new byte[] {3, 4}, 9L, 201L);
      EntryEventImpl evW2 = mock(EntryEventImpl.class);
      doReturn(promotedPr).when(evW2).getRegion();
      when(evW2.getKey()).thenReturn("k2");
      when(evW2.getNewValue()).thenReturn(payloadV2);
      when(evW2.getEventId()).thenReturn(idW2);
      Future<?> writerW2Future = pool.submit(() -> {
        tInvW2.set(System.nanoTime());
        k2BucketValue.set(payloadV2);
        listener.afterUpdate((EntryEventImpl) evW2);
        tRespW2.set(System.nanoTime());
      });
      assertThat(writerPausedBeforePin.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(tInvW2.get()).isGreaterThanOrEqualTo(tGenChange.get());
      assertThat(writerW2Future.isDone()).isFalse();

      // 4. Release hydration scan -> scans (k1=vBase, k2=v2) and releases hydrationLatch at t_hyd
      // strictly WHILE w2 is still paused before recordPut!
      allowScanProceed.countDown();
      promoFuture.get(5, TimeUnit.SECONDS);
      readerFuture.get(5, TimeUnit.SECONDS);
      assertThat(writerW2Future.isDone()).isFalse();
      assertThat(tHyd.get()).isGreaterThanOrEqualTo(tInvW2.get());

      // Concurrent reader blocked on hydrationLatch MUST observe the atomic multi-key cut
      // (k2=v2, k1=vBase) right after t_hyd with zero stale v1Old!
      ArgumentCaptor<TopEntriesCollector> readerCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(concurrentReaderSender).lastResult(readerCaptor.capture());
      List<EntryScore<Object>> cutHits = readerCaptor.getValue().getEntries().getHits();
      assertThat(cutHits).extracting(EntryScore::getKey).containsExactly("k2", "k1");
      assertThat(cutHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(cutHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      Tier0VectorDeltaBuffer<Object> buf1 = registry.getBuffer(REGION_PATH, INDEX_NAME, 0);
      long seqAdoptedK2 = buf1.getKeySequence("k2");
      assertThat(seqAdoptedK2).isGreaterThanOrEqualTo(Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START);

      // 5. Release delayed recordPut of w2 -> completes strictly AFTER t_hyd (inv < t_hyd < resp)
      // as an idempotent seq >= 1 pin, then execute subsequent overwrite w2' (k2 -> v3).
      allowWriterPin.countDown();
      writerW2Future.get(5, TimeUnit.SECONDS);
      assertThat(tRespW2.get()).isGreaterThanOrEqualTo(tHyd.get());
      long seqPinnedW2 = buf1.getKeySequence("k2");
      assertThat(seqPinnedW2).isGreaterThan(seqAdoptedK2);

      Tier0VectorBucketListener.setBeforeRecordPutHookForTest(null);
      Tier0VectorBucketListener.setAfterBeginHydrationHookForTest(null);

      EventID idW2Prime = new EventID(new byte[] {3, 4}, 9L, 202L);
      EntryEventImpl evW2Prime = mock(EntryEventImpl.class);
      doReturn(promotedPr).when(evW2Prime).getRegion();
      when(evW2Prime.getKey()).thenReturn("k2");
      when(evW2Prime.getNewValue()).thenReturn(payloadV3);
      when(evW2Prime.getEventId()).thenReturn(idW2Prime);
      k2BucketValue.set(payloadV3);
      listener.afterUpdate((EntryEventImpl) evW2Prime);
      long seqPinnedW2Prime = buf1.getKeySequence("k2");
      assertThat(seqPinnedW2Prime).isGreaterThan(seqPinnedW2);

      // 6. Verify RegionEntry monitor synchronization in readEntryValueWithoutDeserializingPdx:
      // holding synchronized(re) on k2 blocks second promotion's bucket scan until released!
      RegionEntry lockedRe = mock(RegionEntry.class);
      when(promotedBucket.getRegionEntry("k2")).thenReturn(lockedRe);
      CountDownLatch reLockAcquired = new CountDownLatch(1);
      CountDownLatch allowReLockRelease = new CountDownLatch(1);
      AtomicBoolean scanCompletedWhileReLocked = new AtomicBoolean(false);

      // 7. Chained SECOND promotion: demote primary 1 (afterSecondary), hold synchronized(re)
      // briefly on second backup, then release and promote second backup while Lucene still has
      // stale v1Old!
      partitionListener.afterSecondary(0);
      Future<?> reHolder = pool.submit(() -> {
        synchronized (lockedRe) {
          reLockAcquired.countDown();
          try {
            allowReLockRelease.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
          }
        }
      });
      assertThat(reLockAcquired.await(5, TimeUnit.SECONDS)).isTrue();
      Future<?> secondPromoFuture = pool.submit(() -> {
        partitionListener.afterPrimary(0);
        scanCompletedWhileReLocked.set(allowReLockRelease.getCount() > 0L);
      });
      Thread.sleep(30L);
      assertThat(secondPromoFuture.isDone()).isFalse();
      allowReLockRelease.countDown();
      reHolder.get(5, TimeUnit.SECONDS);
      secondPromoFuture.get(5, TimeUnit.SECONDS);
      assertThat(scanCompletedWhileReLocked.get()).isFalse();

      // Second promoted primary MUST observe strictly (k2=v3, k1=vBase) and drain cleanly via
      // Path B!
      ResultSender<TopEntriesCollector> secondPromoSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(secondPromoSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> secondPromoCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(secondPromoSender).lastResult(secondPromoCaptor.capture());
      List<EntryScore<Object>> secondPromoHits =
          secondPromoCaptor.getValue().getEntries().getHits();
      assertThat(secondPromoHits).extracting(EntryScore::getKey).containsExactly("k2", "k1");
      assertThat(secondPromoHits.get(0).getScore()).isCloseTo(scoreV3, within(1e-4f));
      assertThat(secondPromoHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> pathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender).lastResult(pathBCaptor.capture());
      List<EntryScore<Object>> pathBHits = pathBCaptor.getValue().getEntries().getHits();
      assertThat(pathBHits).extracting(EntryScore::getKey).containsExactly("k2", "k1");
      assertThat(pathBHits.get(0).getScore()).isCloseTo(scoreV3, within(1e-4f));
      assertThat(pathBHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));
    } finally {
      allowScanProceed.countDown();
      allowWriterPin.countDown();
      Tier0VectorBucketListener.setBeforeRecordPutHookForTest(null);
      Tier0VectorBucketListener.setAfterBeginHydrationHookForTest(null);
      pool.shutdownNow();
    }
  }

  /**
   * Verifies Theorem 2(1) transition (ii) (v26 R1 M1) stale-AEQ write guard when a newer live
   * OVERWRITE resides in Tier-0: {@code seq=1} is delayed in the AEQ, {@code seq=2} is already
   * committed & evicted ({@code committedKeySequences[k] = 2}), and {@code seq=3} (live overwrite
   * {@code v3}) sits in Tier-0. Processing delayed {@code seq=1} MUST drop it immediately without
   * writing {@code v1} to Lucene or disturbing live {@code seq=3}; subsequent Path A processing of
   * {@code seq=3} commits {@code v3}, refreshes Lucene, and evicts Tier-0 cleanly to {@code 0}.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void pathADelayedSeq1EventDroppedWhenSeq2CommittedAndSeq3LiveOverwriteInTier0()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.20f, (float) Math.sqrt(1.0 - 0.04)};
    float[] v2 = new float[] {0.75f, (float) Math.sqrt(1.0 - 0.75 * 0.75)};
    float[] v3 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99)};
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    float scoreV3 = VectorSimilarityScorer.score(queryVec, v3, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    Object[] payloadV3 = new Object[] {v3, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketRegion bucket0 = mock(BucketRegion.class);
    when(bucket0.getId()).thenReturn(0);
    when(bucket0.isDestroyed()).thenReturn(false);

    Region<Object, Object> aeqRegion = mock(Region.class);
    when(aeqRegion.getFullPath()).thenReturn(REGION_PATH);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      java.util.concurrent.atomic.AtomicInteger repoUpdates =
          new java.util.concurrent.atomic.AtomicInteger(0);
      java.util.concurrent.atomic.AtomicInteger repoCommits =
          new java.util.concurrent.atomic.AtomicInteger(0);
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucket0, writer, serializer, mockStats, bucket0, null, "lock", mockIndex) {
        @Override
        public void update(Object key, Object value) throws IOException {
          repoUpdates.incrementAndGet();
          super.update(key, value);
        }

        @Override
        public void commit() throws IOException {
          repoCommits.incrementAndGet();
          super.commit();
        }

        @Override
        public void commitAndRefreshBlocking() throws IOException {
          repoCommits.incrementAndGet();
          super.commitAndRefreshBlocking();
        }
      };

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));
      when(mockRepoManager.getRepository(any(), any(), any())).thenReturn(repo);

      EventID id1 = new EventID(new byte[] {5}, 1L, 1L);
      EventID id2 = new EventID(new byte[] {5}, 1L, 2L);
      EventID id3 = new EventID(new byte[] {5}, 1L, 3L);

      // 1. seq=1 pinned (delayed AEQ event e1), seq=2 overwrites and commits via Path B ->
      // Lucene holds v2 and committedKeySequences[k] == 2; Tier-0 is empty.
      long seq1 = buffer.put("k-seq", v1, Map.of("category", "books"), payloadV1, id1);
      long seq2 = buffer.put("k-seq", v2, Map.of("category", "books"), payloadV2, id2);
      assertThat(seq1).isEqualTo(1L);
      assertThat(seq2).isEqualTo(2L);

      HybridKnnQueryContext pathBCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getMaxCommittedSequence("k-seq")).isEqualTo(2L);

      // 2. seq=3 (live overwrite v3) enters Tier-0!
      long seq3 = buffer.put("k-seq", v3, Map.of("category", "books"), payloadV3, id3);
      assertThat(seq3).isEqualTo(3L);
      assertThat(buffer.getTotalSize()).isEqualTo(1);

      // 3. Delayed AEQ event e1 (pinnedSeq=1 <= committed=2) arrives while seq=3 is live in Tier-0!
      GatewaySenderEventImpl delayedEvent1 = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(delayedEvent1).getRegion();
      when(delayedEvent1.getKey()).thenReturn("k-seq");
      when(delayedEvent1.getOperation()).thenReturn(Operation.CREATE);
      when(delayedEvent1.getDeserializedValue()).thenReturn(payloadV1);
      when(delayedEvent1.getEventId()).thenReturn(id1);

      int updatesBefore = repoUpdates.get();
      int commitsBefore = repoCommits.get();
      LuceneEventListener aeqListener = new LuceneEventListener(mockCache, mockRepoManager);
      assertThat(aeqListener.processEvents(List.of(delayedEvent1))).isTrue();

      // e1 MUST be dropped immediately: zero Lucene writes/commits, id1 acked, live seq=3 intact!
      assertThat(repoUpdates.get()).isEqualTo(updatesBefore);
      assertThat(repoCommits.get()).isEqualTo(commitsBefore);
      assertThat(registry.getStaleAeqEventsDroppedCount()).isEqualTo(1L);
      assertThat(buffer.getPinnedEventSequence(id1)).isEqualTo(-1L);
      assertThat(buffer.getEntry("k-seq")).isNotNull();
      assertThat(buffer.getEntry("k-seq").getSequence()).isEqualTo(3L);
      assertThat(buffer.getMaxCommittedSequence("k-seq")).isEqualTo(2L);

      // Verify raw Lucene searcher STILL holds v2 (zero regression to v1!), while hybrid read
      // observes live Tier-0 v3.
      List<EntryScore<Object>> rawLuceneHits = new ArrayList<>();
      repo.query(new KnnFloatVectorQuery(VECTOR_FIELD, queryVec, 5), 5, new IndexResultCollector() {
        @Override
        public String getName() {
          return "raw";
        }

        @Override
        public int size() {
          return rawLuceneHits.size();
        }

        @Override
        public void collect(Object key, float score) {
          rawLuceneHits.add(new EntryScore<>(key, score));
        }
      });
      assertThat(rawLuceneHits).singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f)));

      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      ResultSender<TopEntriesCollector> midHybridSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(midHybridSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> midCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(midHybridSender).lastResult(midCaptor.capture());
      List<EntryScore<Object>> midHits = midCaptor.getValue().getEntries().getHits();
      assertThat(midHits).singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV3, within(1e-4f)));

      // 4. Subsequent Path A processing of e3 (pinnedSeq=3 > committed=2) commits v3, refreshes
      // Lucene, advances committedKeySequences to 3, and evicts Tier-0 cleanly to 0!
      GatewaySenderEventImpl event3 = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(event3).getRegion();
      when(event3.getKey()).thenReturn("k-seq");
      when(event3.getOperation()).thenReturn(Operation.UPDATE);
      when(event3.getDeserializedValue()).thenReturn(payloadV3);
      when(event3.getEventId()).thenReturn(id3);

      assertThat(aeqListener.processEvents(List.of(event3))).isTrue();
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getMaxCommittedSequence("k-seq")).isEqualTo(3L);
      assertThat(buffer.getPinnedEventSequence(id3)).isEqualTo(-1L);

      ResultSender<TopEntriesCollector> finalSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(finalSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> finalCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(finalSender).lastResult(finalCaptor.capture());
      List<EntryScore<Object>> finalHits = finalCaptor.getValue().getEntries().getHits();
      assertThat(finalHits).singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV3, within(1e-4f)));
    }
  }

  /**
   * Verifies Theorem 2(1) transition (ii) (v26 R1 M1) stale-AEQ write guard when a newer live
   * TOMBSTONE resides in Tier-0: {@code seq=1} is delayed in the AEQ, {@code seq=2} is already
   * committed & evicted ({@code committedKeySequences[k] = 2}), and {@code seq=3} (live destroy
   * tombstone) sits in Tier-0. Processing delayed {@code seq=1} MUST drop it immediately without
   * resurrecting {@code v1} or disturbing the live {@code seq=3} tombstone; subsequent Path A
   * processing of {@code seq=3} deletes {@code k} from Lucene, refreshes, and evicts Tier-0 to
   * {@code 0}.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void pathADelayedSeq1EventDroppedWhenSeq2CommittedAndSeq3LiveTombstoneInTier0()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.20f, (float) Math.sqrt(1.0 - 0.04)};
    float[] v2 = new float[] {0.95f, (float) Math.sqrt(1.0 - 0.95 * 0.95)};
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketRegion bucket0 = mock(BucketRegion.class);
    when(bucket0.getId()).thenReturn(0);
    when(bucket0.isDestroyed()).thenReturn(false);

    Region<Object, Object> aeqRegion = mock(Region.class);
    when(aeqRegion.getFullPath()).thenReturn(REGION_PATH);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      java.util.concurrent.atomic.AtomicInteger repoUpdates =
          new java.util.concurrent.atomic.AtomicInteger(0);
      java.util.concurrent.atomic.AtomicInteger repoDeletes =
          new java.util.concurrent.atomic.AtomicInteger(0);
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucket0, writer, serializer, mockStats, bucket0, null, "lock", mockIndex) {
        @Override
        public void update(Object key, Object value) throws IOException {
          repoUpdates.incrementAndGet();
          super.update(key, value);
        }

        @Override
        public void delete(Object key) throws IOException {
          repoDeletes.incrementAndGet();
          super.delete(key);
        }
      };

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));
      when(mockRepoManager.getRepository(any(), any(), any())).thenReturn(repo);

      EventID id1 = new EventID(new byte[] {6}, 2L, 1L);
      EventID id2 = new EventID(new byte[] {6}, 2L, 2L);
      EventID id3Del = new EventID(new byte[] {6}, 2L, 3L);

      // 1. seq=1 pinned (delayed), seq=2 overwrites & commits via Path B -> Lucene holds v2,
      // committedKeySequences[k] == 2, Tier-0 is empty.
      long seq1 = buffer.put("k-tomb", v1, Map.of("category", "books"), payloadV1, id1);
      long seq2 = buffer.put("k-tomb", v2, Map.of("category", "books"), payloadV2, id2);
      assertThat(seq1).isEqualTo(1L);
      assertThat(seq2).isEqualTo(2L);

      HybridKnnQueryContext pathBCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getMaxCommittedSequence("k-tomb")).isEqualTo(2L);

      // 2. seq=3 (live destroy tombstone) enters Tier-0!
      long seq3 = buffer.destroy("k-tomb", id3Del);
      assertThat(seq3).isEqualTo(3L);
      assertThat(buffer.getEntry("k-tomb").isTombstone()).isTrue();

      // 3. Delayed AEQ event e1 (pinnedSeq=1 <= committed=2) arrives while seq=3 tombstone is
      // live in Tier-0 -> MUST drop e1 immediately with zero Lucene writes/deletes!
      GatewaySenderEventImpl delayedEvent1 = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(delayedEvent1).getRegion();
      when(delayedEvent1.getKey()).thenReturn("k-tomb");
      when(delayedEvent1.getOperation()).thenReturn(Operation.CREATE);
      when(delayedEvent1.getDeserializedValue()).thenReturn(payloadV1);
      when(delayedEvent1.getEventId()).thenReturn(id1);

      int updatesBefore = repoUpdates.get();
      int deletesBefore = repoDeletes.get();
      LuceneEventListener aeqListener = new LuceneEventListener(mockCache, mockRepoManager);
      assertThat(aeqListener.processEvents(List.of(delayedEvent1))).isTrue();

      assertThat(repoUpdates.get()).isEqualTo(updatesBefore);
      assertThat(repoDeletes.get()).isEqualTo(deletesBefore);
      assertThat(registry.getStaleAeqEventsDroppedCount()).isEqualTo(1L);
      assertThat(buffer.getPinnedEventSequence(id1)).isEqualTo(-1L);
      assertThat(buffer.getEntry("k-tomb")).isNotNull();
      assertThat(buffer.getEntry("k-tomb").isTombstone()).isTrue();
      assertThat(buffer.getEntry("k-tomb").getSequence()).isEqualTo(3L);

      // Raw Lucene still holds v2 (never regressed to v1), while hybrid read masks k-tomb (0 hits).
      List<EntryScore<Object>> rawLuceneHits = new ArrayList<>();
      repo.query(new KnnFloatVectorQuery(VECTOR_FIELD, queryVec, 5), 5, new IndexResultCollector() {
        @Override
        public String getName() {
          return "raw";
        }

        @Override
        public int size() {
          return rawLuceneHits.size();
        }

        @Override
        public void collect(Object key, float score) {
          rawLuceneHits.add(new EntryScore<>(key, score));
        }
      });
      assertThat(rawLuceneHits).singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f)));

      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      ResultSender<TopEntriesCollector> midSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(midSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> midCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(midSender).lastResult(midCaptor.capture());
      assertThat(midCaptor.getValue().getEntries().getHits()).isEmpty();

      // 4. Subsequent Path A processing of e3Del (pinnedSeq=3 > committed=2) deletes k-tomb from
      // Lucene, refreshes, advances committedKeySequences to 3, and evicts Tier-0 cleanly to 0!
      GatewaySenderEventImpl event3Del = mock(GatewaySenderEventImpl.class);
      doReturn(aeqRegion).when(event3Del).getRegion();
      when(event3Del.getKey()).thenReturn("k-tomb");
      when(event3Del.getOperation()).thenReturn(Operation.DESTROY);
      when(event3Del.getEventId()).thenReturn(id3Del);

      assertThat(aeqListener.processEvents(List.of(event3Del))).isTrue();
      assertThat(repoDeletes.get()).isEqualTo(deletesBefore + 1);
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      assertThat(buffer.getMaxCommittedSequence("k-tomb")).isEqualTo(3L);
      assertThat(buffer.getPinnedEventSequence(id3Del)).isEqualTo(-1L);

      // Post-eviction hybrid read returns empty (zero tombstone ghost!).
      ResultSender<TopEntriesCollector> finalSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(finalSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> finalCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(finalSender).lastResult(finalCaptor.capture());
      assertThat(finalCaptor.getValue().getEntries().getHits()).isEmpty();
    }
  }

  /**
   * Verifies Theorem 2(1) v27 (R1 M1 + R2 M1)
   * replication-to-{@code recordPut}/{@code recordDestroy}
   * crash boundary across TWO promotions:
   * <ol>
   * <li>Old primary {@code P} commits {@code (k-ov=v1, k-del=v1, k-base=vBase)} to Lucene, then
   * executes an overwrite ({@code k-ov: v1 -> v2}) and a destroy ({@code k-del -> tombstone}) that
   * both replicate to backup {@code B1}, and {@code P} crashes strictly BEFORE {@code P} executes
   * {@code recordPut}/{@code recordDestroy} (with {@code B2} initially lagging before redundancy
   * recovery!).</li>
   * <li>{@code B1} promotes via {@code afterPrimary}: acquires {@code B1}'s own
   * {@code RegionEntry} monitors, adopts BOTH unpinned old-term mutations into {@code B1}'s Tier-0
   * buffer, and linearizes them into {@code H} at {@code t_hyd} (strictly inside
   * {@code [inv(w), +inf)}). A concurrent reader blocked on {@code B1}'s {@code hydrationLatch}
   * wakes strictly after {@code t_hyd} and observes strictly {@code (k-ov=v2, k-base=vBase)} with
   * {@code k-del} absent (zero stale {@code v1}, zero tombstone ghost).</li>
   * <li>Once redundancy recovery replicates {@code B1 -> B2}, {@code B1} crashes
   * ({@code afterSecondary}) and {@code B2} promotes ({@code afterPrimary}) while Lucene still
   * holds stale {@code v1} for {@code k-ov} and {@code k-del}: {@code B2} serves strictly
   * {@code (k-ov=v2, k-base=vBase)} with {@code k-del} absent on both Path A and Path B, draining
   * Tier-0 cleanly to {@code 0}.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void primaryCrashAfterReplicationBeforeRecordPutAndDestroyAdoptsAtHydrationAndSurvivesSecondPromotion()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.35f, (float) Math.sqrt(1.0 - 0.35 * 0.35)};
    float[] vBase = new float[] {0.70f, (float) Math.sqrt(1.0 - 0.70 * 0.70)};
    float[] v2 = new float[] {0.98f, (float) Math.sqrt(1.0 - 0.98 * 0.98)};
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    // Backup B1 holds the interrupted unacked old-term overwrite (k-ov=v2) and destroy tombstone
    // (k-del) that replicated before P crashed prior to P's recordPut/recordDestroy.
    RegionEntry reB1Ov = mock(RegionEntry.class);
    RegionEntry reB1Base = mock(RegionEntry.class);
    RegionEntry reB1TombDel = mock(RegionEntry.class);
    when(reB1TombDel.isTombstone()).thenReturn(true);
    when(reB1TombDel.getKey()).thenReturn("k-del");
    RegionMap regionMapB1 = mock(RegionMap.class);
    when(regionMapB1.regionEntries()).thenReturn(Collections.singleton(reB1TombDel));

    EntrySnapshot esB1Ov = mock(EntrySnapshot.class);
    when(esB1Ov.getRawValue(true)).thenReturn(payloadV2);
    EntrySnapshot esB1Base = mock(EntrySnapshot.class);
    when(esB1Base.getRawValue(true)).thenReturn(payloadBase);

    CountDownLatch b1HydrationEntered = new CountDownLatch(1);
    CountDownLatch allowB1HydrationFinish = new CountDownLatch(1);

    BucketRegion bucketB1 = mock(BucketRegion.class);
    when(bucketB1.getId()).thenReturn(0);
    when(bucketB1.isDestroyed()).thenReturn(false);
    when(bucketB1.isEmpty()).thenReturn(false);
    when(bucketB1.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB1.getRegionEntry("k-ov")).thenReturn(reB1Ov);
    when(bucketB1.getRegionEntry("k-base")).thenReturn(reB1Base);
    when(bucketB1.getEntry("k-ov")).thenReturn(esB1Ov);
    when(bucketB1.getEntry("k-base")).thenReturn(esB1Base);
    when(bucketB1.getEntry("k-del")).thenReturn(null);
    when(bucketB1.getRegionMap()).thenReturn(regionMapB1);
    when(bucketB1.keySet()).thenAnswer(inv -> {
      b1HydrationEntered.countDown();
      allowB1HydrationFinish.await(5, TimeUnit.SECONDS);
      return Set.of("k-ov", "k-base");
    });

    // Backup B2 initially lags (still at stale v1) until redundancy recovery replicates B1 -> B2.
    java.util.concurrent.atomic.AtomicBoolean redundancyRecoveredToB2 = new AtomicBoolean(false);
    RegionEntry reB2Ov = mock(RegionEntry.class);
    RegionEntry reB2Base = mock(RegionEntry.class);
    RegionEntry reB2TombDel = mock(RegionEntry.class);
    when(reB2TombDel.isTombstone()).thenAnswer(inv -> redundancyRecoveredToB2.get());
    when(reB2TombDel.getKey()).thenReturn("k-del");
    RegionMap regionMapB2 = mock(RegionMap.class);
    when(regionMapB2.regionEntries()).thenReturn(Collections.singleton(reB2TombDel));

    EntrySnapshot esB2Ov = mock(EntrySnapshot.class);
    when(esB2Ov.getRawValue(true))
        .thenAnswer(inv -> redundancyRecoveredToB2.get() ? payloadV2 : payloadV1);
    EntrySnapshot esB2Base = mock(EntrySnapshot.class);
    when(esB2Base.getRawValue(true)).thenReturn(payloadBase);
    EntrySnapshot esB2DelV1 = mock(EntrySnapshot.class);
    when(esB2DelV1.getRawValue(true)).thenReturn(payloadV1);

    BucketRegion bucketB2 = mock(BucketRegion.class);
    when(bucketB2.getId()).thenReturn(0);
    when(bucketB2.isDestroyed()).thenReturn(false);
    when(bucketB2.isEmpty()).thenReturn(false);
    when(bucketB2.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB2.getRegionEntry("k-ov")).thenReturn(reB2Ov);
    when(bucketB2.getRegionEntry("k-base")).thenReturn(reB2Base);
    when(bucketB2.getEntry("k-ov")).thenReturn(esB2Ov);
    when(bucketB2.getEntry("k-base")).thenReturn(esB2Base);
    when(bucketB2.getEntry("k-del"))
        .thenAnswer(inv -> redundancyRecoveredToB2.get() ? null : esB2DelV1);
    when(bucketB2.getRegionMap()).thenReturn(regionMapB2);
    when(bucketB2.keySet()).thenAnswer(inv -> redundancyRecoveredToB2.get()
        ? Set.of("k-ov", "k-base")
        : Set.of("k-ov", "k-del", "k-base"));

    java.util.concurrent.atomic.AtomicReference<BucketRegion> activeBucketRef =
        new java.util.concurrent.atomic.AtomicReference<>(bucketB1);
    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> activeBucketRef.get());

    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(pr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      // Pre-crash committed Lucene still holds stale v1 for k-ov and k-del, plus k-base.
      repo.update("k-ov", payloadV1);
      repo.update("k-del", payloadV1);
      repo.update("k-base", payloadBase);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // 1. Old primary P crashed strictly after backup B1 applied overwrite (k-ov=v2) + destroy
      // (k-del) and strictly before P's recordPut/recordDestroy. B1 promotes via afterPrimary!
      Future<?> b1PromoFuture = pool.submit(() -> partitionListener.afterPrimary(0));
      assertThat(b1HydrationEntered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isTrue();

      // Concurrent reader blocks on B1's hydrationLatch until t_hyd!
      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      ResultSender<TopEntriesCollector> b1ReaderSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(b1ReaderSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      Future<?> b1ReaderFuture =
          pool.submit(() -> new DistributedHybridKnnFunction().execute(mockContext));
      Thread.sleep(30L);
      assertThat(b1ReaderFuture.isDone()).isFalse();

      // Release B1 hydration -> linearizes both interrupted old-term writes at t_hyd!
      allowB1HydrationFinish.countDown();
      b1PromoFuture.get(5, TimeUnit.SECONDS);
      b1ReaderFuture.get(5, TimeUnit.SECONDS);

      ArgumentCaptor<TopEntriesCollector> b1Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(b1ReaderSender).lastResult(b1Captor.capture());
      List<EntryScore<Object>> b1Hits = b1Captor.getValue().getEntries().getHits();
      assertThat(b1Hits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(b1Hits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(b1Hits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // Explicit inter-promotion read r_1 on B1 strictly between Promotion 1 and Promotion 2
      // (after hydrationLatch opened, before B1 crashes) confirms B1 serves (k-ov=v2, k-base=vBase)
      // with k-del absent.
      ResultSender<TopEntriesCollector> b1InterPromoSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(b1InterPromoSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> b1InterCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(b1InterPromoSender).lastResult(b1InterCaptor.capture());
      List<EntryScore<Object>> b1InterHits = b1InterCaptor.getValue().getEntries().getHits();
      assertThat(b1InterHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(b1InterHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(b1InterHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // 2. Redundancy recovery replicates B1 -> B2, then B1 crashes (afterSecondary) BEFORE Lucene
      // flushes, and B2 promotes (afterPrimary)!
      redundancyRecoveredToB2.set(true);
      partitionListener.afterSecondary(0);
      activeBucketRef.set(bucketB2);
      partitionListener.afterPrimary(0);

      // B2 serves strictly (k-ov=v2, k-base=vBase) with k-del absent on BOTH Path A and Path B!
      ResultSender<TopEntriesCollector> b2PathASender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(b2PathASender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> b2PathACaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(b2PathASender).lastResult(b2PathACaptor.capture());
      List<EntryScore<Object>> b2PathAHits = b2PathACaptor.getValue().getEntries().getHits();
      assertThat(b2PathAHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(b2PathAHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(b2PathAHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      ResultSender<TopEntriesCollector> b2PathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(b2PathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> b2PathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(b2PathBSender).lastResult(b2PathBCaptor.capture());
      List<EntryScore<Object>> b2PathBHits = b2PathBCaptor.getValue().getEntries().getHits();
      assertThat(b2PathBHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(b2PathBHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(b2PathBHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));
    } finally {
      allowB1HydrationFinish.countDown();
      pool.shutdownNow();
    }
  }

  /**
   * Verifies Theorem 2(1) v28 (R1 M1 + R2 M1) explicit ownership-term-local vs. cross-promotion
   * rollback boundary: when an interrupted unacknowledged overwrite ({@code k-ov: v1 -> v2}) and
   * destroy ({@code k-del -> tombstone}) reach ONLY backup {@code B1} before {@code P} crashes,
   * an inter-promotion read {@code r_1} on {@code B1} observes the adopted {@code B1}-term state
   * ({@code k-ov=v2, k-base=vBase}, {@code k-del} absent). If {@code B1} then crashes strictly
   * BEFORE {@code B1 -> B2} redundancy recovery replicates those unacknowledged writes to
   * {@code B2}, {@code B2}'s promotion read {@code r_2} cleanly reverts to the last
   * successor-durable state on {@code B2} ({@code k-ov=v1, k-del=v1, k-base=vBase}) with zero
   * buffer corruption or lingering stale tombstones.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void preRecoveryCrashOfB1OnlyUnackedWriteDemonstratesOwnershipTermLocalRollbackBoundary()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.40f, (float) Math.sqrt(1.0 - 0.16)};
    float[] vBase = new float[] {0.75f, (float) Math.sqrt(1.0 - 0.75 * 0.75)};
    float[] v2 = new float[] {0.98f, (float) Math.sqrt(1.0 - 0.98 * 0.98)};
    float scoreV1 = VectorSimilarityScorer.score(queryVec, v1, VectorSimilarityFunction.COSINE);
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    // B1 received unacknowledged overwrite (k-ov=v2) and destroy (k-del tombstone).
    RegionEntry reB1TombDel = mock(RegionEntry.class);
    when(reB1TombDel.isTombstone()).thenReturn(true);
    when(reB1TombDel.getKey()).thenReturn("k-del");
    RegionMap regionMapB1 = mock(RegionMap.class);
    when(regionMapB1.regionEntries()).thenReturn(Collections.singleton(reB1TombDel));

    EntrySnapshot esB1Ov = mock(EntrySnapshot.class);
    when(esB1Ov.getRawValue(true)).thenReturn(payloadV2);
    EntrySnapshot esB1Base = mock(EntrySnapshot.class);
    when(esB1Base.getRawValue(true)).thenReturn(payloadBase);

    BucketRegion bucketB1 = mock(BucketRegion.class);
    when(bucketB1.getId()).thenReturn(0);
    when(bucketB1.isDestroyed()).thenReturn(false);
    when(bucketB1.isEmpty()).thenReturn(false);
    when(bucketB1.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB1.keySet()).thenReturn(Set.of("k-ov", "k-base"));
    when(bucketB1.getEntry("k-ov")).thenReturn(esB1Ov);
    when(bucketB1.getEntry("k-base")).thenReturn(esB1Base);
    when(bucketB1.getEntry("k-del")).thenReturn(null);
    when(bucketB1.getRegionMap()).thenReturn(regionMapB1);

    // B2 NEVER received the B1-only unacked writes before B1 crashed (retains last
    // successor-durable state: k-ov=v1, k-del=v1, k-base=vBase).
    EntrySnapshot esB2V1 = mock(EntrySnapshot.class);
    when(esB2V1.getRawValue(true)).thenReturn(payloadV1);
    EntrySnapshot esB2Base = mock(EntrySnapshot.class);
    when(esB2Base.getRawValue(true)).thenReturn(payloadBase);

    BucketRegion bucketB2 = mock(BucketRegion.class);
    when(bucketB2.getId()).thenReturn(0);
    when(bucketB2.isDestroyed()).thenReturn(false);
    when(bucketB2.isEmpty()).thenReturn(false);
    when(bucketB2.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB2.keySet()).thenReturn(Set.of("k-ov", "k-del", "k-base"));
    when(bucketB2.getEntry("k-ov")).thenReturn(esB2V1);
    when(bucketB2.getEntry("k-del")).thenReturn(esB2V1);
    when(bucketB2.getEntry("k-base")).thenReturn(esB2Base);
    when(bucketB2.getRegionMap()).thenReturn(mock(RegionMap.class));

    java.util.concurrent.atomic.AtomicReference<BucketRegion> activeBucketRef =
        new java.util.concurrent.atomic.AtomicReference<>(bucketB1);
    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> activeBucketRef.get());

    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(pr);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      repo.update("k-ov", payloadV1);
      repo.update("k-del", payloadV1);
      repo.update("k-base", payloadBase);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();

      // 1. B1 promotes -> ownership-term-local read r_1 observes B1-only unacked writes.
      partitionListener.afterPrimary(0);
      ResultSender<TopEntriesCollector> r1Sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r1Sender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r1Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r1Sender).lastResult(r1Captor.capture());
      List<EntryScore<Object>> r1Hits = r1Captor.getValue().getEntries().getHits();
      assertThat(r1Hits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(r1Hits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r1Hits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // 2. B1 crashes strictly BEFORE B1 -> B2 redundancy recovery -> B2 promotes and cleanly
      // serves the last successor-durable state on B2: (k-base=vBase, k-del=v1, k-ov=v1).
      partitionListener.afterSecondary(0);
      activeBucketRef.set(bucketB2);
      partitionListener.afterPrimary(0);

      ResultSender<TopEntriesCollector> r2Sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2Sender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r2Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2Sender).lastResult(r2Captor.capture());
      List<EntryScore<Object>> r2Hits = r2Captor.getValue().getEntries().getHits();
      assertThat(r2Hits).extracting(EntryScore::getKey).containsExactly("k-base", "k-del", "k-ov");
      assertThat(r2Hits.get(0).getScore()).isCloseTo(scoreBase, within(1e-4f));
      assertThat(r2Hits.get(1).getScore()).isCloseTo(scoreV1, within(1e-4f));
      assertThat(r2Hits.get(2).getScore()).isCloseTo(scoreV1, within(1e-4f));
    }
  }

  /**
   * Verifies Theorem 2(1) v29 (R1 M1 + R2 M2) Case (i) — <b>fully-replicated unpinned write</b>
   * in History Class G:
   * <ol>
   * <li>Primary {@code P} commits {@code (k-ov=v1, k-del=v1, k-base=vBase)} to Lucene, then
   * completes synchronous {@code rf=2} replication of overwrite ({@code k-ov: v1 -> v2}) and
   * destroy ({@code k-del -> tombstone}) to BOTH backups {@code B1} and {@code B2}, and crashes
   * strictly BEFORE {@code P} executes {@code recordPut}/{@code recordDestroy}.</li>
   * <li>{@code B1} promotes ({@code afterPrimary}), linearizes both unpinned writes into the
   * single global history {@code H} at {@code t_hyd} ({@code inv(w) < t_hyd}), unblocks a
   * concurrent reader on {@code hydrationLatch}, and serves {@code r_1} observing strictly
   * {@code (k-ov=v2, k-base=vBase)} with {@code k-del} absent.</li>
   * <li>{@code B1} crashes IMMEDIATELY ({@code afterSecondary}) with ZERO re-replication and
   * without flushing Lucene; {@code B2} promotes ({@code afterPrimary}) and serves {@code r_2}
   * observing strictly {@code (k-ov=v2, k-base=vBase)} with {@code k-del} absent on both Path A
   * and Path B, draining Tier-0 cleanly to {@code 0}.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void fullyReplicatedUnpinnedWriteSurvivesChainedPromotionsWithZeroReReplication()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.30f, (float) Math.sqrt(1.0 - 0.09)};
    float[] vBase = new float[] {0.72f, (float) Math.sqrt(1.0 - 0.72 * 0.72)};
    float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99)};
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    // BOTH B1 and B2 already received P's synchronous rf=2 replication of (k-ov=v2, k-del=tomb)
    // before P crashed prior to P's recordPut/recordDestroy. Zero B1 -> B2 re-replication occurs.
    RegionEntry reB1Ov = mock(RegionEntry.class);
    RegionEntry reB1Base = mock(RegionEntry.class);
    RegionEntry reB1TombDel = mock(RegionEntry.class);
    when(reB1TombDel.isTombstone()).thenReturn(true);
    when(reB1TombDel.getKey()).thenReturn("k-del");
    RegionMap regionMapB1 = mock(RegionMap.class);
    when(regionMapB1.regionEntries()).thenReturn(Collections.singleton(reB1TombDel));

    EntrySnapshot esB1Ov = mock(EntrySnapshot.class);
    when(esB1Ov.getRawValue(true)).thenReturn(payloadV2);
    EntrySnapshot esB1Base = mock(EntrySnapshot.class);
    when(esB1Base.getRawValue(true)).thenReturn(payloadBase);

    CountDownLatch b1HydrationEntered = new CountDownLatch(1);
    CountDownLatch allowB1HydrationFinish = new CountDownLatch(1);

    BucketRegion bucketB1 = mock(BucketRegion.class);
    when(bucketB1.getId()).thenReturn(0);
    when(bucketB1.isDestroyed()).thenReturn(false);
    when(bucketB1.isEmpty()).thenReturn(false);
    when(bucketB1.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB1.getRegionEntry("k-ov")).thenReturn(reB1Ov);
    when(bucketB1.getRegionEntry("k-base")).thenReturn(reB1Base);
    when(bucketB1.getEntry("k-ov")).thenReturn(esB1Ov);
    when(bucketB1.getEntry("k-base")).thenReturn(esB1Base);
    when(bucketB1.getEntry("k-del")).thenReturn(null);
    when(bucketB1.getRegionMap()).thenReturn(regionMapB1);
    when(bucketB1.keySet()).thenAnswer(inv -> {
      b1HydrationEntered.countDown();
      allowB1HydrationFinish.await(5, TimeUnit.SECONDS);
      return Set.of("k-ov", "k-base");
    });

    // B2 is immutable from t=0: already holds (k-ov=v2, k-del=tomb, k-base=vBase) with zero GII.
    RegionEntry reB2Ov = mock(RegionEntry.class);
    RegionEntry reB2Base = mock(RegionEntry.class);
    RegionEntry reB2TombDel = mock(RegionEntry.class);
    when(reB2TombDel.isTombstone()).thenReturn(true);
    when(reB2TombDel.getKey()).thenReturn("k-del");
    RegionMap regionMapB2 = mock(RegionMap.class);
    when(regionMapB2.regionEntries()).thenReturn(Collections.singleton(reB2TombDel));

    EntrySnapshot esB2Ov = mock(EntrySnapshot.class);
    when(esB2Ov.getRawValue(true)).thenReturn(payloadV2);
    EntrySnapshot esB2Base = mock(EntrySnapshot.class);
    when(esB2Base.getRawValue(true)).thenReturn(payloadBase);

    BucketRegion bucketB2 = mock(BucketRegion.class);
    when(bucketB2.getId()).thenReturn(0);
    when(bucketB2.isDestroyed()).thenReturn(false);
    when(bucketB2.isEmpty()).thenReturn(false);
    when(bucketB2.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB2.getRegionEntry("k-ov")).thenReturn(reB2Ov);
    when(bucketB2.getRegionEntry("k-base")).thenReturn(reB2Base);
    when(bucketB2.getEntry("k-ov")).thenReturn(esB2Ov);
    when(bucketB2.getEntry("k-base")).thenReturn(esB2Base);
    when(bucketB2.getEntry("k-del")).thenReturn(null);
    when(bucketB2.getRegionMap()).thenReturn(regionMapB2);
    when(bucketB2.keySet()).thenReturn(Set.of("k-ov", "k-base"));

    java.util.concurrent.atomic.AtomicReference<BucketRegion> activeBucketRef =
        new java.util.concurrent.atomic.AtomicReference<>(bucketB1);
    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> activeBucketRef.get());

    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(pr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      // Pre-crash committed Lucene still holds stale v1 for k-ov and k-del, plus k-base.
      repo.update("k-ov", payloadV1);
      repo.update("k-del", payloadV1);
      repo.update("k-base", payloadBase);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();

      // 1. B1 promotes after P crashed before recordPut/recordDestroy; concurrent read r_1 blocks
      // on hydrationLatch until t_hyd and then observes (k-ov=v2, k-base=vBase), k-del absent.
      Future<?> b1PromoFuture = pool.submit(() -> partitionListener.afterPrimary(0));
      assertThat(b1HydrationEntered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isTrue();

      ResultSender<TopEntriesCollector> r1Sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r1Sender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      Future<?> r1Future =
          pool.submit(() -> new DistributedHybridKnnFunction().execute(mockContext));
      Thread.sleep(30L);
      assertThat(r1Future.isDone()).isFalse();

      allowB1HydrationFinish.countDown();
      b1PromoFuture.get(5, TimeUnit.SECONDS);
      r1Future.get(5, TimeUnit.SECONDS);

      ArgumentCaptor<TopEntriesCollector> r1Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r1Sender).lastResult(r1Captor.capture());
      List<EntryScore<Object>> r1Hits = r1Captor.getValue().getEntries().getHits();
      assertThat(r1Hits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(r1Hits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r1Hits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // 2. B1 crashes IMMEDIATELY with ZERO B1 -> B2 re-replication and without flushing Lucene.
      // B2 promotes and serves r_2 observing strictly (k-ov=v2, k-base=vBase), k-del absent!
      partitionListener.afterSecondary(0);
      activeBucketRef.set(bucketB2);
      partitionListener.afterPrimary(0);

      ResultSender<TopEntriesCollector> r2PathASender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2PathASender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r2PathACaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2PathASender).lastResult(r2PathACaptor.capture());
      List<EntryScore<Object>> r2PathAHits = r2PathACaptor.getValue().getEntries().getHits();
      assertThat(r2PathAHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(r2PathAHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r2PathAHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // Path B unsupported-filter flush on B2 also observes (k-ov=v2, k-base=vBase) and drains to 0
      ResultSender<TopEntriesCollector> r2PathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2PathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> r2PathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2PathBSender).lastResult(r2PathBCaptor.capture());
      List<EntryScore<Object>> r2PathBHits = r2PathBCaptor.getValue().getEntries().getHits();
      assertThat(r2PathBHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(r2PathBHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r2PathBHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));
    } finally {
      allowB1HydrationFinish.countDown();
      pool.shutdownNow();
    }
  }

  /**
   * Verifies Theorem 2(1) v29 (R1 M1 + R2 M2) Case (ii) — <b>redundancy-recovery ordering against
   * successor-term writes</b>:
   * <ol>
   * <li>Old-term unpinned write {@code w_old} ({@code k-ord=vOld}, {@code VersionTag}
   * {@code entryVersion=2, regionVersion=2}) is adopted on {@code B1} during {@code B1}'s
   * {@code afterPrimary}, so {@code B1} initially serves {@code vOld}.</li>
   * <li>In {@code B1}'s ownership term, a newer write {@code w_new} ({@code k-ord=vNew}, strictly
   * higher {@code VersionTag} {@code entryVersion=3, regionVersion=3}) is admitted on {@code B1}
   * (updating both {@code B1}'s {@code BucketRegion} and {@code Tier0VectorDeltaBuffer} via
   * {@code afterUpdate}) and replicated onto {@code B2}'s real Geode versioned
   * {@link VersionedThinRegionEntryHeapObjectKey}.</li>
   * <li>During {@code B1 -> B2} redundancy recovery (GII), any stale/delayed chunk carrying
   * adopted old-term {@code w_old} ({@code entryVersion=2 < 3}) is rejected by Geode's real
   * {@code VersionStamp.processVersionTag} with {@link ConcurrentCacheModificationException}
   * (the exact check invoked by {@code AbstractRegionMap.initialImagePut}), so {@code B2}'s
   * {@code BucketRegion} preserves {@code w_new} ({@code entryVersion=3}) and never regresses to
   * {@code w_old}.</li>
   * <li>After {@code B1} crashes ({@code afterSecondary}) prior to Lucene flush, {@code B2}
   * promotes ({@code afterPrimary}) and serves strictly {@code (k-ord=vNew)} on both Path A and
   * Path B (draining Tier-0 cleanly to {@code 0}).</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void redundancyRecoveryVersionTagOrderingPreservesNewerB1TermWriteOverAdoptedOldTermWrite()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] vBase = new float[] {0.25f, (float) Math.sqrt(1.0 - 0.0625)};
    float[] vOld = new float[] {0.65f, (float) Math.sqrt(1.0 - 0.65 * 0.65)};
    float[] vNew = new float[] {0.98f, (float) Math.sqrt(1.0 - 0.98 * 0.98)};
    float scoreOld = VectorSimilarityScorer.score(queryVec, vOld, VectorSimilarityFunction.COSINE);
    float scoreNew = VectorSimilarityScorer.score(queryVec, vNew, VectorSimilarityFunction.COSINE);

    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadOld = new Object[] {vOld, "books"};
    Object[] payloadNew = new Object[] {vNew, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    // Real Geode VersionTag / VersionStamp members for P (old term), B1 (term 2), and B2 (backup)
    InternalDistributedMember memberP = mock(InternalDistributedMember.class);
    InternalDistributedMember memberB1 = mock(InternalDistributedMember.class);
    InternalDistributedMember memberB2 = mock(InternalDistributedMember.class);

    VMVersionTag tagOld = new VMVersionTag();
    tagOld.setEntryVersion(2);
    tagOld.setRegionVersion(2L);
    tagOld.setMemberID(memberP);
    tagOld.setVersionTimeStamp(1_000L);

    VMVersionTag tagNew = new VMVersionTag();
    tagNew.setEntryVersion(3);
    tagNew.setRegionVersion(3L);
    tagNew.setMemberID(memberB1);
    tagNew.setVersionTimeStamp(2_000L);

    RegionVersionVector<InternalDistributedMember> rvv = mock(RegionVersionVector.class);
    when(rvv.getCanonicalId(any())).thenAnswer(inv -> inv.getArgument(0));
    CachePerfStats perfStats = mock(CachePerfStats.class);

    // B1 starts with adopted old-term w_old, then receives newer B1-term write w_new.
    java.util.concurrent.atomic.AtomicReference<Object[]> b1OrdValueRef =
        new java.util.concurrent.atomic.AtomicReference<>(payloadOld);
    RegionEntry reB1Ord = mock(RegionEntry.class);
    EntrySnapshot esB1Ord = mock(EntrySnapshot.class);
    when(esB1Ord.getRawValue(true)).thenAnswer(inv -> b1OrdValueRef.get());

    BucketRegion bucketB1 = mock(BucketRegion.class);
    when(bucketB1.getId()).thenReturn(0);
    when(bucketB1.isDestroyed()).thenReturn(false);
    when(bucketB1.isEmpty()).thenReturn(false);
    when(bucketB1.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB1.getRegionEntry("k-ord")).thenReturn(reB1Ord);
    when(bucketB1.getEntry("k-ord")).thenReturn(esB1Ord);
    when(bucketB1.keySet()).thenReturn(Set.of("k-ord"));
    when(bucketB1.getRegionMap()).thenReturn(mock(RegionMap.class));

    // B2 uses a REAL Geode VersionedThinRegionEntryHeapObjectKey carrying real VersionStamp state!
    BucketRegion bucketB2 = mock(BucketRegion.class);
    when(bucketB2.getId()).thenReturn(0);
    when(bucketB2.isDestroyed()).thenReturn(false);
    when(bucketB2.isEmpty()).thenReturn(false);
    when(bucketB2.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB2.getVersionVector()).thenReturn(rvv);
    when(bucketB2.getCachePerfStats()).thenReturn(perfStats);
    when(bucketB2.getRegionMap()).thenReturn(mock(RegionMap.class));

    VersionedThinRegionEntryHeapObjectKey reB2Ord =
        new VersionedThinRegionEntryHeapObjectKey(bucketB2, "k-ord", payloadBase);
    EntrySnapshot esB2Ord = mock(EntrySnapshot.class);
    when(esB2Ord.getRawValue(true)).thenAnswer(inv -> reB2Ord.getValueInVM(bucketB2));
    when(bucketB2.getRegionEntry("k-ord")).thenReturn(reB2Ord);
    when(bucketB2.getEntry("k-ord")).thenReturn(esB2Ord);
    when(bucketB2.keySet()).thenReturn(Set.of("k-ord"));

    java.util.concurrent.atomic.AtomicReference<BucketRegion> activeBucketRef =
        new java.util.concurrent.atomic.AtomicReference<>(bucketB1);
    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> activeBucketRef.get());

    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);
    KeyInfo keyInfo0 = mock(KeyInfo.class);
    when(keyInfo0.getBucketId()).thenReturn(0);
    when(pr.getKeyInfo(eq("k-ord"), any())).thenReturn(keyInfo0);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(pr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      // Pre-crash committed Lucene still holds stale vBase.
      repo.update("k-ord", payloadBase);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();

      // 1. B1 promotes and adopts old-term w_old (entryVersion=2) into Tier-0 -> serves vOld.
      partitionListener.afterPrimary(0);
      long adoptedSeq = registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getKeySequence("k-ord");
      assertThat(adoptedSeq).isGreaterThanOrEqualTo(Tier0VectorDeltaBuffer.LIVE_SEQUENCE_START);

      ResultSender<TopEntriesCollector> rOldSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(rOldSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> rOldCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(rOldSender).lastResult(rOldCaptor.capture());
      List<EntryScore<Object>> rOldHits = rOldCaptor.getValue().getEntries().getHits();
      assertThat(rOldHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("k-ord");
        assertThat(h.getScore()).isCloseTo(scoreOld, within(1e-4f));
      });

      // 2. B1 admits newer write w_new (entryVersion=3, regionVersion=3) in B1's term, updates
      // B1's BucketRegion + Tier-0 via afterUpdate, and replicates tagNew to B2's VersionStamp.
      b1OrdValueRef.set(payloadNew);
      EntryEventImpl b1UpdateEvent = mock(EntryEventImpl.class);
      when(b1UpdateEvent.getRegion()).thenReturn(pr);
      when(b1UpdateEvent.getKey()).thenReturn("k-ord");
      when(b1UpdateEvent.getNewValue()).thenReturn(payloadNew);
      when(b1UpdateEvent.getEventId()).thenReturn(new EventID(new byte[] {9}, 1L, 3L));
      listener.afterUpdate(b1UpdateEvent);

      long newTermSeq = registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getKeySequence("k-ord");
      assertThat(newTermSeq).isGreaterThan(adoptedSeq);

      // Replicate w_new (entryVersion=3) onto B2's real VersionedThinRegionEntryHeapObjectKey
      reB2Ord.processVersionTag(bucketB2, tagNew, false, false, memberB2, memberB1, true);
      reB2Ord.setValue(bucketB2, payloadNew);
      assertThat(reB2Ord.getEntryVersion()).isEqualTo(3);
      assertThat(reB2Ord.getRegionVersion()).isEqualTo(3L);

      // B1 read immediately observes w_new (never w_old)
      ResultSender<TopEntriesCollector> rB1NewSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(rB1NewSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> rB1NewCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(rB1NewSender).lastResult(rB1NewCaptor.capture());
      List<EntryScore<Object>> rB1NewHits = rB1NewCaptor.getValue().getEntries().getHits();
      assertThat(rB1NewHits).singleElement()
          .satisfies(h -> assertThat(h.getScore()).isCloseTo(scoreNew, within(1e-4f)));

      // 3. Simulate B1 -> B2 redundancy recovery (GII) carrying stale adopted w_old
      // (entryVersion=2 < stampVersion=3): Geode's real VersionStamp.processVersionTag throws
      // ConcurrentCacheModificationException (caught by AbstractRegionMap.initialImagePut),
      // so B2 preserves w_new (entryVersion=3) and NEVER regresses to w_old!
      assertThatThrownBy(
          () -> reB2Ord.processVersionTag(bucketB2, tagOld, false, false, memberB2, memberB1, true))
              .isInstanceOf(ConcurrentCacheModificationException.class);
      assertThat(reB2Ord.getEntryVersion()).isEqualTo(3);
      assertThat(reB2Ord.getRegionVersion()).isEqualTo(3L);
      assertThat(reB2Ord.getValueInVM(bucketB2)).isSameAs(payloadNew);

      // 4. B1 crashes before Lucene flushes; B2 promotes and serves w_new on BOTH Path A & Path B!
      partitionListener.afterSecondary(0);
      activeBucketRef.set(bucketB2);
      partitionListener.afterPrimary(0);

      ResultSender<TopEntriesCollector> rB2PathASender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(rB2PathASender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> rB2PathACaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(rB2PathASender).lastResult(rB2PathACaptor.capture());
      List<EntryScore<Object>> rB2PathAHits = rB2PathACaptor.getValue().getEntries().getHits();
      assertThat(rB2PathAHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("k-ord");
        assertThat(h.getScore()).isCloseTo(scoreNew, within(1e-4f));
      });

      ResultSender<TopEntriesCollector> rB2PathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(rB2PathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> rB2PathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(rB2PathBSender).lastResult(rB2PathBCaptor.capture());
      List<EntryScore<Object>> rB2PathBHits = rB2PathBCaptor.getValue().getEntries().getHits();
      assertThat(rB2PathBHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("k-ord");
        assertThat(h.getScore()).isCloseTo(scoreNew, within(1e-4f));
      });
    }
  }

  /**
   * Verifies Theorem 2(1) v30 (R1 M2 + R2 M2) arbitrary {@code rf >= 2} / 3-backup partial-subset
   * history partition ({@code S = {B1, B3} != {B1, B2, B3}}):
   * <ol>
   * <li>Unacknowledged overwrite ({@code k-ov: v1 -> v2}) and destroy ({@code k-del -> tombstone})
   * reach ONLY proper subset {@code {B1, B3}} ({@code B2} still holds {@code k-ov=v1, k-del=v1,
   * k-base=vBase}) before primary {@code P} crashes. {@code B1} promotes, serves {@code r_1}
   * observing {@code (k-ov=v2, k-base=vBase)} with {@code k-del} absent, and crashes prior to
   * Lucene flush.</li>
   * <li><b>Sub-case (i) — Class L (explicit rollback boundary):</b> {@code B2} promotes and
   * completes hydration {@code t_hyd(B2)} locally BEFORE receiving {@code w} from surviving
   * replica {@code B3}; {@code B2} cleanly serves {@code (k-base=vBase, k-del=v1, k-ov=v1)} on
   * both Path A and Path B with zero buffer corruption or stale tombstones.</li>
   * <li><b>Sub-case (ii) — Class G preservation:</b> Surviving replica {@code B3} replicates
   * {@code w} ({@code k-ov=v2, k-del=tombstone}) to {@code B2} strictly BEFORE {@code B2}
   * completes hydration {@code t_hyd(B2)}; {@code B2} promotes (blocking concurrent reader
   * {@code r_2} on {@code hydrationLatch} until {@code t_hyd(B2)}) and serves strictly
   * {@code (k-ov=v2, k-base=vBase)} with {@code k-del} absent on both Path A and Path B (draining
   * Tier-0 cleanly to {@code 0}).</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void threeBackupPartialSubsetDemonstratesClassLRollbackAndClassGRecoveryPreservation()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v1 = new float[] {0.35f, (float) Math.sqrt(1.0 - 0.35 * 0.35)};
    float[] vBase = new float[] {0.72f, (float) Math.sqrt(1.0 - 0.72 * 0.72)};
    float[] v2 = new float[] {0.98f, (float) Math.sqrt(1.0 - 0.98 * 0.98)};
    float scoreV1 = VectorSimilarityScorer.score(queryVec, v1, VectorSimilarityFunction.COSINE);
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    // Replica B1 & surviving replica B3 both received unacknowledged w = {k-ov=v2, k-del=tomb}.
    RegionEntry reB1TombDel = mock(RegionEntry.class);
    when(reB1TombDel.isTombstone()).thenReturn(true);
    when(reB1TombDel.getKey()).thenReturn("k-del");
    RegionMap regionMapB1 = mock(RegionMap.class);
    when(regionMapB1.regionEntries()).thenReturn(Collections.singleton(reB1TombDel));

    EntrySnapshot esB1Ov = mock(EntrySnapshot.class);
    when(esB1Ov.getRawValue(true)).thenReturn(payloadV2);
    EntrySnapshot esB1Base = mock(EntrySnapshot.class);
    when(esB1Base.getRawValue(true)).thenReturn(payloadBase);

    BucketRegion bucketB1 = mock(BucketRegion.class);
    when(bucketB1.getId()).thenReturn(0);
    when(bucketB1.isDestroyed()).thenReturn(false);
    when(bucketB1.isEmpty()).thenReturn(false);
    when(bucketB1.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB1.keySet()).thenReturn(Set.of("k-ov", "k-base"));
    when(bucketB1.getEntry("k-ov")).thenReturn(esB1Ov);
    when(bucketB1.getEntry("k-base")).thenReturn(esB1Base);
    when(bucketB1.getEntry("k-del")).thenReturn(null);
    when(bucketB1.getRegionMap()).thenReturn(regionMapB1);

    // B3 holds the exact same durable state {k-ov=v2, k-del=tomb, k-base=vBase} to source GII.
    Map<String, Object[]> b3LiveState = Map.of("k-ov", payloadV2, "k-base", payloadBase);
    Set<String> b3Tombstones = Set.of("k-del");

    // B2 initially did NOT receive w: holds {k-ov=v1, k-del=v1, k-base=vBase}.
    java.util.concurrent.atomic.AtomicReference<Map<String, Object[]>> b2LiveStateRef =
        new java.util.concurrent.atomic.AtomicReference<>(
            Map.of("k-ov", payloadV1, "k-del", payloadV1, "k-base", payloadBase));
    java.util.concurrent.atomic.AtomicReference<Set<String>> b2TombstonesRef =
        new java.util.concurrent.atomic.AtomicReference<>(Collections.emptySet());
    java.util.concurrent.atomic.AtomicBoolean gateB2Hydration = new AtomicBoolean(false);
    CountDownLatch b2HydrationEntered = new CountDownLatch(1);
    CountDownLatch allowB2HydrationFinish = new CountDownLatch(1);

    RegionMap regionMapB2 = mock(RegionMap.class);
    when(regionMapB2.regionEntries()).thenAnswer(inv -> {
      Set<RegionEntry> tombEntries = new HashSet<>();
      for (String tombKey : b2TombstonesRef.get()) {
        RegionEntry re = mock(RegionEntry.class);
        when(re.isTombstone()).thenReturn(true);
        when(re.getKey()).thenReturn(tombKey);
        tombEntries.add(re);
      }
      return tombEntries;
    });

    BucketRegion bucketB2 = mock(BucketRegion.class);
    when(bucketB2.getId()).thenReturn(0);
    when(bucketB2.isDestroyed()).thenReturn(false);
    when(bucketB2.isEmpty()).thenReturn(false);
    when(bucketB2.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB2.getRegionMap()).thenReturn(regionMapB2);
    when(bucketB2.keySet()).thenAnswer(inv -> {
      if (gateB2Hydration.get()) {
        b2HydrationEntered.countDown();
        allowB2HydrationFinish.await(5, TimeUnit.SECONDS);
      }
      return b2LiveStateRef.get().keySet();
    });
    when(bucketB2.getEntry(any())).thenAnswer(inv -> {
      Object[] val = b2LiveStateRef.get().get(inv.getArgument(0));
      if (val == null) {
        return null;
      }
      EntrySnapshot snap = mock(EntrySnapshot.class);
      when(snap.getRawValue(true)).thenReturn(val);
      return snap;
    });

    java.util.concurrent.atomic.AtomicReference<BucketRegion> activeBucketRef =
        new java.util.concurrent.atomic.AtomicReference<>(bucketB1);
    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> activeBucketRef.get());

    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(pr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    HybridKnnQueryContext hybridCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .addMetadataFilter("category", "books")
        .build();
    HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .filterQuery("category:boks~1", "category")
        .build();

    // --- Sub-case (i): Class L rollback when B2 hydrates BEFORE B3 -> B2 recovery ---
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      repo.update("k-ov", payloadV1);
      repo.update("k-del", payloadV1);
      repo.update("k-base", payloadBase);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // B1 promotes and exposes w ({k-ov=v2, k-base=vBase}, k-del absent).
      partitionListener.afterPrimary(0);
      ResultSender<TopEntriesCollector> r1Sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r1Sender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r1Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r1Sender).lastResult(r1Captor.capture());
      List<EntryScore<Object>> r1Hits = r1Captor.getValue().getEntries().getHits();
      assertThat(r1Hits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(r1Hits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r1Hits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // B1 crashes; B2 hydrates locally BEFORE B3 -> B2 recovery delivers w (Class L).
      partitionListener.afterSecondary(0);
      activeBucketRef.set(bucketB2);
      partitionListener.afterPrimary(0);

      ResultSender<TopEntriesCollector> r2ClassLSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2ClassLSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r2ClassLCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2ClassLSender).lastResult(r2ClassLCaptor.capture());
      List<EntryScore<Object>> r2ClassLHits = r2ClassLCaptor.getValue().getEntries().getHits();
      assertThat(r2ClassLHits).extracting(EntryScore::getKey)
          .containsExactly("k-base", "k-del", "k-ov");
      assertThat(r2ClassLHits.get(0).getScore()).isCloseTo(scoreBase, within(1e-4f));
      assertThat(r2ClassLHits.get(1).getScore()).isCloseTo(scoreV1, within(1e-4f));
      assertThat(r2ClassLHits.get(2).getScore()).isCloseTo(scoreV1, within(1e-4f));

      // Path B on B2 under Class L also cleanly returns B2's durable state and drains Tier-0.
      ResultSender<TopEntriesCollector> r2ClassLPathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2ClassLPathBSender);
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> r2ClassLPathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2ClassLPathBSender).lastResult(r2ClassLPathBCaptor.capture());
      List<EntryScore<Object>> r2ClassLPathBHits =
          r2ClassLPathBCaptor.getValue().getEntries().getHits();
      assertThat(r2ClassLPathBHits).extracting(EntryScore::getKey)
          .containsExactly("k-base", "k-del", "k-ov");
    }

    // --- Sub-case (ii): Class G preservation when B3 -> B2 recovery finishes BEFORE t_hyd(B2) ---
    partitionListener.afterSecondary(0);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB2, writer, serializer, mockStats, bucketB2, null, "lock", mockIndex);
      repo.update("k-ov", payloadV1);
      repo.update("k-del", payloadV1);
      repo.update("k-base", payloadBase);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // Surviving replica B3 completes GII recovery to B2 strictly BEFORE B2 finishes t_hyd(B2).
      b2LiveStateRef.set(b3LiveState);
      b2TombstonesRef.set(b3Tombstones);
      gateB2Hydration.set(true);

      Future<?> b2PromoFuture = pool.submit(() -> partitionListener.afterPrimary(0));
      assertThat(b2HydrationEntered.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(registry.isHydrating(REGION_PATH, INDEX_NAME, 0)).isTrue();

      ResultSender<TopEntriesCollector> r2ClassGSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2ClassGSender);
      when(mockContext.getArguments()).thenReturn(hybridCtx);
      Future<?> r2Future =
          pool.submit(() -> new DistributedHybridKnnFunction().execute(mockContext));
      Thread.sleep(25L);
      assertThat(r2Future.isDone()).isFalse();

      allowB2HydrationFinish.countDown();
      b2PromoFuture.get(5, TimeUnit.SECONDS);
      r2Future.get(5, TimeUnit.SECONDS);

      ArgumentCaptor<TopEntriesCollector> r2ClassGCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2ClassGSender).lastResult(r2ClassGCaptor.capture());
      List<EntryScore<Object>> r2ClassGHits = r2ClassGCaptor.getValue().getEntries().getHits();
      assertThat(r2ClassGHits).extracting(EntryScore::getKey).containsExactly("k-ov", "k-base");
      assertThat(r2ClassGHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r2ClassGHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

      // Path B on B2 under Class G also observes (k-ov=v2, k-base=vBase) and drains Tier-0 to 0.
      ResultSender<TopEntriesCollector> r2ClassGPathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2ClassGPathBSender);
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> r2ClassGPathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2ClassGPathBSender).lastResult(r2ClassGPathBCaptor.capture());
      List<EntryScore<Object>> r2ClassGPathBHits =
          r2ClassGPathBCaptor.getValue().getEntries().getHits();
      assertThat(r2ClassGPathBHits).extracting(EntryScore::getKey)
          .containsExactly("k-ov", "k-base");
      assertThat(r2ClassGPathBHits.get(0).getScore()).isCloseTo(scoreV2, within(1e-4f));
      assertThat(r2ClassGPathBHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));
    } finally {
      allowB2HydrationFinish.countDown();
      pool.shutdownNow();
    }
  }

  /**
   * Verifies Algorithm 1 Path B (v30 R1 M3 + R2 M2) lock discipline and failure modes:
   * <ol>
   * <li><b>Path A–Path B lock contention:</b> Path A holds {@code flushLock} and pauses before
   * {@code evictCommittedEntries} (which acquires {@code pathBBarrierLock.readLock}). Path B
   * acquires {@code pathBBarrierLock.writeLock}, fails non-blocking {@code flushLock.tryLock()},
   * drops {@code pathBBarrierLock.writeLock} so Path A completes cleanly with ZERO AB-BA deadlock,
   * then re-acquires {@code pathBBarrierLock.writeLock}, drains Tier-0, and returns exact hits.
   * </li>
   * <li><b>Demotion-during-retry:</b> While Path B drops {@code pathBBarrierLock.writeLock} and
   * awaits {@code flushLock}, bucket 0 is demoted ({@code isPrimary -> false},
   * {@code removeBucket} advances {@code ownershipGeneration}). When {@code flushLock} releases,
   * Path B re-acquires {@code pathBBarrierLock.writeLock}, immediately detects
   * {@code !isOwnershipCutValid}, aborts cleanly with {@link PrimaryBucketException}, and releases
   * {@code pathBBarrierLock.writeLock}.</li>
   * <li><b>Post-commit / pre-refresh abort:</b> Real {@link IndexRepositoryImpl} succeeds
   * {@code writer.commit()} and throws strictly BEFORE {@code SearcherManager.maybeRefreshBlocking}
   * runs. {@code abortFlush} restores all batch entries into {@code E_active}, both
   * {@code flushLock} and {@code pathBBarrierLock.writeLock} unlock cleanly, {@code searcherEpoch}
   * advances monotonically, an immediate Path A read sees non-regressing visibility without a
   * refreshed searcher, and a subsequent Path B read completes the refresh and drains Tier-0 to
   * {@code 0}.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void pathBContentionDropAndRetryDemotionDuringRetryAndPostCommitPreRefreshAbort()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] vBase = new float[] {0.50f, (float) Math.sqrt(1.0 - 0.25)};
    float[] vPathA = new float[] {0.90f, (float) Math.sqrt(1.0 - 0.81)};
    float[] vNew = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99)};
    float[] vStale = new float[] {0.95f, (float) Math.sqrt(1.0 - 0.95 * 0.95)};
    float scoreBase =
        VectorSimilarityScorer.score(queryVec, vBase, VectorSimilarityFunction.COSINE);
    float scorePathA =
        VectorSimilarityScorer.score(queryVec, vPathA, VectorSimilarityFunction.COSINE);
    float scoreNew = VectorSimilarityScorer.score(queryVec, vNew, VectorSimilarityFunction.COSINE);

    Object[] payloadBase = new Object[] {vBase, "books"};
    Object[] payloadPathA = new Object[] {vPathA, "books"};
    Object[] payloadNew = new Object[] {vNew, "books"};
    Object[] payloadStale = new Object[] {vStale, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    AtomicBoolean isPrimary = new AtomicBoolean(true);
    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenAnswer(inv -> isPrimary.get());

    BucketRegion bucket0 = mock(BucketRegion.class);
    when(bucket0.getId()).thenReturn(0);
    when(bucket0.isDestroyed()).thenReturn(false);
    when(bucket0.getBucketAdvisor()).thenReturn(advisor);

    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenReturn(bucket0);
    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .filterQuery("category:boks~1", "category")
        .build();
    HybridKnnQueryContext supportedCtx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .addMetadataFilter("category", "books")
        .build();

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      // --- Sub-case (i): Path A-Path B lock contention (zero AB-BA deadlock) ---
      Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> buffer1 =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

      CountDownLatch pathAHoldingFlushLock = new CountDownLatch(1);
      CountDownLatch allowPathAEvict = new CountDownLatch(1);
      AtomicBoolean pathAEvictionCompleted = new AtomicBoolean(false);

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        IndexRepositoryImpl repo = new IndexRepositoryImpl(
            bucket0, writer, serializer, mockStats, bucket0, null, "lock", mockIndex);
        repo.update("k-base", payloadBase);
        repo.commitAndRefreshBlocking();

        long seqA = buffer1.put("k-pathA", vPathA, Map.of("category", "books"), payloadPathA);
        buffer1.put("k-extra", vNew, Map.of("category", "books"), payloadNew);
        Tier0VectorDeltaBuffer.DeltaEntry<Object> entryA = buffer1.getEntry("k-pathA");
        assertThat(seqA).isGreaterThan(0L);

        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, repo));
        ResultSender<TopEntriesCollector> contentionSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(contentionSender);
        when(mockContext.getArguments()).thenReturn(fuzzyCtx);

        // Path A thread acquires flushLock first (strict order: flushLock -> pathB.readLock).
        Future<?> pathAFuture = pool.submit(() -> {
          java.util.concurrent.locks.ReentrantLock flushLock = buffer1.getFlushLock();
          flushLock.lock();
          try {
            repo.update("k-pathA", payloadPathA);
            repo.commitAndRefreshBlocking();
            pathAHoldingFlushLock.countDown();
            if (!allowPathAEvict.await(5, TimeUnit.SECONDS)) {
              throw new IllegalStateException("allowPathAEvict timed out");
            }
            // Requires pathBBarrierLock.readLock(): succeeds ONLY because Path B dropped
            // pathBBarrierLock.writeLock() when flushLock.tryLock() returned false!
            buffer1.evictCommittedEntries(Map.of("k-pathA", entryA));
            pathAEvictionCompleted.set(true);
            return null;
          } finally {
            flushLock.unlock();
          }
        });

        assertThat(pathAHoldingFlushLock.await(5, TimeUnit.SECONDS)).isTrue();
        Future<?> pathBFuture =
            pool.submit(() -> new DistributedHybridKnnFunction().execute(mockContext));
        // Give Path B time to acquire pathBWrite, fail flushLock.tryLock(), and drop pathBWrite.
        Thread.sleep(30L);
        assertThat(pathBFuture.isDone()).isFalse();

        allowPathAEvict.countDown();
        pathAFuture.get(5, TimeUnit.SECONDS);
        pathBFuture.get(5, TimeUnit.SECONDS);

        assertThat(pathAEvictionCompleted.get()).isTrue();
        assertThat(buffer1.isPathBWriteHeldByCurrentThread()).isFalse();
        assertThat(buffer1.isFlushLocked()).isFalse();
        assertThat(buffer1.getTotalSize()).isEqualTo(0);

        ArgumentCaptor<TopEntriesCollector> captor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(contentionSender).lastResult(captor.capture());
        List<EntryScore<Object>> hits = captor.getValue().getEntries().getHits();
        assertThat(hits).extracting(EntryScore::getKey)
            .containsExactly("k-extra", "k-pathA", "k-base");
        assertThat(hits.get(0).getScore()).isCloseTo(scoreNew, within(1e-4f));
        assertThat(hits.get(1).getScore()).isCloseTo(scorePathA, within(1e-4f));
        assertThat(hits.get(2).getScore()).isCloseTo(scoreBase, within(1e-4f));
      }

      // --- Sub-case (ii): Demotion-during-retry aborts cleanly with PrimaryBucketException ---
      Tier0VectorRegistry.removeCache(mockCache);
      registry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> buffer2 =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
      buffer2.put("k-demote", vNew, Map.of("category", "books"), payloadNew);

      CountDownLatch holderAcquiredFlushLock = new CountDownLatch(1);
      CountDownLatch releaseHolderFlushLock = new CountDownLatch(1);

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        IndexRepositoryImpl repo = new IndexRepositoryImpl(
            bucket0, writer, serializer, mockStats, bucket0, null, "lock", mockIndex);
        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, repo));
        ResultSender<TopEntriesCollector> demoteSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(demoteSender);
        when(mockContext.getArguments()).thenReturn(fuzzyCtx);

        Future<?> flushHolder = pool.submit(() -> {
          java.util.concurrent.locks.ReentrantLock flushLock = buffer2.getFlushLock();
          flushLock.lock();
          try {
            holderAcquiredFlushLock.countDown();
            releaseHolderFlushLock.await(5, TimeUnit.SECONDS);
            return null;
          } finally {
            flushLock.unlock();
          }
        });

        assertThat(holderAcquiredFlushLock.await(5, TimeUnit.SECONDS)).isTrue();
        Future<?> pathBDemoteFuture =
            pool.submit(() -> new DistributedHybridKnnFunction().execute(mockContext));
        Thread.sleep(30L);
        assertThat(pathBDemoteFuture.isDone()).isFalse();

        // Demote bucket 0 while Path B is waiting in contention retry loop.
        isPrimary.set(false);
        registry.removeBucket(REGION_PATH, INDEX_NAME, 0);
        releaseHolderFlushLock.countDown();
        flushHolder.get(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> pathBDemoteFuture.get(5, TimeUnit.SECONDS))
            .hasCauseInstanceOf(InternalFunctionInvocationTargetException.class)
            .hasRootCauseInstanceOf(PrimaryBucketException.class);
        assertThat(buffer2.isPathBWriteHeldByCurrentThread()).isFalse();
        assertThat(buffer2.isFlushLocked()).isFalse();
      } finally {
        isPrimary.set(true);
        releaseHolderFlushLock.countDown();
      }

      // --- Sub-case (iii): Post-commit / pre-refresh abort preserves non-regressing visibility ---
      Tier0VectorRegistry.removeCache(mockCache);
      registry = Tier0VectorRegistry.forCache(mockCache);
      Tier0VectorDeltaBuffer<Object> buffer3 =
          registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

      try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
          IndexWriter writer =
              new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
        IndexRepositoryImpl repo = new IndexRepositoryImpl(
            bucket0, writer, serializer, mockStats, bucket0, null, "lock", mockIndex);
        repo.update("k-base", payloadBase);
        repo.update("k-stale", payloadStale);
        repo.commitAndRefreshBlocking();
        long epochBeforeAbort = repo.getSearcherEpoch();
        assertThat(epochBeforeAbort % 2L).isEqualTo(0L);

        buffer3.put("k-new", vNew, Map.of("category", "books"), payloadNew);
        buffer3.destroy("k-stale");

        when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
            .thenReturn(Map.of(0, repo));

        // Inject one-shot failure strictly AFTER writer.commit() and BEFORE maybeRefreshBlocking().
        AtomicBoolean injectedAbort = new AtomicBoolean(false);
        IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(() -> {
          if (injectedAbort.compareAndSet(false, true)) {
            throw new IllegalStateException("simulated post-commit pre-refresh failure");
          }
        });
        try {
          ResultSender<TopEntriesCollector> abortSender = mock(ResultSender.class);
          when(mockContext.getResultSender()).thenReturn(abortSender);
          when(mockContext.getArguments()).thenReturn(fuzzyCtx);
          assertThatThrownBy(() -> new DistributedHybridKnnFunction().execute(mockContext))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("post-commit pre-refresh");
        } finally {
          IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(null);
        }

        assertThat(injectedAbort.get()).isTrue();
        assertThat(buffer3.isFlushing()).isFalse();
        assertThat(buffer3.isFlushLocked()).isFalse();
        assertThat(buffer3.isPathBWriteHeldByCurrentThread()).isFalse();
        assertThat(repo.getSearcherEpoch()).isGreaterThan(epochBeforeAbort);
        assertThat(repo.getSearcherEpoch() % 2L).isEqualTo(0L);
        // abortFlush restored k-new (live) and k-stale (tombstone) into E_active!
        Tier0VectorDeltaBuffer.Snapshot<Object> restoredSnap = buffer3.snapshot();
        assertThat(restoredSnap.getLiveEntries()).containsOnlyKeys("k-new");
        assertThat(restoredSnap.getTombstonedKeys()).containsExactly("k-stale");

        // Immediate Path A read sees non-regressing visibility even before SearcherManager refresh!
        ResultSender<TopEntriesCollector> afterAbortPathASender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(afterAbortPathASender);
        when(mockContext.getArguments()).thenReturn(supportedCtx);
        new DistributedHybridKnnFunction().execute(mockContext);
        ArgumentCaptor<TopEntriesCollector> pathACaptor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(afterAbortPathASender).lastResult(pathACaptor.capture());
        List<EntryScore<Object>> pathAHits = pathACaptor.getValue().getEntries().getHits();
        assertThat(pathAHits).extracting(EntryScore::getKey).containsExactly("k-new", "k-base");
        assertThat(pathAHits.get(0).getScore()).isCloseTo(scoreNew, within(1e-4f));
        assertThat(pathAHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));

        // Subsequent Path B read drains restored Tier-0 + refreshes SearcherManager cleanly to 0!
        ResultSender<TopEntriesCollector> retryPathBSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(retryPathBSender);
        when(mockContext.getArguments()).thenReturn(fuzzyCtx);
        new DistributedHybridKnnFunction().execute(mockContext);
        assertThat(buffer3.getTotalSize()).isEqualTo(0);
        assertThat(buffer3.isPathBWriteHeldByCurrentThread()).isFalse();
        ArgumentCaptor<TopEntriesCollector> pathBCaptor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(retryPathBSender).lastResult(pathBCaptor.capture());
        List<EntryScore<Object>> pathBHits = pathBCaptor.getValue().getEntries().getHits();
        assertThat(pathBHits).extracting(EntryScore::getKey).containsExactly("k-new", "k-base");
        assertThat(pathBHits.get(0).getScore()).isCloseTo(scoreNew, within(1e-4f));
        assertThat(pathBHits.get(1).getScore()).isCloseTo(scoreBase, within(1e-4f));
      }
    } finally {
      IndexRepositoryImpl.setAfterCommitBeforeRefreshHookForTest(null);
      pool.shutdownNow();
    }
  }

  /**
   * Verifies deterministic tie-breaking (score descending, {@code String.valueOf(key)} ascending)
   * both inside {@link Tier0VectorDeltaBuffer.Snapshot#search} when {@code > k} entries tie on
   * exact FP32 score and across the Lucene + Tier-0 merge in {@link DistributedHybridKnnFunction}.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void deterministicTieBreakOrdersEqualScoresByKeyAscendingAcrossTier0AndMerge()
      throws Exception {
    float[] unit = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);
    // Insert in reverse/mixed order to catch any HashMap iteration-order sensitivity.
    buffer.put("k-d", unit, Map.of("tag", "tie"));
    buffer.put("k-b", unit, Map.of("tag", "tie"));
    buffer.put("k-c", unit, Map.of("tag", "tie"));
    buffer.put("k-a", unit, Map.of("tag", "tie"));

    List<EntryScore<Object>> tier0Top2 = buffer.snapshot().search(
        unit, 2, VectorSimilarityFunction.COSINE, meta -> "tie".equals(meta.get("tag")));
    assertThat(tier0Top2).extracting(EntryScore::getKey).containsExactly("k-a", "k-b");

    LuceneSerializer<float[]> serializer = (idx, vec) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, vec, VectorSimilarityFunction.COSINE));
      doc.add(new StringField("tag", "tie", Field.Store.NO));
      return Collections.singletonList(doc);
    };

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);
      repo.update("k-e", unit);
      repo.update("k-0", unit);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      ResultSender<TopEntriesCollector> tieSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(tieSender);
      HybridKnnQueryContext ctx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, unit, 3)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("tag", "tie")
          .build();
      when(mockContext.getArguments()).thenReturn(ctx);

      new DistributedHybridKnnFunction().execute(mockContext);

      ArgumentCaptor<TopEntriesCollector> captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(tieSender).lastResult(captor.capture());
      List<EntryScore<Object>> tieHits = captor.getValue().getEntries().getHits();
      assertThat(tieHits).extracting(EntryScore::getKey)
          .containsExactly("k-0", "k-a", "k-b");
    }
  }

  /**
   * Verifies Theorem 2(1) v31 (R1 M2 + R2 M2) exhaustive FP32 pre-truncation deterministic
   * tie-breaking {@code (score DESC, String.valueOf(key) ASC)} and the 1-visible-document-per-key
   * invariant across multiple Lucene leaves and Tier-0:
   * <ol>
   * <li>Two Lucene segments (multiple leaves) hold equal-score documents where key {@code "b"} has
   * strictly lower {@code docId} than key {@code "a"} (after an update to {@code "b"} confirming
   * atomic term-delete preserves exactly 1 live Lucene document per key), plus a higher-scoring
   * Lucene key {@code "0-masked"} tombstoned in Tier-0 and a tied Tier-0 live entry {@code "c"}.
   * </li>
   * <li>With {@code k = 1}, Lucene's default {@code KnnFloatVectorQuery} /
   * {@code TopScoreDocCollector}
   * breaks ties by {@code docId ASC} and truncates {@code "a"} in favor of {@code "b"} before the
   * final merge ever sees {@code "a"}.</li>
   * <li>In exhaustive FP32 mode ({@code exhaustiveFp32(true)}), {@link IndexRepositoryImpl} scores
   * every eligible live document across all leaves and applies
   * {@code (score DESC, String.valueOf(key) ASC)} BEFORE truncating the base top-{@code k'} heap,
   * so {@code "a"} strictly wins on Path A (both inline-mask and oversample-fallback
   * {@code k' = k + |T_mask|}) AND on Path B (unsupported {@code FuzzyQuery} draining Tier-0 to
   * {@code 0}).</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void exhaustiveFp32TieBreakAppliesScoreDescKeyAscBeforeBaseTruncationAcrossLeavesAndTier0()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] tieVec = new float[] {0.9f, (float) Math.sqrt(1.0 - 0.81), 0.0f, 0.0f};
    float[] maskedHigherVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] oldBVec = new float[] {0.2f, (float) Math.sqrt(1.0 - 0.04), 0.0f, 0.0f};
    float expectedTieScore =
        VectorSimilarityScorer.score(queryVec, tieVec, VectorSimilarityFunction.COSINE);

    Object[] payloadOldB = new Object[] {oldBVec, "books"};
    Object[] payloadTie = new Object[] {tieVec, "books"};
    Object[] payloadMaskedHigher = new Object[] {maskedHigherVec, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);

      // Leaf 0: initial "b" (then overwritten in Leaf 1 to verify 1-visible-doc-per-key invariant)
      // plus "0-masked" with higher score 1.0.
      repo.update("b", payloadOldB);
      repo.update("0-masked", payloadMaskedHigher);
      repo.commitAndRefreshBlocking();

      // Leaf 1: atomic update("b") replaces prior live doc for "b" with tieVec (lower docId than
      // "a").
      repo.update("b", payloadTie);
      repo.commitAndRefreshBlocking();

      // Leaf 2: key "a" with identical tieVec (strictly higher global docId than "b").
      repo.update("a", payloadTie);
      repo.commitAndRefreshBlocking();

      // Verify multiple Lucene leaves, 1-visible-doc-per-key invariant, and docId("b") < docId("a")
      int docIdA = -1;
      int docIdB = -1;
      int liveCountB = 0;
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        assertThat(reader.leaves().size()).isGreaterThanOrEqualTo(2);
        StoredFields sf = reader.storedFields();
        for (LeafReaderContext leaf : reader.leaves()) {
          Bits liveDocs = leaf.reader().getLiveDocs();
          for (int d = 0; d < leaf.reader().maxDoc(); d++) {
            if (liveDocs != null && !liveDocs.get(d)) {
              continue;
            }
            Object key = SerializerUtil.getKey(sf.document(leaf.docBase + d));
            if ("b".equals(key)) {
              liveCountB++;
              docIdB = leaf.docBase + d;
            } else if ("a".equals(key)) {
              docIdA = leaf.docBase + d;
            }
          }
        }
      }
      assertThat(liveCountB).isEqualTo(1);
      assertThat(docIdB).isGreaterThanOrEqualTo(0);
      assertThat(docIdA).isGreaterThan(docIdB);

      // Tier-0 holds a tombstone masking "0-masked" and a tied live entry "c" (same tieVec).
      buffer.destroy("0-masked");
      buffer.put("c", tieVec, Map.of("category", "books"), payloadTie);

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      // Sanity check: default non-exhaustive KnnFloatVectorQuery (k=1) truncates by docId ASC,
      // returning "b" instead of "a".
      ResultSender<TopEntriesCollector> nonExhaustiveSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(nonExhaustiveSender);
      HybridKnnQueryContext nonExhaustiveCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 1)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .build();
      when(mockContext.getArguments()).thenReturn(nonExhaustiveCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> nonExCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(nonExhaustiveSender).lastResult(nonExCaptor.capture());
      List<EntryScore<Object>> nonExHits = nonExCaptor.getValue().getEntries().getHits();
      assertThat(nonExHits).extracting(EntryScore::getKey).containsExactly("b");

      // 1. Path A (inline mask, exhaustiveFp32=true, k=1): "a" strictly beats lower-docId "b" and
      // tied Tier-0 "c"!
      ResultSender<TopEntriesCollector> pathAInlineSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathAInlineSender);
      HybridKnnQueryContext pathACtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 1)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .exhaustiveFp32(true)
          .build();
      when(mockContext.getArguments()).thenReturn(pathACtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> pathAInlineCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathAInlineSender).lastResult(pathAInlineCaptor.capture());
      List<EntryScore<Object>> pathAInlineHits =
          pathAInlineCaptor.getValue().getEntries().getHits();
      assertThat(pathAInlineHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("a");
        assertThat(h.getScore()).isCloseTo(expectedTieScore, within(1e-5f));
      });

      // 2. Path A (oversample fallback k' = k + |T_mask|, exhaustiveFp32=true, k=1): force
      // oversample path via maxClauseCount=2 so T_mask={"0-masked","c"} triggers k'=1+2=3.
      // 1-visible-doc-per-key guarantees "a" survives top-k' before post-masking!
      int savedMaxClauses = IndexSearcher.getMaxClauseCount();
      IndexSearcher.setMaxClauseCount(2);
      try {
        DistributedHybridKnnFunction.resetMaskTelemetry();
        ResultSender<TopEntriesCollector> pathAOversampleSender = mock(ResultSender.class);
        when(mockContext.getResultSender()).thenReturn(pathAOversampleSender);
        when(mockContext.getArguments()).thenReturn(pathACtx);
        new DistributedHybridKnnFunction().execute(mockContext);
        assertThat(DistributedHybridKnnFunction.getOversampleFallbackQueryCount()).isEqualTo(1L);
        ArgumentCaptor<TopEntriesCollector> pathAOversampleCaptor =
            ArgumentCaptor.forClass(TopEntriesCollector.class);
        verify(pathAOversampleSender).lastResult(pathAOversampleCaptor.capture());
        List<EntryScore<Object>> pathAOversampleHits =
            pathAOversampleCaptor.getValue().getEntries().getHits();
        assertThat(pathAOversampleHits).singleElement().satisfies(h -> {
          assertThat(h.getKey()).isEqualTo("a");
          assertThat(h.getScore()).isCloseTo(expectedTieScore, within(1e-5f));
        });
      } finally {
        IndexSearcher.setMaxClauseCount(savedMaxClauses);
      }

      // 3. Path B (unsupported FuzzyQuery draining Tier-0 "c" & tombstone "0-masked" into Lucene,
      // exhaustiveFp32=true, k=1): "a" strictly wins across all leaves and Tier-0 drains to 0!
      ResultSender<TopEntriesCollector> pathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(pathBSender);
      HybridKnnQueryContext pathBCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 1)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .exhaustiveFp32(true)
          .build();
      when(mockContext.getArguments()).thenReturn(pathBCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(buffer.getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> pathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(pathBSender).lastResult(pathBCaptor.capture());
      List<EntryScore<Object>> pathBHits = pathBCaptor.getValue().getEntries().getHits();
      assertThat(pathBHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("a");
        assertThat(h.getScore()).isCloseTo(expectedTieScore, within(1e-5f));
      });
    }
  }

  /**
   * Verifies Theorem 2(1) v31 (R1 M3 + R2 M1) Class G sufficiency overwrite schedule:
   * <ol>
   * <li>Unacknowledged partial write {@code w_1(x=v1)} reaches ONLY backup {@code B1} ({@code B2}
   * retains stale {@code x=v0} and NEVER receives {@code v1}). {@code B1} promotes, hydrates
   * {@code x=v1}, and serves {@code r_1(v1)}.</li>
   * <li>An acknowledged overwrite {@code w_2(x=v2)} on {@code B1} synchronously replicates
   * {@code x=v2} (strictly higher {@code VersionTag}) directly to {@code B2} (without {@code B2}
   * ever receiving {@code x=v1}) and updates {@code B1}'s Tier-0 via {@code afterUpdate}.</li>
   * <li>{@code B1} crashes prior to Lucene flush (committed Lucene still holds stale {@code v0});
   * {@code B2} promotes and serves {@code r_2(v2)} on BOTH Path A and Path B (draining Tier-0 to
   * {@code 0}), yielding the single valid global linearized history
   * {@code w_0(x=v0) -> w_1(x=v1) -> r_1(v1) -> w_2(x=v2) -> r_2(v2)} with zero rollback.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void observedPartiallyReplicatedWriteSupersededByAckedOverwritePreservesGlobalLinearizability()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v0 = new float[] {0.30f, (float) Math.sqrt(1.0 - 0.09)};
    float[] v1 = new float[] {0.70f, (float) Math.sqrt(1.0 - 0.49)};
    float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99)};
    float scoreV1 = VectorSimilarityScorer.score(queryVec, v1, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);

    Object[] payloadV0 = new Object[] {v0, "books"};
    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    BucketAdvisor advisor = mock(BucketAdvisor.class);
    when(advisor.isPrimary()).thenReturn(true);

    InternalDistributedMember memberB1 = mock(InternalDistributedMember.class);
    InternalDistributedMember memberB2 = mock(InternalDistributedMember.class);
    RegionVersionVector<InternalDistributedMember> rvv = mock(RegionVersionVector.class);
    when(rvv.getCanonicalId(any())).thenAnswer(inv -> inv.getArgument(0));
    CachePerfStats perfStats = mock(CachePerfStats.class);

    // B1 received partially replicated unacked w_1(x=v1) before P crashed.
    java.util.concurrent.atomic.AtomicReference<Object[]> b1ValueRef =
        new java.util.concurrent.atomic.AtomicReference<>(payloadV1);
    RegionEntry reB1X = mock(RegionEntry.class);
    EntrySnapshot esB1X = mock(EntrySnapshot.class);
    when(esB1X.getRawValue(true)).thenAnswer(inv -> b1ValueRef.get());

    BucketRegion bucketB1 = mock(BucketRegion.class);
    when(bucketB1.getId()).thenReturn(0);
    when(bucketB1.isDestroyed()).thenReturn(false);
    when(bucketB1.isEmpty()).thenReturn(false);
    when(bucketB1.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB1.getRegionEntry("x")).thenReturn(reB1X);
    when(bucketB1.getEntry("x")).thenReturn(esB1X);
    when(bucketB1.keySet()).thenReturn(Set.of("x"));
    when(bucketB1.getRegionMap()).thenReturn(mock(RegionMap.class));

    // B2 starts at v0 and NEVER receives v1!
    BucketRegion bucketB2 = mock(BucketRegion.class);
    when(bucketB2.getId()).thenReturn(0);
    when(bucketB2.isDestroyed()).thenReturn(false);
    when(bucketB2.isEmpty()).thenReturn(false);
    when(bucketB2.getBucketAdvisor()).thenReturn(advisor);
    when(bucketB2.getVersionVector()).thenReturn(rvv);
    when(bucketB2.getCachePerfStats()).thenReturn(perfStats);
    when(bucketB2.getRegionMap()).thenReturn(mock(RegionMap.class));

    VersionedThinRegionEntryHeapObjectKey reB2X =
        new VersionedThinRegionEntryHeapObjectKey(bucketB2, "x", payloadV0);
    EntrySnapshot esB2X = mock(EntrySnapshot.class);
    when(esB2X.getRawValue(true)).thenAnswer(inv -> reB2X.getValueInVM(bucketB2));
    when(bucketB2.getRegionEntry("x")).thenReturn(reB2X);
    when(bucketB2.getEntry("x")).thenReturn(esB2X);
    when(bucketB2.keySet()).thenReturn(Set.of("x"));

    java.util.concurrent.atomic.AtomicReference<BucketRegion> activeBucketRef =
        new java.util.concurrent.atomic.AtomicReference<>(bucketB1);
    PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
    when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> activeBucketRef.get());

    PartitionedRegion pr = mock(PartitionedRegion.class);
    when(pr.getFullPath()).thenReturn(REGION_PATH);
    when(pr.getRegionService()).thenReturn(mockCache);
    when(pr.getDataStore()).thenReturn(dataStore);
    when(pr.isDestroyed()).thenReturn(false);
    KeyInfo keyInfo0 = mock(KeyInfo.class);
    when(keyInfo0.getBucketId()).thenReturn(0);
    when(pr.getKeyInfo(eq("x"), any())).thenReturn(keyInfo0);

    when(mockContext.getDataSet()).thenReturn(pr);
    when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
    when(mockIndex.getName()).thenReturn(INDEX_NAME);
    when(mockRepoManager.getIndex()).thenReturn(mockIndex);

    Tier0VectorBucketListener<String, Object[]> listener = new Tier0VectorBucketListener<>(
        INDEX_NAME, pair -> (float[]) pair[0], pair -> Map.of("category", (String) pair[1]));
    PartitionListener partitionListener = listener.createPartitionListener();
    partitionListener.afterRegionCreate(pr);

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      // Pre-crash committed Lucene still holds stale x=v0.
      repo.update("x", payloadV0);
      repo.commitAndRefreshBlocking();
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      HybridKnnQueryContext pathACtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .exhaustiveFp32(true)
          .build();

      // 1. B1 promotes, hydrates partially replicated x=v1, and serves r_1(v1).
      partitionListener.afterPrimary(0);
      ResultSender<TopEntriesCollector> r1Sender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r1Sender);
      when(mockContext.getArguments()).thenReturn(pathACtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r1Captor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r1Sender).lastResult(r1Captor.capture());
      List<EntryScore<Object>> r1Hits = r1Captor.getValue().getEntries().getHits();
      assertThat(r1Hits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("x");
        assertThat(h.getScore()).isCloseTo(scoreV1, within(1e-4f));
      });
      // Confirm B2 still holds stale v0 and has never seen v1.
      assertThat(reB2X.getValueInVM(bucketB2)).isSameAs(payloadV0);

      // 2. Acknowledged overwrite w_2(x=v2) runs on B1: synchronously replicates v2 directly to B2
      // (B2 transitions v0 -> v2 without ever receiving v1!) and pins v2 in B1's Tier-0.
      b1ValueRef.set(payloadV2);
      VMVersionTag tagV2 = new VMVersionTag();
      tagV2.setEntryVersion(3);
      tagV2.setRegionVersion(3L);
      tagV2.setMemberID(memberB1);
      tagV2.setVersionTimeStamp(3_000L);
      reB2X.processVersionTag(bucketB2, tagV2, false, false, memberB2, memberB1, true);
      reB2X.setValue(bucketB2, payloadV2);

      EntryEventImpl b1OverwriteEvent = mock(EntryEventImpl.class);
      when(b1OverwriteEvent.getRegion()).thenReturn(pr);
      when(b1OverwriteEvent.getKey()).thenReturn("x");
      when(b1OverwriteEvent.getNewValue()).thenReturn(payloadV2);
      when(b1OverwriteEvent.getEventId()).thenReturn(new EventID(new byte[] {11}, 1L, 3L));
      listener.afterUpdate(b1OverwriteEvent);

      // 3. B1 crashes strictly BEFORE Lucene flushes; B2 promotes and serves r_2(v2) on Path A!
      partitionListener.afterSecondary(0);
      activeBucketRef.set(bucketB2);
      partitionListener.afterPrimary(0);

      ResultSender<TopEntriesCollector> r2PathASender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2PathASender);
      when(mockContext.getArguments()).thenReturn(pathACtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      ArgumentCaptor<TopEntriesCollector> r2PathACaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2PathASender).lastResult(r2PathACaptor.capture());
      List<EntryScore<Object>> r2PathAHits = r2PathACaptor.getValue().getEntries().getHits();
      assertThat(r2PathAHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("x");
        assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f));
      });

      // 4. Path B unsupported FuzzyQuery on B2 also observes x=v2 and drains Tier-0 cleanly to 0!
      ResultSender<TopEntriesCollector> r2PathBSender = mock(ResultSender.class);
      when(mockContext.getResultSender()).thenReturn(r2PathBSender);
      HybridKnnQueryContext fuzzyCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .exhaustiveFp32(true)
          .build();
      when(mockContext.getArguments()).thenReturn(fuzzyCtx);
      new DistributedHybridKnnFunction().execute(mockContext);
      assertThat(registry.getBuffer(REGION_PATH, INDEX_NAME, 0).getTotalSize()).isEqualTo(0);
      ArgumentCaptor<TopEntriesCollector> r2PathBCaptor =
          ArgumentCaptor.forClass(TopEntriesCollector.class);
      verify(r2PathBSender).lastResult(r2PathBCaptor.capture());
      List<EntryScore<Object>> r2PathBHits = r2PathBCaptor.getValue().getEntries().getHits();
      assertThat(r2PathBHits).singleElement().satisfies(h -> {
        assertThat(h.getKey()).isEqualTo("x");
        assertThat(h.getScore()).isCloseTo(scoreV2, within(1e-4f));
      });
    }
  }

  /**
   * Verifies Theorem 2(1) v32 (R1 M5 + R2 M2) shared reference FP32 scorer, injective
   * {@code keyTerm} / 1-live-document-per-key cardinality, and the shared canonical total key order
   * {@link CanonicalKeyOrder#compareCanonicalKeys} ({@code (k.getClass().getName(),
   * String.valueOf(k))}) across Tier-0, the Lucene base exhaustive FP32 scan, and the final merge:
   * <ol>
   * <li>(a) <b>Pre/post-flush score equivalence:</b> the same vectors are queried while resident
   * in Tier-0 (scored by {@code VectorSimilarityScorer.scoreBatch} in
   * {@code Tier0VectorDeltaBuffer.Snapshot.search}) and again after Path B flushes them to Lucene
   * (scored by {@code VectorSimilarityScorer.score} in
   * {@code IndexRepositoryImpl.executeQueryExhaustiveFp32}); for every {@code k in [1, 8]} the
   * ordered top-{@code k} keys AND the raw IEEE-754 bits ({@link Float#floatToRawIntBits}) of
   * every score are identical before flush (inline mask and oversample fallback), during the Path
   * B flush query, and after flush, and equal to a reference oracle computed with the exact same
   * {@code VectorSimilarityScorer.score} and {@code compareCanonicalKeys}.</li>
   * <li>(b) <b>Total tie-break across heterogeneous keys at the truncation boundary:</b>
   * {@code Integer(1)}, {@code Long(1L)}, and {@code String("1")} share one vector (identical
   * score and identical {@code String.valueOf}), as do {@code Integer(2)} and {@code String("2")},
   * spread across Tier-0 and Lucene with a higher-scoring masked key ({@code "0-masked"},
   * tombstoned in Tier-0) and a higher-scoring filter-excluded key; the boundary at every
   * {@code k} is resolved strictly as {@code Integer(1) < Long(1L) < "1"} and
   * {@code Integer(2) < "2"} in Tier-0 alone, across Tier-0/Lucene in the final merge, and in the
   * Lucene base heap alone after flush.</li>
   * <li><b>Injective {@code keyTerm} and cardinality:</b> after flush every live key (including
   * {@code Integer(1)} vs. {@code "1"}) has exactly one live Lucene document under distinct
   * {@code SerializerUtil.toKeyTerm} terms, and the documented out-of-domain String /
   * {@code Integer} byte collision is exhibited explicitly.</li>
   * </ol>
   */
  @Test
  @SuppressWarnings("unchecked")
  public void exhaustiveFp32TotalKeyOrderAndPrePostFlushScoreEquivalenceAgainstReferenceOracle()
      throws Exception {
    // --- Shared canonical key order unit properties ---------------------------------------------
    Object[] heterogeneous = new Object[] {1, 1L, "1", 2, "2", "k-a", "top", null};
    for (Object a : heterogeneous) {
      assertThat(CanonicalKeyOrder.compareCanonicalKeys(a, a)).isZero();
      for (Object b : heterogeneous) {
        int ab = CanonicalKeyOrder.compareCanonicalKeys(a, b);
        int ba = CanonicalKeyOrder.compareCanonicalKeys(b, a);
        assertThat(Integer.signum(ab)).isEqualTo(-Integer.signum(ba));
        if (a != b) {
          assertThat(ab).as("distinct keys %s vs %s must never collide", a, b).isNotZero();
        }
      }
    }
    assertThat(String.valueOf(Integer.valueOf(1))).isEqualTo(String.valueOf("1"));
    assertThat(CanonicalKeyOrder.compareCanonicalKeys(1, "1")).isNegative();
    assertThat(CanonicalKeyOrder.compareCanonicalKeys(1, 1L)).isNegative();
    assertThat(CanonicalKeyOrder.compareCanonicalKeys(1L, "1")).isNegative();
    assertThat(CanonicalKeyOrder.compareCanonicalKeys(2, "2")).isNegative();
    assertThat(CanonicalKeyOrder.compareCanonicalKeys(Integer.valueOf(1), Integer.valueOf(1)))
        .isZero();

    // --- Injective keyTerm over the supported domain + documented out-of-domain collision -------
    assertThat(SerializerUtil.toKeyTerm(1).bytes())
        .isNotEqualTo(SerializerUtil.toKeyTerm("1").bytes());
    assertThat(SerializerUtil.toKeyTerm(1).bytes())
        .isNotEqualTo(SerializerUtil.toKeyTerm(1L).bytes());
    assertThat(SerializerUtil.toKeyTerm(2).bytes())
        .isNotEqualTo(SerializerUtil.toKeyTerm("2").bytes());
    String outOfDomain = new String(new char[] {'9', (char) 0, (char) 0, (char) 0, (char) 1});
    assertThat(SerializerUtil.toKeyTerm(1).bytes())
        .isEqualTo(SerializerUtil.toKeyTerm(outOfDomain).bytes());

    // --- Vectors (non-unit, odd dimension to exercise the scalar tail of every kernel) ----------
    float[] queryVec = new float[] {1.0f, 0.25f, -0.5f, 0.125f, 0.75f};
    float[] vMasked = new float[] {2.0f, 0.5f, -1.0f, 0.25f, 1.5f}; // cos = 1 (highest)
    float[] vExcluded = new float[] {3.0f, 0.75f, -1.5f, 0.375f, 2.25f}; // cos = 1, filtered out
    float[] vTop = new float[] {0.9f, 0.3f, -0.4f, 0.1f, 0.8f};
    float[] vA = new float[] {0.7f, -0.2f, -0.6f, 0.4f, 0.3f};
    float[] vTie = new float[] {0.5f, 0.6f, -0.1f, 0.2f, 0.55f};
    float[] vLow = new float[] {-0.3f, 0.8f, 0.2f, 0.9f, 0.1f};

    // Shared reference scorer: scoreBatch is element-wise bit-identical to score for all metrics.
    float[][] allVecs = new float[][] {vMasked, vExcluded, vTop, vA, vTie, vLow};
    for (VectorSimilarityFunction sim : new VectorSimilarityFunction[] {
        VectorSimilarityFunction.COSINE, VectorSimilarityFunction.DOT_PRODUCT,
        VectorSimilarityFunction.EUCLIDEAN, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT}) {
      float[] batch = new float[allVecs.length];
      VectorSimilarityScorer.scoreBatch(queryVec, allVecs, allVecs.length, sim, batch);
      for (int i = 0; i < allVecs.length; i++) {
        assertThat(Float.floatToRawIntBits(batch[i])).as("%s vec %d", sim, i)
            .isEqualTo(
                Float.floatToRawIntBits(VectorSimilarityScorer.score(queryVec, allVecs[i], sim)));
      }
    }

    Map<Object, float[]> liveBooks = new LinkedHashMap<>();
    liveBooks.put("top", vTop);
    liveBooks.put("k-a", vA);
    liveBooks.put(1, vTie);
    liveBooks.put(1L, vTie);
    liveBooks.put("1", vTie);
    liveBooks.put(2, vLow);
    liveBooks.put("2", vLow);

    // Reference oracle: exact same VectorSimilarityScorer.score + compareCanonicalKeys.
    List<EntryScore<Object>> oracle = new ArrayList<>();
    for (Map.Entry<Object, float[]> e : liveBooks.entrySet()) {
      oracle.add(new EntryScore<>(e.getKey(),
          VectorSimilarityScorer.score(queryVec, e.getValue(), VectorSimilarityFunction.COSINE)));
    }
    oracle.sort((a, b) -> {
      int cmp = Float.compare(b.getScore(), a.getScore());
      return cmp != 0 ? cmp : CanonicalKeyOrder.compareCanonicalKeys(a.getKey(), b.getKey());
    });
    // Independent literal check of the oracle's heterogeneous tie runs.
    List<Object> oracleKeys = new ArrayList<>();
    for (EntryScore<Object> h : oracle) {
      oracleKeys.add(h.getKey());
    }
    int tieStart = oracleKeys.indexOf(1);
    assertThat(oracleKeys.subList(tieStart, tieStart + 3)).containsExactly(1, 1L, "1");
    int lowStart = oracleKeys.indexOf(2);
    assertThat(oracleKeys.subList(lowStart, lowStart + 2)).containsExactly(2, "2");
    float scoreMasked =
        VectorSimilarityScorer.score(queryVec, vMasked, VectorSimilarityFunction.COSINE);
    assertThat(scoreMasked).isGreaterThan(oracle.get(0).getScore());

    LuceneSerializer<Object[]> serializer = (idx, pair) -> {
      Document doc = new Document();
      doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
          VectorSimilarityFunction.COSINE));
      doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
      return Collections.singletonList(doc);
    };

    Tier0VectorRegistry registry = Tier0VectorRegistry.forCache(mockCache);
    Tier0VectorDeltaBuffer<Object> buffer = registry.getOrCreateBuffer(REGION_PATH, INDEX_NAME, 0);

    try (ByteBuffersDirectory dir = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
      IndexRepositoryImpl repo = new IndexRepositoryImpl(
          mockRegion, writer, serializer, mockStats, mockRegion, null, "lock", mockIndex);

      // Committed Lucene base: masked highest key, Long(1L) tie, Integer(2) low tie, and "k-a".
      repo.update("0-masked", new Object[] {vMasked, "books"});
      repo.update(1L, new Object[] {vTie, "books"});
      repo.commitAndRefreshBlocking();
      repo.update(2, new Object[] {vLow, "books"});
      repo.update("k-a", new Object[] {vA, "books"});
      repo.commitAndRefreshBlocking();

      // Tier-0: tombstone masking "0-masked", heterogeneous ties Integer(1) vs "1" (Tier-0 heap),
      // "2" tying Lucene Integer(2) (final merge), and a filter-excluded highest-score entry.
      buffer.destroy("0-masked");
      buffer.put("top", vTop, Map.of("category", "books"), new Object[] {vTop, "books"});
      buffer.put("1", vTie, Map.of("category", "books"), new Object[] {vTie, "books"});
      buffer.put(1, vTie, Map.of("category", "books"), new Object[] {vTie, "books"});
      buffer.put("2", vLow, Map.of("category", "books"), new Object[] {vLow, "books"});
      buffer.put("excluded", vExcluded, Map.of("category", "music"),
          new Object[] {vExcluded, "music"});

      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));

      List<List<EntryScore<Object>>> preFlush = new ArrayList<>();
      int savedMaxClauses = IndexSearcher.getMaxClauseCount();
      for (int k = 1; k <= 8; k++) {
        HybridKnnQueryContext ctx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, k)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .addMetadataFilter("category", "books")
            .exhaustiveFp32(true)
            .build();
        List<EntryScore<Object>> inline = executeContext(ctx);
        assertMatchesOracleBitwise(inline, oracle, k);
        preFlush.add(inline);

        // Same cut through the oversample fallback (k' = k + |T_mask|, post-hoc masking).
        IndexSearcher.setMaxClauseCount(2);
        try {
          List<EntryScore<Object>> oversample = executeContext(ctx);
          assertMatchesOracleBitwise(oversample, oracle, k);
        } finally {
          IndexSearcher.setMaxClauseCount(savedMaxClauses);
        }
      }
      assertThat(buffer.getTotalSize()).isGreaterThan(0);

      // Path B (unsupported FuzzyQuery) flushes every Tier-0 vector and tombstone into Lucene.
      HybridKnnQueryContext pathBCtx = HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 8)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .exhaustiveFp32(true)
          .build();
      assertMatchesOracleBitwise(executeContext(pathBCtx), oracle, 8);
      assertThat(buffer.getTotalSize()).isEqualTo(0);

      // 1-live-document-per-key after flush; Integer(1) and "1" are distinct live documents.
      Map<Object, Integer> liveDocsPerKey = new HashMap<>();
      try (DirectoryReader reader = DirectoryReader.open(dir)) {
        StoredFields sf = reader.storedFields();
        for (LeafReaderContext leaf : reader.leaves()) {
          Bits liveDocs = leaf.reader().getLiveDocs();
          for (int d = 0; d < leaf.reader().maxDoc(); d++) {
            if (liveDocs == null || liveDocs.get(d)) {
              liveDocsPerKey.merge(SerializerUtil.getKey(sf.document(leaf.docBase + d)), 1,
                  Integer::sum);
            }
          }
        }
      }
      Set<Object> expectedLuceneKeys = new HashSet<>(liveBooks.keySet());
      expectedLuceneKeys.add("excluded");
      assertThat(liveDocsPerKey.keySet()).containsExactlyInAnyOrderElementsOf(expectedLuceneKeys);
      assertThat(liveDocsPerKey.values()).containsOnly(1);

      // Post-flush: every vector now scored by the Lucene base exhaustive scan; identical output.
      for (int k = 1; k <= 8; k++) {
        HybridKnnQueryContext ctx = HybridKnnQueryContext
            .builder(INDEX_NAME, VECTOR_FIELD, queryVec, k)
            .similarityFunction(VectorSimilarityFunction.COSINE)
            .addMetadataFilter("category", "books")
            .exhaustiveFp32(true)
            .build();
        List<EntryScore<Object>> postFlush = executeContext(ctx);
        assertMatchesOracleBitwise(postFlush, oracle, k);
        List<EntryScore<Object>> before = preFlush.get(k - 1);
        assertThat(postFlush).hasSameSizeAs(before);
        for (int i = 0; i < postFlush.size(); i++) {
          assertThat(postFlush.get(i).getKey()).isEqualTo(before.get(i).getKey());
          assertThat(Float.floatToRawIntBits(postFlush.get(i).getScore()))
              .isEqualTo(Float.floatToRawIntBits(before.get(i).getScore()));
        }
      }
    }
  }

  @SuppressWarnings("unchecked")
  private List<EntryScore<Object>> executeContext(HybridKnnQueryContext ctx) {
    ResultSender<TopEntriesCollector> sender = mock(ResultSender.class);
    when(mockContext.getResultSender()).thenReturn(sender);
    when(mockContext.getArguments()).thenReturn(ctx);
    new DistributedHybridKnnFunction().execute(mockContext);
    ArgumentCaptor<TopEntriesCollector> captor = ArgumentCaptor.forClass(TopEntriesCollector.class);
    verify(sender).lastResult(captor.capture());
    return captor.getValue().getEntries().getHits();
  }

  private static void assertMatchesOracleBitwise(List<EntryScore<Object>> actual,
      List<EntryScore<Object>> oracle, int k) {
    List<EntryScore<Object>> expected = oracle.subList(0, Math.min(k, oracle.size()));
    assertThat(actual).as("k=%d size", k).hasSameSizeAs(expected);
    for (int i = 0; i < expected.size(); i++) {
      assertThat(actual.get(i).getKey()).as("k=%d rank %d key", k, i)
          .isEqualTo(expected.get(i).getKey());
      assertThat(Float.floatToRawIntBits(actual.get(i).getScore()))
          .as("k=%d rank %d key %s score bits", k, i, expected.get(i).getKey())
          .isEqualTo(Float.floatToRawIntBits(expected.get(i).getScore()));
    }
  }

  /**
   * Single-bucket two-replica ({@code B1}, {@code B2}) harness whose {@link BucketRegion} mocks
   * read live values and tombstones from mutable per-replica maps, so a schedule can model partial
   * replication, crash, redundancy-recovery transfer, and superseding writes over the full abstract
   * bucket state {@code M(t): K -> (V x Meta) U {bot}}.
   */
  private final class AbsenceHarness implements AutoCloseable {
    final Map<Object, Object[]> b1Live = new java.util.concurrent.ConcurrentHashMap<>();
    final Set<Object> b1Tombs = java.util.concurrent.ConcurrentHashMap.newKeySet();
    final Map<Object, Object[]> b2Live = new java.util.concurrent.ConcurrentHashMap<>();
    final Set<Object> b2Tombs = java.util.concurrent.ConcurrentHashMap.newKeySet();
    final BucketRegion bucketB1;
    final BucketRegion bucketB2;
    final java.util.concurrent.atomic.AtomicReference<BucketRegion> active =
        new java.util.concurrent.atomic.AtomicReference<>();
    final PartitionedRegion pr;
    final Tier0VectorBucketListener<String, Object[]> listener;
    final PartitionListener partitionListener;
    final ByteBuffersDirectory dir = new ByteBuffersDirectory();
    final IndexWriter writer;
    final IndexRepositoryImpl repo;
    private long nextSeq = 100L;

    AbsenceHarness(List<String> keys) throws IOException, BucketNotFoundException {
      BucketAdvisor advisor = mock(BucketAdvisor.class);
      when(advisor.isPrimary()).thenReturn(true);
      bucketB1 = replica(b1Live, b1Tombs, keys, advisor);
      bucketB2 = replica(b2Live, b2Tombs, keys, advisor);
      active.set(bucketB1);

      PartitionedRegionDataStore dataStore = mock(PartitionedRegionDataStore.class);
      when(dataStore.getLocalBucketById(0)).thenAnswer(inv -> active.get());
      pr = mock(PartitionedRegion.class);
      when(pr.getFullPath()).thenReturn(REGION_PATH);
      when(pr.getRegionService()).thenReturn(mockCache);
      when(pr.getDataStore()).thenReturn(dataStore);
      when(pr.isDestroyed()).thenReturn(false);
      KeyInfo keyInfo0 = mock(KeyInfo.class);
      when(keyInfo0.getBucketId()).thenReturn(0);
      when(pr.getKeyInfo(any(), any())).thenReturn(keyInfo0);

      when(mockContext.getDataSet()).thenReturn(pr);
      when(mockIndex.getRegionPath()).thenReturn(REGION_PATH);
      when(mockIndex.getName()).thenReturn(INDEX_NAME);
      when(mockRepoManager.getIndex()).thenReturn(mockIndex);

      listener = new Tier0VectorBucketListener<>(INDEX_NAME, pair -> (float[]) pair[0],
          pair -> Map.of("category", (String) pair[1]));
      partitionListener = listener.createPartitionListener();
      partitionListener.afterRegionCreate(pr);

      LuceneSerializer<Object[]> serializer = (idx, pair) -> {
        Document doc = new Document();
        doc.add(new KnnFloatVectorField(VECTOR_FIELD, (float[]) pair[0],
            VectorSimilarityFunction.COSINE));
        doc.add(new StringField("category", (String) pair[1], Field.Store.NO));
        return Collections.singletonList(doc);
      };
      writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()));
      repo = new IndexRepositoryImpl(
          bucketB1, writer, serializer, mockStats, bucketB1, null, "lock", mockIndex);
      when(mockRepoManager.getRepositoriesByBucket(eq(mockContext), eq(false)))
          .thenReturn(Map.of(0, repo));
    }

    private BucketRegion replica(Map<Object, Object[]> live, Set<Object> tombs, List<String> keys,
        BucketAdvisor advisor) {
      BucketRegion bucket = mock(BucketRegion.class);
      when(bucket.getId()).thenReturn(0);
      when(bucket.isDestroyed()).thenReturn(false);
      when(bucket.isEmpty()).thenReturn(false);
      when(bucket.getBucketAdvisor()).thenReturn(advisor);
      when(bucket.keySet()).thenAnswer(inv -> new HashSet<>(live.keySet()));
      List<RegionEntry> tombEntries = new ArrayList<>();
      for (String key : keys) {
        RegionEntry re = mock(RegionEntry.class);
        when(re.getKey()).thenReturn(key);
        when(re.isTombstone()).thenAnswer(inv -> tombs.contains(key));
        tombEntries.add(re);
        EntrySnapshot es = mock(EntrySnapshot.class);
        when(es.getRawValue(true)).thenAnswer(inv -> live.get(key));
        when(bucket.getRegionEntry(key)).thenReturn(re);
        when(bucket.getEntry(key)).thenAnswer(inv -> live.containsKey(key) ? es : null);
      }
      RegionMap regionMap = mock(RegionMap.class);
      when(regionMap.regionEntries()).thenAnswer(inv -> {
        List<RegionEntry> result = new ArrayList<>();
        for (RegionEntry re : tombEntries) {
          if (tombs.contains(re.getKey())) {
            result.add(re);
          }
        }
        return result;
      });
      when(bucket.getRegionMap()).thenReturn(regionMap);
      return bucket;
    }

    /** Promotes {@code bucket} (after demoting/crashing the current primary, if any). */
    void promote(BucketRegion bucket, boolean crashPrevious) {
      if (crashPrevious) {
        partitionListener.afterSecondary(0);
      }
      active.set(bucket);
      partitionListener.afterPrimary(0);
    }

    /** Acknowledged write on the current primary: Tier-0 listener callback for put/destroy. */
    @SuppressWarnings("unchecked")
    void listenerEvent(String key, Object[] newValue) {
      EntryEventImpl event = mock(EntryEventImpl.class);
      when(event.getRegion()).thenReturn(pr);
      when(event.getKey()).thenReturn(key);
      when(event.getNewValue()).thenReturn(newValue);
      when(event.getEventId()).thenReturn(new EventID(new byte[] {21}, 1L, nextSeq++));
      if (newValue == null) {
        listener.afterDestroy(event);
      } else {
        listener.afterCreate(event);
      }
    }

    List<EntryScore<Object>> queryPathA(float[] queryVec) {
      return executeContext(HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .addMetadataFilter("category", "books")
          .exhaustiveFp32(true)
          .build());
    }

    List<EntryScore<Object>> queryPathB(float[] queryVec) {
      return executeContext(HybridKnnQueryContext
          .builder(INDEX_NAME, VECTOR_FIELD, queryVec, 5)
          .similarityFunction(VectorSimilarityFunction.COSINE)
          .filterQuery("category:boks~1", "category")
          .exhaustiveFp32(true)
          .build());
    }

    @Override
    public void close() throws IOException {
      partitionListener.afterSecondary(0);
      writer.close();
      dir.close();
    }
  }

  private static void assertSingleHit(List<EntryScore<Object>> hits, Object key, float score) {
    assertThat(hits).singleElement().satisfies(h -> {
      assertThat(h.getKey()).isEqualTo(key);
      assertThat(Float.floatToRawIntBits(h.getScore()))
          .isEqualTo(Float.floatToRawIntBits(score));
    });
  }

  /**
   * Verifies Theorem 2(1) v32 (R1 M1 + R2 M1) Class G over the full abstract bucket state
   * {@code M(t): K -> (V x Meta) U {bot}}, where reads observe keys through absence (empty results,
   * tombstones) exactly as through presence, under BOTH negative-observation schedules:
   * <ol>
   * <li><b>(i) Partially replicated create {@code x}:</b> {@code w(x=v1)} reaches ONLY {@code B1};
   * {@code B1} promotes and {@code r_1} returns {@code x}; {@code B1} crashes.
   * <ul>
   * <li><b>Class L boundary:</b> {@code B2} promotes before {@code w} is transferred or superseded
   * and {@code r_2} returns empty ({@code M_B2(x) = bot}) on Path A and Path B.</li>
   * <li><b>Class G (transferred):</b> redundancy recovery transfers {@code x=v1} to {@code B2}
   * before {@code t_hyd(B2)}; {@code r_2} returns {@code x} with bit-identical score.</li>
   * <li><b>Class G (superseded):</b> an acknowledged destroy of {@code x} on {@code B1} (tombstone
   * replicated to {@code B2}, which never received {@code w}) supersedes {@code w}; {@code B1}
   * reads empty, then {@code B2} reads empty — history {@code w(x) -> r_1(x) -> d(x) ->
   * r_1'(bot) -> r_2(bot)}.</li>
   * </ul>
   * </li>
   * <li><b>(ii) Acknowledged {@code y} then partially replicated unacknowledged destroy:</b>
   * {@code y=v0} is acknowledged and flushed to Lucene; {@code d(y)} reaches ONLY {@code B1};
   * {@code B1} promotes and {@code r_1} returns empty (the Tier-0 tombstone masks Lucene's
   * {@code y}); {@code B1} crashes.
   * <ul>
   * <li><b>Class L boundary:</b> {@code B2} promotes before {@code d(y)} replicates and {@code y}
   * reappears in {@code r_2} with {@code v0}'s score.</li>
   * <li><b>Class G (transferred):</b> the tombstone replicates to {@code B2} before
   * {@code t_hyd(B2)}; {@code r_2} returns empty on Path A and Path B (which flushes the tombstone
   * and deletes Lucene's {@code y}).</li>
   * <li><b>Class G (superseded):</b> an acknowledged re-put {@code y=v2} on {@code B1} replicated
   * to
   * {@code B2} supersedes {@code d(y)}; {@code r_1'} and {@code r_2} both return {@code y=v2},
   * never {@code v0} — history {@code w(y=v0) -> d(y) -> r_1(bot) -> w(y=v2) -> r_1'(v2) ->
   * r_2(v2)}.</li>
   * </ul>
   * </li>
   * </ol>
   */
  @Test
  public void observationsThroughAbsencePartiallyReplicatedCreateAndDestroyShowClassLBoundaryAndClassGPreservation()
      throws Exception {
    float[] queryVec = new float[] {1.0f, 0.0f};
    float[] v0 = new float[] {0.30f, (float) Math.sqrt(1.0 - 0.09)};
    float[] v1 = new float[] {0.70f, (float) Math.sqrt(1.0 - 0.49)};
    float[] v2 = new float[] {0.99f, (float) Math.sqrt(1.0 - 0.99 * 0.99)};
    float scoreV0 = VectorSimilarityScorer.score(queryVec, v0, VectorSimilarityFunction.COSINE);
    float scoreV1 = VectorSimilarityScorer.score(queryVec, v1, VectorSimilarityFunction.COSINE);
    float scoreV2 = VectorSimilarityScorer.score(queryVec, v2, VectorSimilarityFunction.COSINE);
    Object[] payloadV0 = new Object[] {v0, "books"};
    Object[] payloadV1 = new Object[] {v1, "books"};
    Object[] payloadV2 = new Object[] {v2, "books"};
    List<String> keys = List.of("x", "y");

    // ---- Schedule (i): partially replicated create x (B1 only) ---------------------------------
    // (i)-L: Class L boundary — B2 promotes before x is transferred/superseded: r_2 is empty.
    try (AbsenceHarness h = new AbsenceHarness(keys)) {
      h.b1Live.put("x", payloadV1);
      h.promote(h.bucketB1, false);
      assertSingleHit(h.queryPathA(queryVec), "x", scoreV1);
      h.promote(h.bucketB2, true);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      assertThat(h.queryPathB(queryVec)).isEmpty();
    }
    Tier0VectorRegistry.removeCache(mockCache);

    // (i)-G transferred: redundancy recovery copies x=v1 to B2 strictly before t_hyd(B2).
    try (AbsenceHarness h = new AbsenceHarness(keys)) {
      h.b1Live.put("x", payloadV1);
      h.promote(h.bucketB1, false);
      assertSingleHit(h.queryPathA(queryVec), "x", scoreV1);
      h.b2Live.put("x", payloadV1);
      h.promote(h.bucketB2, true);
      assertSingleHit(h.queryPathA(queryVec), "x", scoreV1);
      assertSingleHit(h.queryPathB(queryVec), "x", scoreV1);
    }
    Tier0VectorRegistry.removeCache(mockCache);

    // (i)-G superseded: acknowledged destroy d(x) on B1 replicates its tombstone to B2.
    try (AbsenceHarness h = new AbsenceHarness(keys)) {
      h.b1Live.put("x", payloadV1);
      h.promote(h.bucketB1, false);
      assertSingleHit(h.queryPathA(queryVec), "x", scoreV1);
      h.b1Live.remove("x");
      h.b1Tombs.add("x");
      h.b2Tombs.add("x");
      h.listenerEvent("x", null);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      h.promote(h.bucketB2, true);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      assertThat(h.queryPathB(queryVec)).isEmpty();
    }
    Tier0VectorRegistry.removeCache(mockCache);

    // ---- Schedule (ii): acknowledged y=v0, then partially replicated unacked destroy (B1 only) --
    // (ii)-L: Class L boundary — B2 promotes before d(y) replicates: y reappears with v0.
    try (AbsenceHarness h = new AbsenceHarness(keys)) {
      h.repo.update("y", payloadV0);
      h.repo.commitAndRefreshBlocking();
      h.b1Tombs.add("y");
      h.b2Live.put("y", payloadV0);
      h.promote(h.bucketB1, false);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      h.promote(h.bucketB2, true);
      assertSingleHit(h.queryPathA(queryVec), "y", scoreV0);
      assertSingleHit(h.queryPathB(queryVec), "y", scoreV0);
    }
    Tier0VectorRegistry.removeCache(mockCache);

    // (ii)-G transferred: the tombstone for d(y) replicates to B2 strictly before t_hyd(B2).
    try (AbsenceHarness h = new AbsenceHarness(keys)) {
      h.repo.update("y", payloadV0);
      h.repo.commitAndRefreshBlocking();
      h.b1Tombs.add("y");
      h.b2Live.put("y", payloadV0);
      h.promote(h.bucketB1, false);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      h.b2Live.remove("y");
      h.b2Tombs.add("y");
      h.promote(h.bucketB2, true);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      assertThat(h.queryPathB(queryVec)).isEmpty();
      assertThat(h.repo.collectIndexedKeys()).doesNotContain("y");
    }
    Tier0VectorRegistry.removeCache(mockCache);

    // (ii)-G superseded: acknowledged re-put y=v2 on B1 replicates to B2 and supersedes d(y).
    try (AbsenceHarness h = new AbsenceHarness(keys)) {
      h.repo.update("y", payloadV0);
      h.repo.commitAndRefreshBlocking();
      h.b1Tombs.add("y");
      h.b2Live.put("y", payloadV0);
      h.promote(h.bucketB1, false);
      assertThat(h.queryPathA(queryVec)).isEmpty();
      h.b1Tombs.remove("y");
      h.b1Live.put("y", payloadV2);
      h.b2Live.put("y", payloadV2);
      h.listenerEvent("y", payloadV2);
      assertSingleHit(h.queryPathA(queryVec), "y", scoreV2);
      h.promote(h.bucketB2, true);
      assertSingleHit(h.queryPathA(queryVec), "y", scoreV2);
      assertSingleHit(h.queryPathB(queryVec), "y", scoreV2);
    }
  }

  @SuppressWarnings("unchecked")
  private List<EntryScore<Object>> executeHybridQuery(float[] query, int k, int rerankFactor) {
    ResultSender<TopEntriesCollector> localSender = mock(ResultSender.class);
    when(mockContext.getResultSender()).thenReturn(localSender);
    HybridKnnQueryContext ctx = HybridKnnQueryContext
        .builder(INDEX_NAME, VECTOR_FIELD, query, k)
        .similarityFunction(VectorSimilarityFunction.COSINE)
        .rerankOversampleFactor(rerankFactor)
        .build();
    when(mockContext.getArguments()).thenReturn(ctx);

    new DistributedHybridKnnFunction().execute(mockContext);

    ArgumentCaptor<TopEntriesCollector> captor = ArgumentCaptor.forClass(TopEntriesCollector.class);
    verify(localSender).lastResult(captor.capture());
    return captor.getValue().getEntries().getHits();
  }

  private static double recall(Set<String> groundTruth, List<EntryScore<Object>> hits) {
    int matched = 0;
    for (EntryScore<Object> h : hits) {
      if (groundTruth.contains(h.getKey())) {
        matched++;
      }
    }
    return (double) matched / groundTruth.size();
  }

  private static float[] randomUnitVector(Random rng, int dim) {
    float[] v = new float[dim];
    for (int i = 0; i < dim; i++) {
      v[i] = (float) rng.nextGaussian();
    }
    normalize(v);
    return v;
  }

  private static void normalize(float[] v) {
    double normSq = 0.0;
    for (float x : v) {
      normSq += (double) x * x;
    }
    float inv = (float) (1.0 / Math.sqrt(Math.max(normSq, 1e-12)));
    for (int i = 0; i < v.length; i++) {
      v[i] *= inv;
    }
  }
}
