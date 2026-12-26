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
package org.apache.geode.cache.lucene.internal.repository.serializer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.cache.lucene.FlatFormatSerializer;
import org.apache.geode.cache.lucene.LuceneIndex;
import org.apache.geode.cache.lucene.LuceneSerializer;
import org.apache.geode.cache.lucene.LuceneService;
import org.apache.geode.cache.lucene.VectorIndexMetadata;
import org.apache.geode.pdx.PdxInstance;
import org.apache.geode.pdx.PdxSerializationException;
import org.apache.geode.test.junit.categories.LuceneTest;

@Category({LuceneTest.class})
public class VectorFieldMapperJUnitTest {

  private static class BaseDocumentPojo {
    @SuppressWarnings("unused")
    private final String title;
    @SuppressWarnings("unused")
    private final float[] embedding;

    BaseDocumentPojo(String title, float[] embedding) {
      this.title = title;
      this.embedding = embedding;
    }
  }

  private static class SubDocumentPojo extends BaseDocumentPojo {
    @SuppressWarnings("unused")
    private final List<Float> listEmbedding;
    @SuppressWarnings("unused")
    private final double[] doubleEmbedding;
    @SuppressWarnings("unused")
    private final Float[] boxedEmbedding;

    SubDocumentPojo(String title, float[] embedding, List<Float> listEmbedding,
        double[] doubleEmbedding, Float[] boxedEmbedding) {
      super(title, embedding);
      this.listEmbedding = listEmbedding;
      this.doubleEmbedding = doubleEmbedding;
      this.boxedEmbedding = boxedEmbedding;
    }
  }

  @Test
  public void extractsFloatArrayFromPdxInstanceWithoutCallingGetObject() {
    float[] vec = new float[] {0.5f, 0.5f, 0.5f, 0.5f};
    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField("embedding")).thenReturn(true);
    when(pdx.getField("embedding")).thenReturn(vec);

    VectorIndexMetadata metadata =
        new VectorIndexMetadata("embedding", 4, VectorSimilarityFunction.COSINE);
    Document doc = new Document();

    boolean added = VectorFieldMapper.addVectorField(doc, metadata, pdx);

    assertThat(added).isTrue();
    verify(pdx, never()).getObject();
    IndexableField field = doc.getField("embedding");
    assertThat(field).isInstanceOf(KnnFloatVectorField.class);
    KnnFloatVectorField knnField = (KnnFloatVectorField) field;
    assertThat(knnField.vectorValue()).isNotSameAs(vec);
    assertThat(knnField.vectorValue()).containsExactly(0.5f, 0.5f, 0.5f, 0.5f);
    assertThat(knnField.fieldType().vectorDimension()).isEqualTo(4);
    assertThat(knnField.fieldType().vectorSimilarityFunction())
        .isEqualTo(VectorSimilarityFunction.COSINE);
  }

  @Test
  public void extractsListOfFloatFromPdxInstanceWithoutCallingGetObject() {
    List<Float> vecList = Arrays.asList(1.0f, 2.0f, 3.0f);
    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField("embedding")).thenReturn(true);
    when(pdx.getField("embedding")).thenReturn(vecList);

    VectorIndexMetadata metadata =
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.EUCLIDEAN);
    Document doc = new Document();

    boolean added = VectorFieldMapper.addVectorField(doc, metadata, pdx);

    assertThat(added).isTrue();
    verify(pdx, never()).getObject();
    KnnFloatVectorField knnField = (KnnFloatVectorField) doc.getField("embedding");
    assertThat(knnField.vectorValue()).containsExactly(1.0f, 2.0f, 3.0f);
  }

  @Test
  public void extractsVectorsFromPojoHierarchyAndMultipleContainerTypes() {
    SubDocumentPojo pojo = new SubDocumentPojo("hello",
        new float[] {1.0f, 0.0f},
        Arrays.asList(0.0f, 1.0f),
        new double[] {0.6, 0.8},
        new Float[] {0.8f, 0.6f});

    VectorIndexMetadata inheritedMeta =
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.COSINE);
    VectorIndexMetadata listMeta =
        new VectorIndexMetadata("listEmbedding", 2, VectorSimilarityFunction.DOT_PRODUCT);
    VectorIndexMetadata doubleMeta =
        new VectorIndexMetadata("doubleEmbedding", 2, VectorSimilarityFunction.EUCLIDEAN);
    VectorIndexMetadata boxedMeta =
        new VectorIndexMetadata("boxedEmbedding", 2, VectorSimilarityFunction.COSINE);

    Document doc = new Document();
    int added = VectorFieldMapper.addVectorFields(doc,
        Arrays.asList(inheritedMeta, listMeta, doubleMeta, boxedMeta), pojo);

    assertThat(added).isEqualTo(4);
    assertThat(((KnnFloatVectorField) doc.getField("embedding")).vectorValue())
        .containsExactly(1.0f, 0.0f);
    assertThat(((KnnFloatVectorField) doc.getField("listEmbedding")).vectorValue())
        .containsExactly(0.0f, 1.0f);
    assertThat(((KnnFloatVectorField) doc.getField("doubleEmbedding")).vectorValue())
        .containsExactly(0.6f, 0.8f);
    assertThat(((KnnFloatVectorField) doc.getField("boxedEmbedding")).vectorValue())
        .containsExactly(0.8f, 0.6f);
  }

  @Test
  public void extractsDirectRegionValueVector() {
    float[] vec = new float[] {0.25f, 0.5f, 0.75f};
    VectorIndexMetadata meta = new VectorIndexMetadata(LuceneService.REGION_VALUE_FIELD, 3,
        VectorSimilarityFunction.EUCLIDEAN);

    Document doc = new Document();
    assertThat(VectorFieldMapper.addVectorField(doc, meta, vec)).isTrue();
    assertThat(((KnnFloatVectorField) doc.getField(LuceneService.REGION_VALUE_FIELD)).vectorValue())
        .containsExactly(0.25f, 0.5f, 0.75f);
  }

  @Test
  public void skipsMissingOrNullVectorFieldsCleanly() {
    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField("missing")).thenReturn(false);
    when(pdx.hasField("nullVec")).thenReturn(true);
    when(pdx.getField("nullVec")).thenReturn(null);

    Document doc = new Document();
    assertThat(VectorFieldMapper.addVectorField(doc,
        new VectorIndexMetadata("missing", 3, VectorSimilarityFunction.COSINE), pdx))
            .isFalse();
    assertThat(VectorFieldMapper.addVectorField(doc,
        new VectorIndexMetadata("nullVec", 3, VectorSimilarityFunction.COSINE), pdx))
            .isFalse();
    assertThat(doc.getFields()).isEmpty();
    verify(pdx, never()).getObject();
  }

  @Test
  public void rejectsDimensionMismatch() {
    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField("embedding")).thenReturn(true);
    when(pdx.getField("embedding")).thenReturn(new float[] {1.0f, 2.0f});

    VectorIndexMetadata metadata =
        new VectorIndexMetadata("embedding", 4, VectorSimilarityFunction.EUCLIDEAN);

    Document doc = new Document();
    assertThat(VectorFieldMapper.addVectorField(doc, metadata, pdx)).isFalse();
    verify(pdx, never()).getObject();
  }

  @Test
  public void rejectsNaNAndInfiniteValues() {
    VectorIndexMetadata metadata =
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.EUCLIDEAN);

    BaseDocumentPojo nanPojo =
        new BaseDocumentPojo("bad", new float[] {1.0f, Float.NaN, 2.0f});
    BaseDocumentPojo infPojo =
        new BaseDocumentPojo("bad", new float[] {1.0f, Float.POSITIVE_INFINITY, 2.0f});

    Document doc = new Document();
    assertThat(VectorFieldMapper.addVectorField(doc, metadata, nanPojo)).isFalse();

    assertThat(VectorFieldMapper.addVectorField(doc, metadata, infPojo)).isFalse();
  }

  @Test
  public void rejectsZeroVectorForCosineButAllowsForEuclidean() {
    BaseDocumentPojo zeroPojo = new BaseDocumentPojo("zero", new float[] {0.0f, 0.0f, 0.0f});

    VectorIndexMetadata cosineMeta =
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.COSINE);
    Document doc = new Document();
    assertThat(VectorFieldMapper.addVectorField(doc, cosineMeta, zeroPojo)).isFalse();

    VectorIndexMetadata euclideanMeta =
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.EUCLIDEAN);
    assertThat(VectorFieldMapper.addVectorField(doc, euclideanMeta, zeroPojo)).isTrue();
    assertThat(((KnnFloatVectorField) doc.getField("embedding")).vectorValue())
        .containsExactly(0.0f, 0.0f, 0.0f);
  }

  @Test
  public void rejectsUnsupportedFieldTypeAndNullListElement() {
    VectorIndexMetadata metadata =
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.EUCLIDEAN);

    PdxInstance stringPdx = mock(PdxInstance.class);
    when(stringPdx.hasField("embedding")).thenReturn(true);
    when(stringPdx.getField("embedding")).thenReturn("not-a-vector");

    Document doc = new Document();
    assertThat(VectorFieldMapper.addVectorField(doc, metadata, stringPdx)).isFalse();

    PdxInstance nullElemPdx = mock(PdxInstance.class);
    when(nullElemPdx.hasField("embedding")).thenReturn(true);
    when(nullElemPdx.getField("embedding")).thenReturn(Arrays.asList(1.0f, null));

    assertThat(VectorFieldMapper.addVectorField(doc, metadata, nullElemPdx)).isFalse();
  }

  @Test
  public void heterogeneousSerializerHandlesMixedTextAndVectorFieldsForPojoAndPdx() {
    LuceneIndex index = mock(LuceneIndex.class);
    when(index.getFieldNames()).thenReturn(new String[] {"title"});
    Map<String, VectorIndexMetadata> vectorFields = new LinkedHashMap<>();
    vectorFields.put("embedding",
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.COSINE));
    when(index.getVectorFields()).thenReturn(vectorFields);

    HeterogeneousLuceneSerializer serializer = new HeterogeneousLuceneSerializer();

    // POJO path
    BaseDocumentPojo pojo = new BaseDocumentPojo("geode vector", new float[] {1.0f, 0.0f, 0.0f});
    Collection<Document> pojoDocs = serializer.toDocuments(index, pojo);
    assertThat(pojoDocs).hasSize(1);
    Document pojoDoc = pojoDocs.iterator().next();
    assertThat(pojoDoc.getField("title").stringValue()).isEqualTo("geode vector");
    assertThat(((KnnFloatVectorField) pojoDoc.getField("embedding")).vectorValue())
        .containsExactly(1.0f, 0.0f, 0.0f);

    // The PdxInstance path reads the field without deserializing the domain object.
    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField("title")).thenReturn(true);
    when(pdx.getField("title")).thenReturn("pdx vector");
    when(pdx.hasField("embedding")).thenReturn(true);
    when(pdx.getField("embedding")).thenReturn(Arrays.asList(0.0f, 1.0f, 0.0f));

    Collection<Document> pdxDocs = serializer.toDocuments(index, pdx);
    assertThat(pdxDocs).hasSize(1);
    Document pdxDoc = pdxDocs.iterator().next();
    assertThat(pdxDoc.getField("title").stringValue()).isEqualTo("pdx vector");
    assertThat(((KnnFloatVectorField) pdxDoc.getField("embedding")).vectorValue())
        .containsExactly(0.0f, 1.0f, 0.0f);
    verify(pdx, never()).getObject();
  }

  @Test
  public void heterogeneousSerializerHandlesVectorOnlyIndex() {
    LuceneIndex index = mock(LuceneIndex.class);
    when(index.getFieldNames()).thenReturn(new String[0]);
    when(index.getVectorFields()).thenReturn(Collections.singletonMap("embedding",
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.EUCLIDEAN)));

    HeterogeneousLuceneSerializer serializer = new HeterogeneousLuceneSerializer();
    BaseDocumentPojo pojo = new BaseDocumentPojo("ignored", new float[] {3.0f, 4.0f});
    Document doc = serializer.toDocuments(index, pojo).iterator().next();

    assertThat(doc.getField("title")).isNull();
    assertThat(((KnnFloatVectorField) doc.getField("embedding")).vectorValue())
        .containsExactly(3.0f, 4.0f);
  }

  @Test
  public void defensiveCopyPreventsPostMutationCorruptionAndRejectsSubnormalCosineVectors() {
    VectorIndexMetadata meta =
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.COSINE);

    float[] source = new float[] {0.6f, 0.8f};
    Document rawDocument = new Document();
    assertThat(VectorFieldMapper.addVectorFieldFromRawValue(rawDocument, meta, source)).isTrue();
    Document doc = new Document();
    BaseDocumentPojo pojo = new BaseDocumentPojo("doc", source);
    VectorFieldMapper.addVectorField(doc, meta, pojo);

    // Mutate source array after creation
    source[0] = -999.0f;
    source[1] = -999.0f;

    assertThat(((KnnFloatVectorField) rawDocument.getField("embedding")).vectorValue())
        .containsExactly(0.6f, 0.8f);
    assertThat(((KnnFloatVectorField) doc.getField("embedding")).vectorValue())
        .containsExactly(0.6f, 0.8f);

    // Float32 underflowing subnormal vector under COSINE must be rejected
    float[] subnormal = new float[] {1e-25f, 1e-25f};
    assertThat(VectorFieldMapper.addVectorFieldFromRawValue(new Document(), meta, subnormal))
        .isFalse();

    // Float32 overflowing vector under COSINE must also be rejected
    float[] huge = new float[] {1e25f, 1e25f};
    assertThat(VectorFieldMapper.addVectorFieldFromRawValue(new Document(), meta, huge)).isFalse();
  }

  @Test
  public void rejectsFloatPartialSumAndPairwiseDistanceOverflow() {
    float[] large = new float[64];
    // Scalar accumulation rounds the smaller terms away. A partial sum in another lane can
    // still overflow when combined with the large component.
    large[0] = Math.nextDown((float) Math.sqrt(Float.MAX_VALUE));
    Arrays.fill(large, 1, large.length, 2e15f);
    float scalar = 0;
    float tail = 0;
    for (float component : large) {
      scalar += component * component;
    }
    for (int i = 1; i < large.length; i++) {
      tail += large[i] * large[i];
    }
    assertThat(Float.isFinite(scalar)).isTrue();
    assertThat(Float.isInfinite(large[0] * large[0] + tail)).isTrue();
    for (VectorSimilarityFunction similarity : VectorSimilarityFunction.values()) {
      assertThat(VectorFieldMapper.addVectorFieldFromRawValue(new Document(),
          new VectorIndexMetadata("v", 64, similarity), large)).isFalse();
    }
    VectorIndexMetadata euclidean =
        new VectorIndexMetadata("v", 1, VectorSimilarityFunction.EUCLIDEAN);
    for (float value : new float[] {1e19f, -1e19f}) {
      assertThat(VectorFieldMapper.addVectorFieldFromRawValue(new Document(), euclidean,
          new float[] {value})).isFalse();
    }
  }

  @Test
  public void dotProductRequiresUnitLengthAndConvertsSequentialListsInOnePass() {
    VectorIndexMetadata dot = new VectorIndexMetadata("v", 2, VectorSimilarityFunction.DOT_PRODUCT);
    LinkedList<Float> list = new LinkedList<Float>(Arrays.asList(0.6f, 0.8f)) {
      @Override
      public Float get(int index) {
        throw new AssertionError("indexed access on a sequential list");
      }
    };
    assertThat(VectorFieldMapper.addVectorFieldFromRawValue(new Document(), dot, list)).isTrue();
    assertThat(
        VectorFieldMapper.addVectorFieldFromRawValue(new Document(), dot, new float[] {2, 0}))
            .isFalse();
    assertThat(VectorFieldMapper.addVectorFieldFromRawValue(new Document(),
        new VectorIndexMetadata("v", 2, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT),
        new float[2])).isTrue();
  }

  @Test
  public void regionValueSentinelTakesPrecedenceOverPdxAndPojoFields() {
    VectorIndexMetadata metadata = new VectorIndexMetadata(LuceneService.REGION_VALUE_FIELD,
        2, VectorSimilarityFunction.COSINE);
    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField(LuceneService.REGION_VALUE_FIELD)).thenReturn(true);
    when(pdx.getField(LuceneService.REGION_VALUE_FIELD)).thenReturn(new float[] {1, 0});
    Object pojo = new Object() {
      final float[] __REGION_VALUE_FIELD = {1, 0};
    };
    assertThat(VectorFieldMapper.addVectorField(new Document(), metadata, pdx)).isFalse();
    assertThat(VectorFieldMapper.addVectorField(new Document(), metadata, pojo)).isFalse();
    verify(pdx, never()).getField(LuceneService.REGION_VALUE_FIELD);
  }

  @Test
  public void reflectionKeepsWholeListVectorWhenLexicalSizeIsInAClosedModule() {
    LuceneIndex index = mock(LuceneIndex.class);
    when(index.getFieldNames()).thenReturn(new String[] {"size"});
    String name = LuceneService.REGION_VALUE_FIELD;
    when(index.getVectorFields()).thenReturn(Collections.singletonMap(name,
        new VectorIndexMetadata(name, 2, VectorSimilarityFunction.COSINE)));
    Document doc = new HeterogeneousLuceneSerializer()
        .toDocuments(index, new ArrayList<>(Arrays.asList(1, 0))).iterator().next();
    assertThat(doc.getField(name)).isInstanceOf(KnnFloatVectorField.class);
  }

  @Test
  public void unreadablePdxFieldDoesNotDiscardSiblingVectorsOrText() {
    PdxInstance value = mock(PdxInstance.class);
    when(value.hasField("bad")).thenReturn(true);
    when(value.getField("bad")).thenThrow(new PdxSerializationException("unreadable"));
    when(value.hasField("ok")).thenReturn(true);
    when(value.getField("ok")).thenReturn(new float[] {1, 0});
    when(value.hasField("title")).thenReturn(true);
    when(value.getField("title")).thenReturn("updated");
    LuceneIndex index = mock(LuceneIndex.class);
    when(index.getFieldNames()).thenReturn(new String[] {"title"});
    Map<String, VectorIndexMetadata> fields = new LinkedHashMap<>();
    for (String name : new String[] {"bad", "bad.nested", "ok"}) {
      fields.put(name, new VectorIndexMetadata(name, 2, VectorSimilarityFunction.COSINE));
    }
    when(index.getVectorFields()).thenReturn(fields);
    for (LuceneSerializer serializer : Arrays.asList(new HeterogeneousLuceneSerializer(),
        new FlatFormatSerializer())) {
      Collection<Document> docs = serializer.toDocuments(index, value);
      Document doc = docs.iterator().next();
      assertThat(doc.getField("ok")).isNotNull();
      assertThat(doc.getField("title").stringValue()).isEqualTo("updated");
      assertThat(doc.getField("bad")).isNull();
      assertThat(doc.getField("bad.nested")).isNull();
    }
  }

  private static class ConcurrentFreshPojo {
    @SuppressWarnings("unused")
    private final float[] vecA;
    @SuppressWarnings("unused")
    private final float[] vecB;
    @SuppressWarnings("unused")
    private final float[] vecC;

    ConcurrentFreshPojo(float[] vecA, float[] vecB, float[] vecC) {
      this.vecA = vecA;
      this.vecB = vecB;
      this.vecC = vecC;
    }
  }

  @Test
  public void concurrentFieldCacheInitializationAcrossThreadsIsRaceFree() throws Exception {
    int threads = 16;
    CyclicBarrier barrier = new CyclicBarrier(threads);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    VectorIndexMetadata metaA =
        new VectorIndexMetadata("vecA", 2, VectorSimilarityFunction.EUCLIDEAN);
    VectorIndexMetadata metaB =
        new VectorIndexMetadata("vecB", 2, VectorSimilarityFunction.EUCLIDEAN);
    VectorIndexMetadata metaC =
        new VectorIndexMetadata("vecC", 2, VectorSimilarityFunction.EUCLIDEAN);

    try {
      List<Future<float[]>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final int idx = t;
        futures.add(pool.submit(() -> {
          ConcurrentFreshPojo pojo = new ConcurrentFreshPojo(
              new float[] {idx, 1.0f}, new float[] {idx, 2.0f}, new float[] {idx, 3.0f});
          barrier.await(5, TimeUnit.SECONDS);
          float[] a = indexedVector(pojo, metaA);
          float[] b = indexedVector(pojo, metaB);
          float[] c = indexedVector(pojo, metaC);
          return new float[] {a[0], b[1], c[1]};
        }));
      }
      for (int t = 0; t < threads; t++) {
        assertThat(futures.get(t).get(10, TimeUnit.SECONDS)).containsExactly((float) t, 2.0f, 3.0f);
      }
    } finally {
      pool.shutdownNow();
    }
  }

  private static float[] indexedVector(Object value, VectorIndexMetadata metadata) {
    Document document = new Document();
    assertThat(VectorFieldMapper.addVectorField(document, metadata, value)).isTrue();
    return ((KnnFloatVectorField) document.getField(metadata.getFieldName())).vectorValue();
  }

  private static class NestedWrapperPojo {
    @SuppressWarnings("unused")
    private final String label;
    @SuppressWarnings("unused")
    private final BaseDocumentPojo nested;

    NestedWrapperPojo(String label, BaseDocumentPojo nested) {
      this.label = label;
      this.nested = nested;
    }
  }

  @Test
  public void flatFormatSerializerEmitsKnnVectorsForPureAndHybridPojoAndPdx() {
    FlatFormatSerializer serializer = new FlatFormatSerializer();

    // 1. Pure-vector index with null fieldNames (POJO)
    LuceneIndex pureVecIndex = mock(LuceneIndex.class);
    when(pureVecIndex.getFieldNames()).thenReturn(null);
    when(pureVecIndex.getVectorFields()).thenReturn(Collections.singletonMap("embedding",
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.COSINE)));

    BaseDocumentPojo pojo = new BaseDocumentPojo("title", new float[] {1.0f, 0.0f, 0.0f});
    Document pureDoc = serializer.toDocuments(pureVecIndex, pojo).iterator().next();
    assertThat(pureDoc.getFields()).hasSize(1);
    assertThat(pureDoc.getField("embedding")).isInstanceOf(KnnFloatVectorField.class);
    assertThat(((KnnFloatVectorField) pureDoc.getField("embedding")).vectorValue())
        .containsExactly(1.0f, 0.0f, 0.0f);

    // 2. Hybrid text + nested vector index (POJO)
    LuceneIndex hybridPojoIndex = mock(LuceneIndex.class);
    when(hybridPojoIndex.getFieldNames()).thenReturn(new String[] {"label", "nested.embedding"});
    when(hybridPojoIndex.getVectorFields()).thenReturn(Collections.singletonMap("nested.embedding",
        new VectorIndexMetadata("nested.embedding", 3, VectorSimilarityFunction.EUCLIDEAN)));

    NestedWrapperPojo wrapper = new NestedWrapperPojo("news", pojo);
    Document hybridPojoDoc = serializer.toDocuments(hybridPojoIndex, wrapper).iterator().next();
    assertThat(hybridPojoDoc.getField("label").stringValue()).isEqualTo("news");
    assertThat(hybridPojoDoc.getField("nested.embedding")).isInstanceOf(KnnFloatVectorField.class);
    assertThat(hybridPojoDoc.getField("nested.embedding_point")).isNull();

    // 3. Mixed text and vector index using a PdxInstance.
    LuceneIndex hybridPdxIndex = mock(LuceneIndex.class);
    when(hybridPdxIndex.getFieldNames()).thenReturn(new String[] {"title", "embedding"});
    when(hybridPdxIndex.getVectorFields()).thenReturn(Collections.singletonMap("embedding",
        new VectorIndexMetadata("embedding", 3, VectorSimilarityFunction.COSINE)));

    PdxInstance pdx = mock(PdxInstance.class);
    when(pdx.hasField("title")).thenReturn(true);
    when(pdx.getField("title")).thenReturn("pdx-flat");
    when(pdx.hasField("embedding")).thenReturn(true);
    when(pdx.getField("embedding")).thenReturn(new float[] {0.0f, 1.0f, 0.0f});

    Document hybridPdxDoc = serializer.toDocuments(hybridPdxIndex, pdx).iterator().next();
    assertThat(hybridPdxDoc.getField("title").stringValue()).isEqualTo("pdx-flat");
    assertThat(hybridPdxDoc.getField("embedding")).isInstanceOf(KnnFloatVectorField.class);
    assertThat(hybridPdxDoc.getField("embedding_point")).isNull();
    verify(pdx, never()).getObject();
  }
}
