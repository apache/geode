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
package org.apache.geode.cache.lucene.internal;

import static org.apache.geode.cache.Region.SEPARATOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.mockito.ArgumentCaptor;

import org.apache.geode.CopyHelper;
import org.apache.geode.DataSerializer;
import org.apache.geode.cache.lucene.FlatFormatSerializer;
import org.apache.geode.cache.lucene.LuceneIndexFactory;
import org.apache.geode.cache.lucene.VectorIndexMetadata;
import org.apache.geode.distributed.internal.membership.InternalDistributedMember;
import org.apache.geode.internal.HeapDataOutputStream;
import org.apache.geode.internal.cache.GemFireCacheImpl;
import org.apache.geode.internal.serialization.KnownVersion;
import org.apache.geode.internal.serialization.VersionedDataInputStream;
import org.apache.geode.test.junit.categories.LuceneTest;

@Category({LuceneTest.class})
public class VectorIndexProfileAndFactoryJUnitTest {

  @Test
  public void factoryFluentAddVectorFieldPassesMetadataToService() {
    LuceneServiceImpl service = mock(LuceneServiceImpl.class);
    LuceneIndexFactory factory = new LuceneIndexFactoryImpl(service);

    factory
        .addField("category")
        .addVectorField("embedding", 128, VectorSimilarityFunction.COSINE)
        .addVectorField("dense", 64, VectorSimilarityFunction.EUCLIDEAN)
        .create("vecIndex", "documents");

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, VectorIndexMetadata>> vectorCaptor =
        ArgumentCaptor.forClass(Map.class);
    verify(service).createIndex(eq("vecIndex"), eq("documents"), any(), vectorCaptor.capture(),
        eq(null), eq(false));

    Map<String, VectorIndexMetadata> captured = vectorCaptor.getValue();
    assertThat(captured).containsKeys("embedding", "dense");
    assertThat(captured.get("embedding"))
        .isEqualTo(
            new VectorIndexMetadata("embedding", 128, VectorSimilarityFunction.COSINE));
    assertThat(captured.get("dense")).isEqualTo(
        new VectorIndexMetadata("dense", 64, VectorSimilarityFunction.EUCLIDEAN));
  }

  @Test
  public void factoryRejectsInvalidVectorFieldDimensionImmediately() {
    LuceneServiceImpl service = mock(LuceneServiceImpl.class);
    LuceneIndexFactory factory = new LuceneIndexFactoryImpl(service);

    assertThatThrownBy(
        () -> factory.addVectorField("embedding", 0, VectorSimilarityFunction.COSINE))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");

    assertThatThrownBy(
        () -> factory.addVectorField("embedding", -10, VectorSimilarityFunction.DOT_PRODUCT))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");
  }

  @Test
  public void serviceAllowsVectorOnlyIndexWithoutTextFields() throws Exception {
    LuceneServiceImpl service = new LuceneServiceImpl();
    GemFireCacheImpl cache = mock(GemFireCacheImpl.class);
    Field f = LuceneServiceImpl.class.getDeclaredField("cache");
    f.setAccessible(true);
    f.set(service, cache);

    service.createIndexFactory()
        .addVectorField("embedding", 128, VectorSimilarityFunction.COSINE)
        .create("vecOnlyIdx", "vectors");

    LuceneIndexCreationProfile profile = service.getDefinedIndex("vecOnlyIdx", "/vectors");
    assertThat(profile).isNotNull();
    assertThat(profile.getFieldNames()).isEmpty();
    assertThat(profile.getVectorFields()).containsKey("embedding");
    assertThat(profile.getVectorFields().get("embedding").getDimension()).isEqualTo(128);
  }

  @Test
  public void profileSerializationRoundTripPreservesVectorFields() throws Exception {
    Map<String, VectorIndexMetadata> vectors = new LinkedHashMap<>();
    vectors.put("embedding",
        new VectorIndexMetadata("embedding", 384, VectorSimilarityFunction.COSINE));
    vectors.put("aux",
        new VectorIndexMetadata("aux", 64, VectorSimilarityFunction.EUCLIDEAN));

    LuceneIndexCreationProfile profile = new LuceneIndexCreationProfile("idx", "/region",
        new String[] {"title"}, new StandardAnalyzer(), null, null, vectors);

    // CopyHelper deep copy
    LuceneIndexCreationProfile copy = CopyHelper.deepCopy(profile);
    assertThat(copy.getVectorFields()).isEqualTo(vectors);

    // Explicit Geode DataSerializer stream round-trip
    HeapDataOutputStream hdos = new HeapDataOutputStream(KnownVersion.CURRENT);
    DataSerializer.writeObject(profile, hdos);
    LuceneIndexCreationProfile restored =
        DataSerializer
            .readObject(new DataInputStream(new ByteArrayInputStream(hdos.toByteArray())));

    assertThat(restored.getIndexName()).isEqualTo("idx");
    assertThat(restored.getVectorFields()).isEqualTo(vectors);
  }

  @Test
  public void profileCompatibilityAcceptsIdenticalVectorDefinitions() {
    VectorIndexMetadata meta =
        new VectorIndexMetadata("embedding", 128, VectorSimilarityFunction.COSINE);
    LuceneIndexCreationProfile p1 = profileWithVector("idx", meta);
    LuceneIndexCreationProfile p2 = profileWithVector("idx", meta);

    assertThat(p1.checkCompatibility(SEPARATOR + "region", p2)).isNull();
  }

  @Test
  public void profileCompatibilityRejectsMismatchedDimensions() {
    LuceneIndexCreationProfile p1 = profileWithVector("idx",
        new VectorIndexMetadata("embedding", 128, VectorSimilarityFunction.COSINE));
    LuceneIndexCreationProfile p2 = profileWithVector("idx",
        new VectorIndexMetadata("embedding", 256, VectorSimilarityFunction.COSINE));

    String error = p1.checkCompatibility(SEPARATOR + "region", p2);
    assertThat(error)
        .isNotNull()
        .contains("dimension")
        .contains("128")
        .contains("256");
  }

  @Test
  public void profileCompatibilityRejectsMismatchedSimilarity() {
    LuceneIndexCreationProfile p1 = profileWithVector("idx",
        new VectorIndexMetadata("embedding", 128, VectorSimilarityFunction.COSINE));
    LuceneIndexCreationProfile p2 = profileWithVector("idx",
        new VectorIndexMetadata("embedding", 128, VectorSimilarityFunction.EUCLIDEAN));

    String error = p1.checkCompatibility(SEPARATOR + "region", p2);
    assertThat(error)
        .isNotNull()
        .contains("similarity")
        .contains("COSINE")
        .contains("EUCLIDEAN");
  }

  @Test
  public void profileCompatibilityRejectsMissingVectorFieldOnOneMember() {
    LuceneIndexCreationProfile withVector = profileWithVector("idx",
        new VectorIndexMetadata("embedding", 128, VectorSimilarityFunction.COSINE));
    LuceneIndexCreationProfile withoutVector = new LuceneIndexCreationProfile("idx", "/region",
        new String[] {"title"}, new StandardAnalyzer(), null, null);

    String error = withVector.checkCompatibility(SEPARATOR + "region", withoutVector);
    assertThat(error)
        .isNotNull()
        .contains("vector fields");
  }

  @Test
  public void factoryRejectsDuplicateVectorFieldAndTextVectorCollisions() {
    LuceneServiceImpl service = mock(LuceneServiceImpl.class);

    // Duplicate vector field name
    LuceneIndexFactory factory1 = new LuceneIndexFactoryImpl(service);
    factory1.addVectorField("emb", 64, VectorSimilarityFunction.COSINE);
    assertThatThrownBy(
        () -> factory1.addVectorField("emb", 128, VectorSimilarityFunction.EUCLIDEAN))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Duplicate vector field");

    // Text field followed by vector field with same name
    LuceneIndexFactory factory2 = new LuceneIndexFactoryImpl(service);
    factory2.addField("emb");
    assertThatThrownBy(
        () -> factory2.addVectorField("emb", 64, VectorSimilarityFunction.COSINE))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("both a text field and a vector field");

    // Vector field followed by text field with same name
    LuceneIndexFactory factory3 = new LuceneIndexFactoryImpl(service);
    factory3.addVectorField("emb", 64, VectorSimilarityFunction.COSINE);
    assertThatThrownBy(() -> factory3.addField("emb"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("both a text field and a vector field");
  }

  @Test
  public void conflictingSetFieldsLeavesPreviousTextFieldsIntact() {
    LuceneServiceImpl service = mock(LuceneServiceImpl.class);
    LuceneIndexFactory factory = new LuceneIndexFactoryImpl(service);
    factory.addField("original").addVectorField("embedding", 2, VectorSimilarityFunction.COSINE);

    assertThatThrownBy(() -> factory.setFields("new", "embedding"))
        .isInstanceOf(IllegalArgumentException.class);
    factory.create("index", "region");

    verify(service).createIndex(eq("index"), eq("region"),
        argThat(fields -> fields.keySet().equals(Collections.singleton("original"))),
        any(), eq(null), eq(false));
  }

  @Test
  public void pre14ProfileWithNullFieldNamesDoesNotThrowNpeInCheckCompatibility() throws Exception {
    HeapDataOutputStream hdos = new HeapDataOutputStream(KnownVersion.GEODE_1_3_0);
    DataSerializer.writeString("idx", hdos);
    DataSerializer.writeString("/region", hdos);
    DataSerializer.writeStringArray(null, hdos);
    DataSerializer.writeString("StandardAnalyzer", hdos);
    DataSerializer.writeHashMap(null, hdos);

    LuceneIndexCreationProfile legacyProfile = new LuceneIndexCreationProfile();
    legacyProfile.fromDataPre_GEODE_1_4_0_0(
        new DataInputStream(new ByteArrayInputStream(hdos.toByteArray())));

    assertThat(legacyProfile.getFieldNames()).isEmpty();
    assertThat(legacyProfile.getFieldAnalyzers()).isEmpty();

    LuceneIndexCreationProfile modernEmptyText = new LuceneIndexCreationProfile("idx", "/region",
        new String[0], new StandardAnalyzer(), null, null);
    assertThat(legacyProfile.checkCompatibility(SEPARATOR + "region", modernEmptyText)).isNull();
  }

  @Test
  public void wireFormatFollowsNegotiatedProtocolAndConsumesExactlyOneProfile() throws Exception {
    LuceneIndexCreationProfile profile = profileWithVector("idx",
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.COSINE));
    for (KnownVersion version : new KnownVersion[] {KnownVersion.GEODE_1_16_0,
        KnownVersion.GEODE_2_1_0}) {
      HeapDataOutputStream out = new HeapDataOutputStream(version);
      DataSerializer.writeObject(profile, out);
      out.writeInt(12345);
      try (VersionedDataInputStream in = new VersionedDataInputStream(
          new ByteArrayInputStream(out.toByteArray()), version)) {
        LuceneIndexCreationProfile restored = DataSerializer.readObject(in);
        assertThat(restored.getFieldNames()).containsExactly("title");
        assertThat(restored.getVectorFields())
            .isEqualTo(
                version.ordinal() == 160 ? Collections.emptyMap() : profile.getVectorFields());
        assertThat(in.readInt()).isEqualTo(12345);
        assertThat(in.read()).isEqualTo(-1);
      }
    }
  }

  @Test
  public void malformedWireDescriptorsAreRejectedWithoutPublishingPartialVectorFields()
      throws Exception {
    assertMalformed(-1, "vec", 1, "COSINE", "count");
    assertMalformed(2, "vec", 1, "COSINE", "Duplicate");
    assertMalformed(1, "vec", 0, "COSINE", "dimension");
    assertMalformed(1, "_KEY", 1, "COSINE", "reserved");
    assertMalformed(1, "vec", 1, null, "similarity");
    assertMalformed(1, "vec", 1, "unknown", "unknown");
  }

  private void assertMalformed(int count, String name, int dimension, String similarity,
      String diagnostic) throws Exception {
    LuceneIndexCreationProfile target = profileWithVector("idx",
        new VectorIndexMetadata("original", 1, VectorSimilarityFunction.EUCLIDEAN));
    HeapDataOutputStream out = new HeapDataOutputStream(KnownVersion.GEODE_2_1_0);
    target.toDataPre_GEODE_2_1_0_0(out);
    out.writeInt(count);
    for (int i = 0; i < count; i++) {
      DataSerializer.writeString(name, out);
      out.writeInt(dimension);
      DataSerializer.writeString(similarity, out);
    }
    assertThatThrownBy(() -> target.fromData(new DataInputStream(
        new ByteArrayInputStream(out.toByteArray()))))
            .isInstanceOf(IOException.class).hasMessageContaining(diagnostic);
    assertThat(target.getVectorFields()).containsOnlyKeys("original");
  }

  @Test
  public void onlyVectorProfilesRequireProtocol170() {
    InternalDistributedMember member = mock(InternalDistributedMember.class);
    when(member.getVersion()).thenReturn(KnownVersion.GEODE_1_16_0);
    LuceneIndexCreationProfile vector = profileWithVector("idx",
        new VectorIndexMetadata("v", 1, VectorSimilarityFunction.COSINE));
    assertThat(vector.checkMemberCompatibility("/region", member))
        .contains("'idx'", "'/region'", "requires Apache Geode 2.1", member.toString());
    assertThat(new LuceneIndexCreationProfile().checkMemberCompatibility("/region", member))
        .isNull();
    when(member.getVersion()).thenReturn(KnownVersion.GEODE_2_1_0);
    assertThat(vector.checkMemberCompatibility("/region", member)).isNull();
  }

  @Test
  public void factoryReusePreservesEarlierLexicalAndVectorDefinitions() {
    LuceneServiceImpl service = mock(LuceneServiceImpl.class);
    LuceneIndexFactory factory = new LuceneIndexFactoryImpl(service);
    factory.addField("title").create("text", "region");
    factory.addVectorField("v", 2, VectorSimilarityFunction.COSINE).create("mixed", "region");
    factory.setFields("other").addVectorField("newVector", 3, VectorSimilarityFunction.EUCLIDEAN);
    verify(service).createIndex(eq("text"), eq("region"),
        argThat(fields -> fields.keySet().equals(Collections.singleton("title"))), eq(null),
        eq(false));
    verify(service).createIndex(eq("mixed"), eq("region"),
        argThat(fields -> fields.keySet().equals(Collections.singleton("title"))),
        argThat(fields -> fields.keySet().equals(Collections.singleton("v"))), eq(null), eq(false));
  }

  @Test
  public void flatSerializerRejectsEmptyPathComponentsOnlyForFlatPaths() throws Exception {
    LuceneServiceImpl service = new LuceneServiceImpl();
    Field cache = LuceneServiceImpl.class.getDeclaredField("cache");
    cache.setAccessible(true);
    cache.set(service, mock(GemFireCacheImpl.class));
    for (String path : new String[] {".", ".a", "a.", "a..b"}) {
      LuceneIndexFactory factory = service.createIndexFactory()
          .addVectorField(path, 2, VectorSimilarityFunction.COSINE);
      assertThatThrownBy(() -> factory.setLuceneSerializer(new FlatFormatSerializer())
          .create(path, "region")).isInstanceOf(IllegalArgumentException.class)
              .hasMessageContaining("Empty path component");
      factory.setLuceneSerializer(null).create(path, "region");
      assertThat(service.getDefinedIndex(path, "/region").getVectorFields()).containsKey(path);
    }
  }

  @Test
  public void rollbackCannotRemoveAReplacementReservation() throws Exception {
    LuceneServiceImpl service = new LuceneServiceImpl();
    GemFireCacheImpl cache = mock(GemFireCacheImpl.class);
    Field cacheField = LuceneServiceImpl.class.getDeclaredField("cache");
    cacheField.setAccessible(true);
    cacheField.set(service, cache);
    AtomicBoolean first = new AtomicBoolean(true);
    doAnswer(call -> {
      if (first.getAndSet(false)) {
        service.destroyDefinedIndex("idx", "/region");
        service.createIndexFactory()
            .addVectorField("replacement", 1, VectorSimilarityFunction.COSINE)
            .create("idx", "/region");
        throw new IllegalStateException("failed to install the original listener");
      }
      return null;
    }).when(cache).addRegionListener(any());
    assertThatThrownBy(
        () -> service.createIndexFactory().addField("original").create("idx", "/region"))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("original listener");
    assertThat(service.getDefinedIndex("idx", "/region").getVectorFields())
        .containsOnlyKeys("replacement");
  }

  private LuceneIndexCreationProfile profileWithVector(String indexName,
      VectorIndexMetadata metadata) {
    return new LuceneIndexCreationProfile(indexName, "/region", new String[] {"title"},
        new StandardAnalyzer(), null, null,
        Collections.singletonMap(metadata.getFieldName(), metadata));
  }
}
