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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.InvalidObjectException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.test.junit.categories.LuceneTest;

@Category({LuceneTest.class})
public class VectorIndexMetadataJUnitTest {

  @Test
  public void constructorPreservesVectorDefinition() {
    VectorIndexMetadata meta =
        new VectorIndexMetadata("embedding", 768, VectorSimilarityFunction.COSINE);

    assertThat(meta.getFieldName()).isEqualTo("embedding");
    assertThat(meta.getDimension()).isEqualTo(768);
    assertThat(meta.getSimilarityFunction()).isEqualTo(VectorSimilarityFunction.COSINE);
  }

  @Test
  public void rejectsInvalidFieldName() {
    assertThatThrownBy(
        () -> new VectorIndexMetadata(null, 128, VectorSimilarityFunction.COSINE))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("field name");

    assertThatThrownBy(
        () -> new VectorIndexMetadata("   ", 128, VectorSimilarityFunction.COSINE))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("field name");

    assertThatThrownBy(
        () -> new VectorIndexMetadata("_KEY", 128, VectorSimilarityFunction.COSINE))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("reserved");
  }

  @Test
  public void rejectsUnsupportedDimensions() {
    assertThatThrownBy(
        () -> new VectorIndexMetadata("vec", 0, VectorSimilarityFunction.EUCLIDEAN))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");

    assertThatThrownBy(
        () -> new VectorIndexMetadata("vec", -64, VectorSimilarityFunction.EUCLIDEAN))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");
  }

  @Test
  public void rejectsDimensionsAboveTheDefaultFormatLimit() {
    assertThatThrownBy(() -> new VectorIndexMetadata("vec",
        KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS + 1, VectorSimilarityFunction.COSINE))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");
  }

  @Test
  public void rejectsNullSimilarity() {
    assertThatThrownBy(() -> new VectorIndexMetadata("vec", 64, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("similarity");
  }

  @Test
  public void supportsJavaSerializationRoundTrip() throws Exception {
    VectorIndexMetadata original = new VectorIndexMetadata("embedding", 384,
        VectorSimilarityFunction.EUCLIDEAN);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(original);
    }

    VectorIndexMetadata restored;
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      restored = (VectorIndexMetadata) ois.readObject();
    }

    assertThat(restored).isEqualTo(original);
    assertThat(restored.hashCode()).isEqualTo(original.hashCode());
    assertThat(restored.toString()).isEqualTo(original.toString());
  }

  @Test
  public void supportsDataStreamSerializationRoundTrip() throws Exception {
    VectorIndexMetadata original = new VectorIndexMetadata("embedding", 768,
        VectorSimilarityFunction.COSINE);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (DataOutputStream dos = new DataOutputStream(baos)) {
      original.writeTo(dos);
    }

    VectorIndexMetadata restored;
    try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      restored = VectorIndexMetadata.readFrom(dis);
    }

    assertThat(restored).isEqualTo(original);
  }

  @Test
  public void javaSerializationPassesStrictGeodeStyleObjectInputFilterBlockingLuceneClasses()
      throws Exception {
    VectorIndexMetadata original = new VectorIndexMetadata("embedding", 128,
        VectorSimilarityFunction.DOT_PRODUCT);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(original);
    }

    ObjectInputFilter strictFilter = filterInfo -> {
      Class<?> clazz = filterInfo.serialClass();
      if (clazz == null) {
        return ObjectInputFilter.Status.UNDECIDED;
      }
      if (clazz.getName().startsWith("org.apache.lucene.")) {
        return ObjectInputFilter.Status.REJECTED;
      }
      if (clazz == VectorIndexMetadata.class || clazz == String.class) {
        return ObjectInputFilter.Status.ALLOWED;
      }
      return ObjectInputFilter.Status.REJECTED;
    };

    VectorIndexMetadata restored;
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      ois.setObjectInputFilter(strictFilter);
      restored = (VectorIndexMetadata) ois.readObject();
    }

    assertThat(restored).isEqualTo(original);
    assertThat(restored.getSimilarityFunction()).isEqualTo(VectorSimilarityFunction.DOT_PRODUCT);
  }

  @Test
  public void readObjectRejectsMalformedSerializedStreams() throws Exception {
    VectorIndexMetadata valid = new VectorIndexMetadata("embed", 937,
        VectorSimilarityFunction.COSINE);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(valid);
    }
    byte[] validBytes = baos.toByteArray();

    // 1. Corrupt dimension (937 -> -1)
    byte[] badDimBytes = replaceFirstInt(validBytes, 937, -1);
    assertThatThrownBy(() -> deserialize(badDimBytes))
        .isInstanceOf(InvalidObjectException.class)
        .hasMessageContaining("dimension");

    // 2. Corrupt similarityFunctionName ("COSINE" -> "BOGUS!")
    byte[] badSimBytes = replaceAscii(validBytes, "COSINE", "BOGUS!");
    assertThatThrownBy(() -> deserialize(badSimBytes))
        .isInstanceOf(InvalidObjectException.class)
        .hasMessageContaining("Unknown VectorSimilarityFunction");

    // 3. Corrupt fieldName ("embed" -> " ")
    byte[] badFieldBytes = replaceAscii(validBytes, "embed", "     ");
    assertThatThrownBy(() -> deserialize(badFieldBytes))
        .isInstanceOf(InvalidObjectException.class)
        .hasMessageContaining("field name");
  }

  private static VectorIndexMetadata deserialize(byte[] bytes) throws Exception {
    try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
      return (VectorIndexMetadata) ois.readObject();
    }
  }

  private static byte[] replaceFirstInt(byte[] src, int target, int replacement) {
    byte[] needle = ByteBuffer.allocate(4).putInt(target).array();
    byte[] repl = ByteBuffer.allocate(4).putInt(replacement).array();
    byte[] copy = src.clone();
    for (int i = 0; i <= copy.length - 4; i++) {
      if (copy[i] == needle[0] && copy[i + 1] == needle[1] && copy[i + 2] == needle[2]
          && copy[i + 3] == needle[3]) {
        System.arraycopy(repl, 0, copy, i, 4);
        return copy;
      }
    }
    throw new AssertionError("Int pattern not found in serialized bytes: " + target);
  }

  private static byte[] replaceAscii(byte[] src, String target, String replacement) {
    byte[] needle = target.getBytes(StandardCharsets.UTF_8);
    byte[] repl = replacement.getBytes(StandardCharsets.UTF_8);
    assertThat(repl.length).isEqualTo(needle.length);
    byte[] copy = src.clone();
    outer: for (int i = 0; i <= copy.length - needle.length; i++) {
      for (int j = 0; j < needle.length; j++) {
        if (copy[i + j] != needle[j]) {
          continue outer;
        }
      }
      System.arraycopy(repl, 0, copy, i, repl.length);
      return copy;
    }
    throw new AssertionError("ASCII pattern not found in serialized bytes: " + target);
  }
}
