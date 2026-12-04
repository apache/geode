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

import static org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil.KEY_FIELD;
import static org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil.NUMERIC_POINT_SUFFIX;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.Objects;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.index.VectorSimilarityFunction;

import org.apache.geode.DataSerializer;

/**
 * Immutable descriptor for a vector field configured on a {@link LuceneIndex}.
 *
 * @since Geode 2.1
 */
public final class VectorIndexMetadata implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String fieldName;
  private final int dimension;
  private final String similarityFunctionName;
  private transient volatile VectorSimilarityFunction similarityFunction;

  /**
   * Private no-arg constructor for serialization test harnesses (e.g.,
   * {@code AnalyzeLuceneSerializablesIntegrationTest}). Populates valid defaults so {@code
   * readObject} invariants remain strictly enforced.
   */
  @SuppressWarnings("unused")
  private VectorIndexMetadata() {
    this("default", 1, VectorSimilarityFunction.COSINE);
  }

  /**
   * Describes a float vector field.
   *
   * @param fieldName name of the vector field
   * @param dimension vector dimension supported by the default Lucene format
   * @param similarityFunction Lucene similarity function
   * @throws IllegalArgumentException if any parameter is invalid
   */
  public VectorIndexMetadata(String fieldName, int dimension,
      VectorSimilarityFunction similarityFunction) {
    validate(fieldName, dimension, similarityFunction);
    this.fieldName = fieldName;
    this.dimension = dimension;
    this.similarityFunction = similarityFunction;
    similarityFunctionName = similarityFunction.name();
  }

  private static void validate(String fieldName, int dimension,
      VectorSimilarityFunction similarityFunction) {
    if (fieldName == null || fieldName.trim().isEmpty()) {
      throw new IllegalArgumentException("Vector field name must not be null or empty");
    }
    if (KEY_FIELD.equals(fieldName)
        || (LuceneService.REGION_VALUE_FIELD + NUMERIC_POINT_SUFFIX).equals(fieldName)) {
      throw new IllegalArgumentException("Vector field name '" + fieldName + "' is reserved");
    }
    if (dimension < 1 || dimension > KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS) {
      throw new IllegalArgumentException(
          "Vector dimension must be between 1 and " + KnnVectorsFormat.DEFAULT_MAX_DIMENSIONS
              + ", got: " + dimension);
    }
    if (similarityFunction == null) {
      throw new IllegalArgumentException("Vector similarity function must not be null");
    }
  }

  public String getFieldName() {
    return fieldName;
  }

  public int getDimension() {
    return dimension;
  }

  public VectorSimilarityFunction getSimilarityFunction() {
    VectorSimilarityFunction cached = similarityFunction;
    if (cached == null && similarityFunctionName != null) {
      cached = VectorSimilarityFunction.valueOf(similarityFunctionName);
      similarityFunction = cached;
    }
    return cached;
  }

  /**
   * Serializes this descriptor to a Geode {@link DataOutput} stream.
   */
  public void writeTo(DataOutput out) throws IOException {
    DataSerializer.writeString(fieldName, out);
    out.writeInt(dimension);
    DataSerializer.writeString(getSimilarityFunction().name(), out);
  }

  /**
   * Deserializes a {@code VectorIndexMetadata} descriptor from a Geode {@link DataInput} stream.
   */
  public static VectorIndexMetadata readFrom(DataInput in) throws IOException {
    String fieldName = DataSerializer.readString(in);
    int dimension = in.readInt();
    String similarityName = DataSerializer.readString(in);
    VectorSimilarityFunction similarityFunction;
    try {
      similarityFunction = VectorSimilarityFunction.valueOf(similarityName);
    } catch (IllegalArgumentException | NullPointerException e) {
      throw new IOException("Unknown VectorSimilarityFunction: " + similarityName, e);
    }
    return new VectorIndexMetadata(fieldName, dimension, similarityFunction);
  }

  private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
    in.defaultReadObject();
    if (similarityFunctionName == null) {
      throw new InvalidObjectException("Vector similarity function must not be null");
    }
    VectorSimilarityFunction parsed;
    try {
      parsed = VectorSimilarityFunction.valueOf(similarityFunctionName);
    } catch (IllegalArgumentException e) {
      throw new InvalidObjectException(
          "Unknown VectorSimilarityFunction: " + similarityFunctionName);
    }
    try {
      validate(fieldName, dimension, parsed);
    } catch (IllegalArgumentException e) {
      throw new InvalidObjectException(e.getMessage());
    }
    this.similarityFunction = parsed;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof VectorIndexMetadata)) {
      return false;
    }
    VectorIndexMetadata that = (VectorIndexMetadata) o;
    return dimension == that.dimension
        && Objects.equals(fieldName, that.fieldName)
        && getSimilarityFunction() == that.getSimilarityFunction();
  }

  @Override
  public int hashCode() {
    return Objects.hash(fieldName, dimension, getSimilarityFunction());
  }

  @Override
  public String toString() {
    return "VectorIndexMetadata{"
        + "fieldName='" + fieldName + '\''
        + ", dimension=" + dimension
        + ", similarityFunction=" + getSimilarityFunction()
        + '}';
  }
}
