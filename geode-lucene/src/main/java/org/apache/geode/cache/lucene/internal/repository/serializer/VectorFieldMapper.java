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

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.util.VectorUtil;

import org.apache.geode.cache.lucene.LuceneService;
import org.apache.geode.cache.lucene.VectorIndexMetadata;
import org.apache.geode.logging.internal.log4j.api.LogService;
import org.apache.geode.pdx.PdxInstance;
import org.apache.geode.pdx.PdxSerializationException;

/**
 * Maps vector fields from POJOs and {@link PdxInstance} values to Lucene 9.12
 * {@link KnnFloatVectorField} instances.
 *
 * <p>
 * For {@link PdxInstance} values, vectors are extracted directly via
 * {@link PdxInstance#getField(String)} without invoking {@link PdxInstance#getObject()}, avoiding
 * full domain-object deserialization.
 */
public final class VectorFieldMapper {

  private static final Field MISSING_FIELD_SENTINEL;

  private static final Logger logger = LogService.getLogger();

  static {
    try {
      MISSING_FIELD_SENTINEL = VectorFieldMapper.class.getDeclaredField("MISSING_FIELD_SENTINEL");
    } catch (NoSuchFieldException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * Thread-safe, GC-safe cache mapping POJO classes to their resolved declared fields by field
   * name.
   */
  private static final ClassValue<ConcurrentHashMap<String, Field>> FIELD_CACHE =
      new ClassValue<ConcurrentHashMap<String, Field>>() {
        @Override
        protected ConcurrentHashMap<String, Field> computeValue(Class<?> type) {
          return new ConcurrentHashMap<>();
        }
      };

  private VectorFieldMapper() {}

  /**
   * Adds an optional vector field. Invalid vector values are omitted so the caller can replace
   * the previous Lucene document and keep its other fields current.
   */
  public static boolean addVectorField(Document doc, VectorIndexMetadata metadata, Object value) {
    Object rawValue;
    try {
      rawValue = value == null ? null : readRawFieldValue(value, metadata.getFieldName());
    } catch (IllegalArgumentException | PdxSerializationException e) {
      logger.warn("Omitting unreadable Lucene vector field '{}': {}", metadata.getFieldName(),
          e.getMessage());
      return false;
    }
    return addVectorFieldFromRawValue(doc, metadata, rawValue);
  }

  /**
   * Extracts all configured vector fields from {@code value} and adds them to {@code doc}.
   *
   * @param doc target Lucene document
   * @param vectorFields collection of vector field metadata descriptors
   * @param value region value (POJO or {@link PdxInstance})
   * @return number of vector fields added to the document
   */
  public static int addVectorFields(Document doc, Collection<VectorIndexMetadata> vectorFields,
      Object value) {
    if (vectorFields == null || vectorFields.isEmpty()) {
      return 0;
    }
    int added = 0;
    for (VectorIndexMetadata metadata : vectorFields) {
      if (addVectorField(doc, metadata, value)) {
        added++;
      }
    }
    return added;
  }

  /**
   * Adds an optional vector field extracted by a serializer with nested-field support.
   */
  public static boolean addVectorFieldFromRawValue(Document doc, VectorIndexMetadata metadata,
      Object rawValue) {
    if (rawValue == null) {
      return false;
    }
    float[] vector;
    try {
      vector = toFloatArray(rawValue, metadata);
      validateVector(vector, metadata);
    } catch (IllegalArgumentException | PdxSerializationException invalidVector) {
      logger.warn("Omitting invalid vector for Lucene field '{}': {}", metadata.getFieldName(),
          invalidVector.getMessage());
      return false;
    }
    doc.add(
        new KnnFloatVectorField(metadata.getFieldName(), vector, metadata.getSimilarityFunction()));
    return true;
  }

  /** Reads one vector field or one component of a flat serializer path. */
  public static Object readRawFieldValue(Object value, String fieldName) {
    if (LuceneService.REGION_VALUE_FIELD.equals(fieldName)) {
      return isVectorContainer(value) ? value : null;
    }
    if (value instanceof PdxInstance) {
      PdxInstance pdx = (PdxInstance) value;
      if (!pdx.hasField(fieldName)) {
        return null;
      }
      return pdx.getField(fieldName);
    }

    Field field = resolveDeclaredField(value.getClass(), fieldName);
    if (field == null) {
      return null;
    }
    try {
      return field.get(value);
    } catch (IllegalAccessException e) {
      throw new IllegalArgumentException(
          "Unable to access vector field '" + fieldName + "' on " + value.getClass().getName(), e);
    }
  }

  private static boolean isVectorContainer(Object value) {
    return value instanceof float[]
        || value instanceof List<?>
        || value instanceof double[]
        || value instanceof Number[];
  }

  private static Field resolveDeclaredField(Class<?> clazz, String fieldName) {
    ConcurrentHashMap<String, Field> classFields = FIELD_CACHE.get(clazz);
    Field resolved = classFields.computeIfAbsent(fieldName, name -> {
      Field found = findDeclaredFieldInHierarchy(clazz, name);
      return found == null ? MISSING_FIELD_SENTINEL : found;
    });
    return resolved == MISSING_FIELD_SENTINEL ? null : resolved;
  }

  private static Field findDeclaredFieldInHierarchy(Class<?> clazz, String fieldName) {
    Class<?> current = clazz;
    while (current != null && current != Object.class) {
      try {
        Field field = current.getDeclaredField(fieldName);
        return field.trySetAccessible() ? field : null;
      } catch (NoSuchFieldException ignored) {
        current = current.getSuperclass();
      }
    }
    return null;
  }

  private static float[] toFloatArray(Object rawValue, VectorIndexMetadata metadata) {
    String fieldName = metadata.getFieldName();
    int expectedDim = metadata.getDimension();

    if (rawValue instanceof float[]) {
      float[] arr = (float[]) rawValue;
      checkDimension(fieldName, expectedDim, arr.length);
      return Arrays.copyOf(arr, arr.length);
    }

    if (rawValue instanceof List<?>) {
      List<?> list = (List<?>) rawValue;
      checkDimension(fieldName, expectedDim, list.size());
      float[] result = new float[expectedDim];
      int i = 0;
      for (Object elem : list) {
        if (!(elem instanceof Number)) {
          throw new IllegalArgumentException(
              "Vector field '" + fieldName + "' list element at index " + i
                  + " must be a non-null Number, got: "
                  + (elem == null ? "null" : elem.getClass().getName()));
        }
        result[i++] = ((Number) elem).floatValue();
      }
      return result;
    }

    if (rawValue instanceof double[]) {
      double[] arr = (double[]) rawValue;
      checkDimension(fieldName, expectedDim, arr.length);
      float[] result = new float[expectedDim];
      for (int i = 0; i < expectedDim; i++) {
        result[i] = (float) arr[i];
      }
      return result;
    }

    if (rawValue instanceof Number[]) {
      Number[] arr = (Number[]) rawValue;
      checkDimension(fieldName, expectedDim, arr.length);
      float[] result = new float[expectedDim];
      for (int i = 0; i < expectedDim; i++) {
        Number elem = arr[i];
        if (elem == null) {
          throw new IllegalArgumentException(
              "Vector field '" + fieldName + "' array element at index " + i
                  + " must not be null");
        }
        result[i] = elem.floatValue();
      }
      return result;
    }

    throw new IllegalArgumentException(
        "Unsupported vector type for field '" + fieldName + "': " + rawValue.getClass().getName()
            + " (expected float[], List<Float>, double[], or Number[])");
  }

  private static void checkDimension(String fieldName, int expected, int actual) {
    if (actual != expected) {
      throw new IllegalArgumentException(
          "Vector dimension mismatch for field '" + fieldName + "': expected " + expected
              + ", got " + actual);
    }
  }

  /**
   * Validates vector dimensionality, finiteness (rejects NaN and Infinity), and non-zero norm for
   * {@link VectorSimilarityFunction#COSINE}.
   */
  private static void validateVector(float[] vector, VectorIndexMetadata metadata) {
    if (vector == null) {
      throw new IllegalArgumentException(
          "Vector for field '" + metadata.getFieldName() + "' must not be null");
    }
    checkDimension(metadata.getFieldName(), metadata.getDimension(), vector.length);

    double normSqDouble = 0.0d;
    float normSqFloat32 = 0.0f;
    for (int i = 0; i < vector.length; i++) {
      float v = vector[i];
      if (!Float.isFinite(v)) {
        throw new IllegalArgumentException(
            "Vector for field '" + metadata.getFieldName() + "' contains non-finite value at index "
                + i + ": " + v);
      }
      normSqDouble += (double) v * (double) v;
      normSqFloat32 += v * v;
    }
    // Leave headroom for Lucene's float partial sums and squared pairwise distances.
    if (normSqDouble > (double) Float.MAX_VALUE / 8.0d) {
      throw new IllegalArgumentException("Squared vector norm exceeds Float.MAX_VALUE / 8");
    }
    if (metadata.getSimilarityFunction() == VectorSimilarityFunction.DOT_PRODUCT
        && !VectorUtil.isUnitVector(vector)) {
      throw new IllegalArgumentException("DOT_PRODUCT requires a unit vector");
    }
    if (metadata.getSimilarityFunction() == VectorSimilarityFunction.COSINE) {
      if (!Float.isFinite(normSqFloat32) || normSqFloat32 <= 0.0f) {
        throw new IllegalArgumentException(
            "Zero-magnitude or float32-underflowing/overflowing vector is not allowed for COSINE similarity on field '"
                + metadata.getFieldName() + "'");
      }
    }
  }
}
