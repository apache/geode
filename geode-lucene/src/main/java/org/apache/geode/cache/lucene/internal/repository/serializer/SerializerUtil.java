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

package org.apache.geode.cache.lucene.internal.repository.serializer;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field.Store;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.Term;
import org.apache.lucene.util.BytesRef;

import org.apache.geode.DataSerializer;
import org.apache.geode.InternalGemFireError;
import org.apache.geode.internal.util.BlobHelper;

/**
 * Static utility functions for mapping objects to lucene documents
 */
public class SerializerUtil {
  private static final String KEY_FIELD = "_KEY";

  private static final Set<Class> SUPPORTED_PRIMITIVE_TYPES;

  static {
    HashSet<Class> primitiveTypes = new HashSet<>();
    primitiveTypes.add(String.class);
    primitiveTypes.add(long.class);
    primitiveTypes.add(int.class);
    primitiveTypes.add(float.class);
    primitiveTypes.add(double.class);
    primitiveTypes.add(Long.class);
    primitiveTypes.add(Integer.class);
    primitiveTypes.add(Float.class);
    primitiveTypes.add(Double.class);

    SUPPORTED_PRIMITIVE_TYPES = Collections.unmodifiableSet(primitiveTypes);
  }

  /**
   * A small buffer for converting keys to byte[] arrays.
   */
  private static final ThreadLocal<ByteArrayOutputStream> LOCAL_BUFFER =
      new ThreadLocal<ByteArrayOutputStream>() {
        @Override
        protected ByteArrayOutputStream initialValue() {
          return new ByteArrayOutputStream();
        }
      };

  private SerializerUtil() {}

  /**
   * Add a Apache Geode key to a document
   */
  public static void addKey(Object key, Document doc) {
    if (key instanceof String) {
      doc.add(new StringField(KEY_FIELD, (String) key, Store.YES));
    } else {
      doc.add(new StringField(KEY_FIELD, keyToBytes(key), Store.YES));
    }
  }

  /**
   * Add a field to the document.
   *
   * In Lucene 9.x, Point fields (IntPoint, FloatPoint, etc.) use IndexOptions.NONE for the
   * inverted index and store data in a separate BKD tree structure. This creates a conflict
   * when the same field name is used for both text (TextField with
   * IndexOptions.DOCS_AND_FREQS_AND_POSITIONS)
   * and numeric types (Point fields with IndexOptions.NONE).
   *
   * To support mixed-type indexing on the same field name (required for schema-less indexing),
   * we store numeric values using NumericDocValuesField which doesn't participate in the
   * inverted index schema validation, allowing them to coexist with TextField.
   *
   * @return true if the field was successfully added
   */
  public static boolean addField(Document doc, String field, Object fieldValue) {
    Class<?> clazz = fieldValue.getClass();
    if (clazz == String.class) {
      doc.add(new TextField(field, (String) fieldValue, Store.NO));
    } else if (clazz == Long.class) {
      // Use LongPoint with "_point" suffix to avoid IndexOptions conflict with TextField on same
      // field name
      doc.add(new org.apache.lucene.document.LongPoint(field + "_point", (Long) fieldValue));
    } else if (clazz == Integer.class) {
      // Use IntPoint with "_point" suffix to avoid IndexOptions conflict with TextField on same
      // field name
      doc.add(new org.apache.lucene.document.IntPoint(field + "_point", (Integer) fieldValue));
    } else if (clazz == Float.class) {
      // Use FloatPoint with "_point" suffix to avoid IndexOptions conflict with TextField on same
      // field name
      doc.add(new org.apache.lucene.document.FloatPoint(field + "_point", (Float) fieldValue));
    } else if (clazz == Double.class) {
      // Use DoublePoint with "_point" suffix to avoid IndexOptions conflict with TextField on same
      // field name
      doc.add(new org.apache.lucene.document.DoublePoint(field + "_point", (Double) fieldValue));
    } else {
      return false;
    }

    return true;
  }

  /**
   * Return true if a field type can be written to a lucene document.
   */
  public static boolean isSupported(Class<?> type) {
    return SUPPORTED_PRIMITIVE_TYPES.contains(type);
  }

  public static Collection<Class> supportedPrimitiveTypes() {
    return SUPPORTED_PRIMITIVE_TYPES;
  }

  /**
   * Extract the Apache Geode key from a lucene document
   */
  public static Object getKey(Document doc) {
    IndexableField field = doc.getField(KEY_FIELD);
    if (field.stringValue() != null) {
      return field.stringValue();
    } else {
      return keyFromBytes(field.binaryValue());
    }
  }

  /**
   * Extract the Apache Geode key term from a lucene document
   */
  public static Term getKeyTerm(Document doc) {
    IndexableField field = doc.getField(KEY_FIELD);
    if (field.stringValue() != null) {
      return new Term(KEY_FIELD, field.stringValue());
    } else {
      return new Term(KEY_FIELD, field.binaryValue());
    }
  }

  /**
   * Convert a Apache Geode key into a key search term that can be used to update or delete the
   * document associated with this key.
   *
   * <p>
   * <b>Encoding:</b> a {@link String} key maps to the {@code _KEY} term whose bytes are the
   * UTF-8 encoding of the string; every other key maps to the binary {@code _KEY} term holding
   * {@link DataSerializer#writeObject} bytes, whose first byte is the {@code DSCODE} type header
   * (e.g., {@code INTEGER = 57}, {@code LONG = 58}, {@code UUID = 98}) followed by the
   * type-specific payload (e.g., {@code Integer(1) -> [57, 0, 0, 0, 1]}).
   *
   * <p>
   * <b>Supported key domain (injectivity):</b> {@code toKeyTerm} is injective — distinct keys
   * ({@code !k1.equals(k2)}) yield distinct terms, so {@code IndexWriter.updateDocuments} /
   * {@code deleteDocuments} never replace or delete another key's document — over every region
   * key domain {@code D} satisfying:
   * <ol>
   * <li><b>String keys</b> are well-formed UTF-16 (UTF-8 is injective on well-formed strings;
   * unpaired surrogates are replaced by U+FFFD and are unsupported);</li>
   * <li><b>Non-String keys</b> have a deterministic, equality-determined
   * {@code DataSerializer} encoding ({@code k1.equals(k2) <=> bytes(k1) == bytes(k2)}): e.g.,
   * {@code Integer}, {@code Long}, {@code UUID}, and {@code DataSerializable} keys whose
   * {@code toData} writes exactly their {@code equals} state in a fixed order. The leading
   * {@code DSCODE} header separates distinct well-known types, so heterogeneous non-String keys
   * (e.g., {@code Integer(1)} vs. {@code Long(1L)}) never collide;</li>
   * <li><b>Mixed String / non-String domains</b> are supported iff no String key's UTF-8 bytes
   * equal any non-String key's {@code DataSerializer} bytes. Homogeneous String-only and
   * non-String-only domains satisfy this unconditionally, as does {@code Integer(1)} vs.
   * {@code String("1")} ({@code [57, 0, 0, 0, 1]} vs. {@code [0x31]}); the pathological pair
   * {@code Integer(1)} vs. the 5-char string {@code '9', (char) 0, (char) 0, (char) 0, (char) 1}
   * (UTF-8 {@code [57, 0, 0, 0, 1]}) is outside the domain.</li>
   * </ol>
   * Together with a {@code LuceneSerializer} emitting at most one document per region entry (the
   * single-document-per-entry contract required of vector index serializers), injectivity yields
   * the 1-live-document-per-key invariant
   * relied upon by the exhaustive FP32 collector ({@code IndexRepositoryImpl.update} atomically
   * replaces exactly the documents of {@code key} and no other key).
   */
  public static Term toKeyTerm(Object key) {
    if (key instanceof String) {
      return new Term(KEY_FIELD, (String) key);
    } else {
      return new Term(KEY_FIELD, keyToBytes(key));
    }
  }

  private static Object keyFromBytes(BytesRef bytes) {
    try {
      return BlobHelper.deserializeBlob(bytes.bytes);
    } catch (ClassNotFoundException | IOException e) {
      throw new InternalGemFireError(e);
    }
  }

  /**
   * Convert a key to a byte array.
   */
  private static BytesRef keyToBytes(Object key) {
    ByteArrayOutputStream buffer = LOCAL_BUFFER.get();

    try {
      DataOutputStream out = new DataOutputStream(buffer);
      DataSerializer.writeObject(key, out);
      out.flush();
      BytesRef result = new BytesRef(buffer.toByteArray());
      buffer.reset();
      return result;
    } catch (IOException e) {
      throw new InternalGemFireError("Unable to serialize key", e);
    }
  }

}
