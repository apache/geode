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

package org.apache.geode.cache.lucene.internal.vector;

import java.util.Comparator;

import org.apache.lucene.util.BytesRef;

import org.apache.geode.cache.lucene.internal.distributed.EntryScore;
import org.apache.geode.cache.lucene.internal.repository.serializer.SerializerUtil;

/**
 * The single shared canonical total key order and {@code (score DESC, key ASC)} hit comparators
 * used by every exact FP32 top-{@code k} selection stage of the Theorem 2(1) observable read
 * contract: Tier-0 ({@code Tier0VectorDeltaBuffer.Snapshot.search}), the Lucene base exhaustive
 * FP32 scan ({@code IndexRepositoryImpl.executeQueryExhaustiveFp32}), the Lucene FP32 rerank
 * ({@code IndexRepositoryImpl.executeQueryWithFp32Rerank}), and the per-bucket final merge
 * ({@code DistributedHybridKnnFunction.SCORE_DESC_COMPARATOR}).
 *
 * <p>
 * <b>Canonical key order:</b> keys are compared lexicographically by the pair
 * {@code (k.getClass().getName(), String.valueOf(k))}, so heterogeneous keys whose string forms
 * collide (e.g., {@code Integer(1)} vs. {@code String("1")}) are strictly ordered
 * ({@code "java.lang.Integer" < "java.lang.String"}) and never compare equal. If two distinct
 * (non-{@code equals}) keys share both class name and string form (e.g., a user key class with a
 * non-injective {@code toString()}), the order falls back to the unsigned lexicographic order of
 * their {@link SerializerUtil#toKeyTerm(Object)} bytes, which is deterministic across members and
 * JVMs and injective over the supported key domain documented on
 * {@link SerializerUtil#toKeyTerm(Object)}. {@code null} sorts before every non-null key.
 *
 * <p>
 * The order depends only on key values (never on {@code docId}, segment layout, insertion order,
 * hash order, Tier-0 vs. Lucene residence, or flush timing), so a hit's rank is invariant under
 * flushing its vector from Tier-0 to Lucene.
 */
public final class CanonicalKeyOrder {

  /**
   * Hit comparator: float score descending ({@link Float#compare}), then canonical key ascending.
   */
  public static final Comparator<EntryScore<?>> SCORE_DESC_KEY_ASC =
      CanonicalKeyOrder::compareScoreDescKeyAsc;

  /**
   * Worst-first (min-heap head) comparator: float score ascending, then canonical key descending,
   * i.e., exactly {@code SCORE_DESC_KEY_ASC.reversed()}.
   */
  public static final Comparator<EntryScore<?>> WORST_FIRST =
      (a, b) -> compareScoreDescKeyAsc(b, a);

  private CanonicalKeyOrder() {}

  /**
   * Compares two region keys under the canonical total order
   * {@code (k.getClass().getName(), String.valueOf(k))} with a deterministic
   * {@link SerializerUtil#toKeyTerm(Object)} byte fallback for distinct keys whose class name and
   * string form both coincide.
   *
   * @return negative, zero, or positive as {@code k1} sorts before, equal to, or after {@code k2};
   *         zero iff {@code k1.equals(k2)} (or both {@code null}) over the supported key domain
   */
  public static int compareCanonicalKeys(Object k1, Object k2) {
    if (k1 == k2) {
      return 0;
    }
    if (k1 == null) {
      return -1;
    }
    if (k2 == null) {
      return 1;
    }
    int cmp = k1.getClass().getName().compareTo(k2.getClass().getName());
    if (cmp != 0) {
      return cmp;
    }
    cmp = String.valueOf(k1).compareTo(String.valueOf(k2));
    if (cmp != 0 || k1.equals(k2)) {
      return cmp;
    }
    // Distinct keys with identical (className, toString): deterministic serialized-byte fallback.
    BytesRef b1 = SerializerUtil.toKeyTerm(k1).bytes();
    BytesRef b2 = SerializerUtil.toKeyTerm(k2).bytes();
    return b1.compareTo(b2);
  }

  /**
   * Compares two hits by float score descending, then {@link #compareCanonicalKeys} ascending.
   */
  public static int compareScoreDescKeyAsc(EntryScore<?> a, EntryScore<?> b) {
    int cmp = Float.compare(b.getScore(), a.getScore());
    if (cmp != 0) {
      return cmp;
    }
    return compareCanonicalKeys(a.getKey(), b.getKey());
  }
}
