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

import static org.apache.geode.cache.Region.SEPARATOR;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.lucene.internal.repository.IndexRepository;

/**
 * Per-{@link Cache} registry managing per-bucket {@link Tier0VectorDeltaBuffer} instances keyed by
 * {@code (regionPath, indexName, bucketId)}.
 *
 * <p>
 * Provides clean lifecycle hooks for bucket listeners, AEQ flushers, and
 * {@code DistributedHybridKnnFunction} without modifying public Geode APIs.
 */
public class Tier0VectorRegistry {

  /** Default bounded wait when a reader encounters an in-flight primary bucket hydration. */
  public static final long DEFAULT_HYDRATION_AWAIT_MILLIS = 5_000L;
  /** Default capacity of each per-bucket flush-cycle sample ring buffer. */
  public static final int DEFAULT_FLUSH_CYCLE_RING_CAPACITY = 4096;

  private static final Map<Cache, Tier0VectorRegistry> CACHE_REGISTRIES =
      Collections.synchronizedMap(new WeakHashMap<>());

  private final ConcurrentHashMap<IndexKey, ConcurrentHashMap<Integer, Tier0VectorDeltaBuffer<Object>>> buffers =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<IndexKey, ConcurrentHashMap<Integer, CountDownLatch>> hydrationBarriers =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<IndexKey, ConcurrentHashMap<Integer, FlushCycleRing>> flushCycleRings =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<IndexKey, ConcurrentHashMap<Integer, ReentrantLock>> bucketFlushLocks =
      new ConcurrentHashMap<>();
  private final Set<IndexKey> managedIndexes = ConcurrentHashMap.newKeySet();
  private final AtomicLong ownershipGenerationSequence = new AtomicLong(0L);
  private final AtomicLong globalResetGeneration = new AtomicLong(0L);
  private final ConcurrentHashMap<IndexKey, ConcurrentHashMap<Integer, AtomicLong>> ownershipGenerations =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<IndexKey, AtomicLong> indexResetGenerations =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, AtomicLong> regionResetGenerations =
      new ConcurrentHashMap<>();
  private volatile boolean flushCycleSamplingEnabled = true;
  private final AtomicLong hydrationWaitCount = new AtomicLong(0L);
  private final AtomicLong ownershipFenceRetryCount = new AtomicLong(0L);
  private final AtomicLong hydratedKeysCount = new AtomicLong(0L);
  private final AtomicLong hydratedTombstonesCount = new AtomicLong(0L);
  private final AtomicLong aeqDeltaHydrationCount = new AtomicLong(0L);
  private final AtomicLong fullScanHydrationCount = new AtomicLong(0L);
  private final AtomicLong reconciledStaleIndexKeysCount = new AtomicLong(0L);
  private final AtomicLong lastHydrationEventsInspected = new AtomicLong(0L);
  private final AtomicLong lastHydrationKeysRestored = new AtomicLong(0L);
  private final AtomicLong unsupportedFilterFlushFallbackCount = new AtomicLong(0L);
  private final AtomicLong inlineMaskQueryCount = new AtomicLong(0L);
  private final AtomicLong oversampleFallbackQueryCount = new AtomicLong(0L);
  private final AtomicLong staleAeqEventsDroppedCount = new AtomicLong(0L);
  private final AtomicLong deferredUnpinnedAeqEventsCount = new AtomicLong(0L);

  public Tier0VectorRegistry() {}

  /**
   * Returns the {@link Tier0VectorRegistry} associated with {@code cache}, creating one lazily if
   * absent.
   */
  public static Tier0VectorRegistry forCache(Cache cache) {
    Objects.requireNonNull(cache, "cache must not be null");
    synchronized (CACHE_REGISTRIES) {
      return CACHE_REGISTRIES.computeIfAbsent(cache, c -> new Tier0VectorRegistry());
    }
  }

  /**
   * Removes and clears the registry associated with {@code cache}.
   */
  public static void removeCache(Cache cache) {
    if (cache == null) {
      return;
    }
    Tier0VectorRegistry removed;
    synchronized (CACHE_REGISTRIES) {
      removed = CACHE_REGISTRIES.remove(cache);
    }
    if (removed != null) {
      removed.clearAll();
    }
  }

  public Tier0VectorDeltaBuffer<Object> getOrCreateBuffer(String regionPath, String indexName,
      int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    managedIndexes.add(key);
    ReentrantLock flushLock = getOrCreateFlushLock(key, bucketId);
    return buffers
        .computeIfAbsent(key, k -> new ConcurrentHashMap<>())
        .computeIfAbsent(bucketId, b -> new Tier0VectorDeltaBuffer<>(b, flushLock));
  }

  /**
   * Marks {@code (regionPath, indexName)} as managed by Tier-0 vector listeners so Path A can
   * enforce the pre-pin fence even before the first write creates a bucket's delta buffer.
   */
  public void markIndexManaged(String regionPath, String indexName) {
    managedIndexes.add(new IndexKey(normalizeRegionPath(regionPath), indexName));
  }

  /**
   * Returns {@code true} if {@code (regionPath, indexName)} is managed by Tier-0 vector listeners.
   */
  public boolean isIndexManaged(String regionPath, String indexName) {
    return managedIndexes.contains(new IndexKey(normalizeRegionPath(regionPath), indexName));
  }

  /**
   * Returns the canonical per-bucket single-flight flush lock shared by
   * {@code LuceneEventListener} (AEQ commits/evictions) and {@link #flushBuffer} (Path-B /
   * dual-epoch flushes and aborts) for {@code (regionPath, indexName, bucketId)}.
   */
  public ReentrantLock getBucketFlushLock(String regionPath, String indexName, int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    return getOrCreateFlushLock(key, bucketId);
  }

  private ReentrantLock getOrCreateFlushLock(IndexKey key, int bucketId) {
    return bucketFlushLocks
        .computeIfAbsent(key, k -> new ConcurrentHashMap<>())
        .computeIfAbsent(bucketId, b -> new ReentrantLock());
  }

  public Tier0VectorDeltaBuffer<Object> getBuffer(String regionPath, String indexName,
      int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, Tier0VectorDeltaBuffer<Object>> bucketMap = buffers.get(key);
    return bucketMap == null ? null : bucketMap.get(bucketId);
  }

  public Map<Integer, Tier0VectorDeltaBuffer<Object>> getBuckets(String regionPath,
      String indexName) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, Tier0VectorDeltaBuffer<Object>> bucketMap = buffers.get(key);
    return bucketMap == null ? Collections.emptyMap() : Collections.unmodifiableMap(bucketMap);
  }

  public long recordPut(String regionPath, String indexName, int bucketId, Object key,
      float[] vector, Map<String, Object> metadata) {
    return recordPut(regionPath, indexName, bucketId, key, vector, metadata, null);
  }

  public long recordPut(String regionPath, String indexName, int bucketId, Object key,
      float[] vector, Map<String, Object> metadata, Object regionValue) {
    return recordPut(regionPath, indexName, bucketId, key, vector, metadata, regionValue, null);
  }

  public long recordPut(String regionPath, String indexName, int bucketId, Object key,
      float[] vector, Map<String, Object> metadata, Object regionValue, Object eventId) {
    return getOrCreateBuffer(regionPath, indexName, bucketId)
        .put(key, vector, metadata, regionValue, eventId);
  }

  public long recordDestroy(String regionPath, String indexName, int bucketId, Object key) {
    return recordDestroy(regionPath, indexName, bucketId, key, null);
  }

  public long recordDestroy(String regionPath, String indexName, int bucketId, Object key,
      Object eventId) {
    return getOrCreateBuffer(regionPath, indexName, bucketId).destroy(key, eventId);
  }

  public void recordNonVectorEvent(String regionPath, String indexName, int bucketId,
      Object eventId) {
    if (eventId != null) {
      getOrCreateBuffer(regionPath, indexName, bucketId).recordNonVectorEvent(eventId);
    }
  }

  /**
   * Detaches the per-bucket delta buffer on demotion or removal ({@code afterSecondary} /
   * {@code afterBucketRemoved}), strictly advances {@code ownershipGeneration} FIRST so no active
   * primary read cut can observe the cleared buffer, and then clears the detached buffer.
   */
  public void removeBucket(String regionPath, String indexName, int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, Tier0VectorDeltaBuffer<Object>> bucketMap = buffers.get(key);
    Tier0VectorDeltaBuffer<Object> removed = bucketMap != null ? bucketMap.remove(bucketId) : null;
    advanceOwnershipGeneration(key, bucketId);
    releaseHydrationLatch(key, bucketId);
    ConcurrentHashMap<Integer, FlushCycleRing> ringMap = flushCycleRings.get(key);
    if (ringMap != null) {
      FlushCycleRing ring = ringMap.remove(bucketId);
      if (ring != null) {
        ring.clear();
      }
    }
    if (removed != null) {
      removed.clear();
    }
  }

  public void removeIndex(String regionPath, String indexName) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, Tier0VectorDeltaBuffer<Object>> removed = buffers.remove(key);
    long resetGen = ownershipGenerationSequence.incrementAndGet();
    indexResetGenerations.computeIfAbsent(key, k -> new AtomicLong(0L))
        .accumulateAndGet(resetGen, Math::max);
    ownershipGenerations.remove(key);
    bucketFlushLocks.remove(key);
    managedIndexes.remove(key);
    releaseHydrationLatchesForIndex(key);
    ConcurrentHashMap<Integer, FlushCycleRing> removedRings = flushCycleRings.remove(key);
    if (removedRings != null) {
      removedRings.values().forEach(FlushCycleRing::clear);
      removedRings.clear();
    }
    if (removed != null) {
      removed.values().forEach(Tier0VectorDeltaBuffer::clear);
      removed.clear();
    }
  }

  /**
   * Removes and clears all Tier-0 delta buffers registered for any index on {@code regionPath}.
   */
  public void removeRegion(String regionPath) {
    String normalized = normalizeRegionPath(regionPath);
    List<Tier0VectorDeltaBuffer<Object>> removedBuffers = new ArrayList<>();
    buffers.keySet().removeIf(indexKey -> {
      if (indexKey.regionPath.equals(normalized)) {
        ConcurrentHashMap<Integer, Tier0VectorDeltaBuffer<Object>> removed =
            buffers.remove(indexKey);
        if (removed != null) {
          removedBuffers.addAll(removed.values());
          removed.clear();
        }
        return true;
      }
      return false;
    });
    long resetGen = ownershipGenerationSequence.incrementAndGet();
    regionResetGenerations.computeIfAbsent(normalized, r -> new AtomicLong(0L))
        .accumulateAndGet(resetGen, Math::max);
    indexResetGenerations.keySet().removeIf(indexKey -> indexKey.regionPath.equals(normalized));
    ownershipGenerations.keySet().removeIf(indexKey -> indexKey.regionPath.equals(normalized));
    bucketFlushLocks.keySet().removeIf(indexKey -> indexKey.regionPath.equals(normalized));
    managedIndexes.removeIf(indexKey -> indexKey.regionPath.equals(normalized));
    hydrationBarriers.keySet().removeIf(indexKey -> {
      if (indexKey.regionPath.equals(normalized)) {
        releaseHydrationLatchesForIndex(indexKey);
        return true;
      }
      return false;
    });
    flushCycleRings.keySet().removeIf(indexKey -> {
      if (indexKey.regionPath.equals(normalized)) {
        ConcurrentHashMap<Integer, FlushCycleRing> removedRings = flushCycleRings.remove(indexKey);
        if (removedRings != null) {
          removedRings.values().forEach(FlushCycleRing::clear);
          removedRings.clear();
        }
        return true;
      }
      return false;
    });
    for (Tier0VectorDeltaBuffer<Object> removed : removedBuffers) {
      removed.clear();
    }
  }

  /**
   * Returns the monotonic per-bucket ownership generation for
   * {@code (regionPath, indexName, bucketId)}. Strictly increases across every primary promotion,
   * hydration completion, demotion/removal, index destroy, region destroy, and cache clear.
   */
  public long getOwnershipGeneration(String regionPath, String indexName, int bucketId) {
    String normalized = normalizeRegionPath(regionPath);
    IndexKey key = new IndexKey(normalized, indexName);
    long gen = 0L;
    ConcurrentHashMap<Integer, AtomicLong> bucketMap = ownershipGenerations.get(key);
    if (bucketMap != null) {
      AtomicLong bucketGen = bucketMap.get(bucketId);
      if (bucketGen != null) {
        gen = Math.max(gen, bucketGen.get());
      }
    }
    AtomicLong indexReset = indexResetGenerations.get(key);
    if (indexReset != null) {
      gen = Math.max(gen, indexReset.get());
    }
    AtomicLong regionReset = regionResetGenerations.get(normalized);
    if (regionReset != null) {
      gen = Math.max(gen, regionReset.get());
    }
    return Math.max(gen, globalResetGeneration.get());
  }

  /**
   * Monotonically advances the ownership generation for {@code (regionPath, indexName, bucketId)}
   * so any in-flight hybrid k-NN read from an earlier ownership term invalidates and retries.
   *
   * @return the newly assigned strictly larger ownership generation
   */
  public long advanceOwnershipGeneration(String regionPath, String indexName, int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    return advanceOwnershipGeneration(key, bucketId);
  }

  private long advanceOwnershipGeneration(IndexKey key, int bucketId) {
    long next = ownershipGenerationSequence.incrementAndGet();
    ownershipGenerations
        .computeIfAbsent(key, k -> new ConcurrentHashMap<>())
        .computeIfAbsent(bucketId, b -> new AtomicLong(0L))
        .accumulateAndGet(next, Math::max);
    return next;
  }

  /**
   * Opens a per-bucket promotion hydration barrier so concurrent hybrid k-NN readers wait until
   * primary bucket hydration populates {@link Tier0VectorDeltaBuffer}.
   *
   * @return the installed barrier latch token to pass to
   *         {@link #completeHydration(String, String, int, CountDownLatch)}
   */
  public CountDownLatch beginHydration(String regionPath, String indexName, int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    CountDownLatch latch = new CountDownLatch(1);
    CountDownLatch previous = hydrationBarriers
        .computeIfAbsent(key, k -> new ConcurrentHashMap<>())
        .put(bucketId, latch);
    advanceOwnershipGeneration(key, bucketId);
    if (previous != null) {
      previous.countDown();
    }
    return latch;
  }

  /**
   * Marks the specified hydration barrier complete and unblocks waiting readers.
   *
   * <p>
   * Establishes the Theorem 2(1) promotion cut linearization instant {@code t_hyd} strictly before
   * {@code latch.countDown()}.
   *
   * <p>
   * <b>Observable Read Contract:</b> Theorem 2(1) establishes per-bucket cut/representation
   * linearizability ({@code Base(t_r) U Tier0(t_r)}): exact FP32 top-{@code k} holds strictly in
   * exhaustive FP32 mode (scoring every eligible unmasked {@code Base(t_r)} document and live
   * {@code Tier0(t_r)} entry with the shared reference FP32 scorer {@link VectorSimilarityScorer}
   * under the shared total tie-break: score descending, then
   * {@link CanonicalKeyOrder#compareCanonicalKeys} ascending), while plain SQ8, SQ8 with
   * finite-beam FP32 rerank ({@code RR-iso} / {@code RR-m}), and unquantized HNSW ANN satisfy
   * cut-consistent visibility — any ranking or recall error on {@code Base(t_r)} arises strictly
   * from quantization, finite beam width, or HNSW ANN traversal, never stale or missing index
   * visibility.
   *
   * <p>
   * <b>Abstract bucket state and observations (including observations through absence):</b> Let
   * {@code K} be the bucket's key domain and define the full abstract bucket state at time
   * {@code t} as the total map {@code M(t): K -> (V x Meta) U {bot}}, where {@code M(t)(k) = bot}
   * means {@code k} is absent (never created, destroyed, or tombstoned). A completed read
   * {@code r} linearized at {@code t_r} with filter {@code F} and limit {@code k} is a
   * deterministic function {@code r = Q_{F,k}(M(t_r))} of the cut {@code M(t_r)}, and it
   * <i>depends on</i> key {@code k'} iff changing {@code M(t_r)(k')} (between {@code bot}, a value
   * passing {@code F}, a value excluded by {@code F}, or a value with a different score) can change
   * {@code r}'s result. Inclusion of {@code k'} in {@code r}'s top-{@code k}, its omission because
   * {@code M(t_r)(k') = bot} (tombstone), its exclusion by {@code F}, and its omission because it
   * ranks below the top-{@code k} boundary are all observations of {@code M(t_r)(k')}: every read
   * observes absence (empty results, missing keys) exactly as it observes presence.
   *
   * <p>
   * <b>Class G vs. Observable Rollback Boundary (Class L, Arbitrary {@code rf >= 2}):</b> Let
   * {@code P(b)} denote the full replica set of bucket {@code b} (primary plus all {@code rf}
   * backups) and {@code S subseteq P(b)} the subset of replicas that durably received a write
   * {@code w} (a put/create <i>or</i> a destroy, i.e., a transition of {@code M(k)} to
   * {@code (v, m)} or to {@code bot}) prior to failure:
   * <ol>
   * <li><b>History Class G (Global cross-promotion linearizability):</b> Holds when every write
   * {@code w} on key {@code k} whose effect is reflected in the cut {@code M(t_r)} of any
   * completed read {@code r} on a promoted primary {@code p_1} is durably present on, or
   * superseded by a higher-versioned durable write on {@code k} on, every subsequent primary
   * {@code p_2} prior to ANY completed read {@code r'} on {@code p_2} whose filter/top-{@code k}
   * evaluation depends on {@code k} — whether {@code r} observed {@code w} through presence (a
   * returned hit) or through absence (a destroy {@code M(k) = bot}, a filter exclusion, or a
   * top-{@code k} omission). Under this condition every pair of completed reads is consistent with
   * a single global per-bucket linearized history {@code H} over {@code M} across up to
   * {@code f <= rf} failures. Class G holds unconditionally for: (a) 100% of acknowledged writes
   * ({@code S = P(b)}, synchronously replicated to all {@code rf} backups before primary
   * {@code recordPut}/{@code recordDestroy} and client ACK); (b) 100% of <i>fully-replicated
   * unpinned writes</i> ({@code S = P(b)}: primary {@code P} completes synchronous
   * {@code rf}-backup replication of {@code w} to every backup and crashes before {@code P}'s
   * {@code recordPut}/{@code recordDestroy}; {@code w} enters {@code H} at the first promoted
   * primary's {@code t_hyd} with {@code inv(w) < t_hyd} and survives up to {@code rf} chained
   * promotions unconditionally without requiring redundancy recovery); (c) partial-subset
   * unacknowledged writes ({@code S != P(b)}) whenever Geode redundancy recovery from any surviving
   * holder in {@code S} (e.g., {@code B1 -> B2}, or {@code B3 -> B2} in a 3-backup chain)
   * replicates {@code w} (value or tombstone) to {@code p_2} strictly before {@code t_hyd(p_2)}
   * (where per-entry Geode {@code VersionTag}/{@code regionVersion} conflict checks in
   * {@code AbstractRegionMap.initialImagePut} ensure any newer {@code p_1}-term write
   * {@code w_new} carries a strictly higher version than adopted old-term {@code w_old} and is
   * never overwritten by recovery); and (d) partial-subset unacknowledged writes
   * ({@code S != P(b)}) observed by a read {@code r_1} on {@code p_1} that are subsequently
   * superseded by a higher-versioned durable write {@code w_new} on the same key (e.g., an
   * acknowledged {@code p_1}-term overwrite, re-create, or destroy replicated to {@code p_2}
   * without {@code p_2} ever receiving {@code w}), preserving the single global linearized history
   * {@code w -> r_1(w) -> w_new -> r_2(w_new)}.</li>
   * <li><b>History Class L (Ownership-term-local linearizability — exact observable rollback
   * boundary):</b> An <b>observable rollback</b> occurs precisely when an unacknowledged write
   * {@code w} on {@code k} reaches only a proper subset {@code S != P(b)} (including a 2-backup
   * {@code B1}-only write or a 3-backup chain where {@code w} reached {@code {B1, B3}} but not
   * {@code B2}), a completed read {@code r_1} on a promoted primary {@code p_1 in S} whose cut
   * {@code M(t_r1)} reflects {@code w} (linearized within {@code p_1}'s ownership term at
   * {@code t_hyd(p_1)} inside {@code [inv(w), +inf)}), {@code p_1} crashes, and a subsequent
   * completed read {@code r_2} on a promoted successor {@code p_2 not in S} that depends on
   * {@code k} executes strictly <i>before</i> {@code w} is either transferred to {@code p_2} from
   * a surviving holder in {@code S} or superseded on {@code p_2} by a higher-versioned durable
   * write on {@code k}. This covers both positive and negative observations: (i) a partially
   * replicated create {@code x} returned by {@code r_1} on {@code B1} followed by an empty
   * {@code r_2} on {@code B2} ({@code M_{B2}(x) = bot}), and (ii) an acknowledged key {@code y}
   * followed by a partially replicated unacknowledged destroy, an empty {@code r_1} on {@code B1}
   * ({@code M_{B1}(y) = bot}), and {@code y} reappearing in {@code r_2} on {@code B2}. Because
   * Tier-0 reads do not perform a quorum-read fence across backups, {@code p_2} promotes cleanly to
   * the last write durable on {@code p_2}.</li>
   * </ol>
   */
  public void completeHydration(String regionPath, String indexName, int bucketId,
      CountDownLatch latch) {
    if (latch == null) {
      completeHydration(regionPath, indexName, bucketId);
      return;
    }
    try {
      IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
      advanceOwnershipGeneration(key, bucketId);
      ConcurrentHashMap<Integer, CountDownLatch> bucketMap = hydrationBarriers.get(key);
      if (bucketMap != null) {
        bucketMap.remove(bucketId, latch);
      }
    } finally {
      latch.countDown();
    }
  }

  /**
   * Completes any currently active hydration barrier for {@code (regionPath, indexName, bucketId)}.
   */
  public void completeHydration(String regionPath, String indexName, int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    advanceOwnershipGeneration(key, bucketId);
    releaseHydrationLatch(key, bucketId);
  }

  /**
   * Waits (up to {@link #DEFAULT_HYDRATION_AWAIT_MILLIS}) for any active promotion hydration on
   * {@code (regionPath, indexName, bucketId)} to finish before snapshotting Tier-0. Returns
   * immediately with zero contention when no promotion is in progress.
   */
  public boolean awaitHydration(String regionPath, String indexName, int bucketId) {
    return awaitHydration(regionPath, indexName, bucketId, DEFAULT_HYDRATION_AWAIT_MILLIS,
        TimeUnit.MILLISECONDS);
  }

  /**
   * Waits up to {@code timeout} for any active promotion hydration on
   * {@code (regionPath, indexName, bucketId)} to complete.
   */
  public boolean awaitHydration(String regionPath, String indexName, int bucketId, long timeout,
      TimeUnit unit) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, CountDownLatch> bucketMap = hydrationBarriers.get(key);
    if (bucketMap == null) {
      return true;
    }
    CountDownLatch latch = bucketMap.get(bucketId);
    if (latch == null || latch.getCount() == 0L) {
      return true;
    }
    hydrationWaitCount.incrementAndGet();
    try {
      return latch.await(timeout, unit);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  public boolean isHydrating(String regionPath, String indexName, int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, CountDownLatch> bucketMap = hydrationBarriers.get(key);
    if (bucketMap == null) {
      return false;
    }
    CountDownLatch latch = bucketMap.get(bucketId);
    return latch != null && latch.getCount() > 0L;
  }

  public long getHydrationWaitCount() {
    return hydrationWaitCount.get();
  }

  public long getOwnershipFenceRetryCount() {
    return ownershipFenceRetryCount.get();
  }

  public long incrementOwnershipFenceRetryCount() {
    return ownershipFenceRetryCount.incrementAndGet();
  }

  public long getHydratedKeysCount() {
    return hydratedKeysCount.get();
  }

  public long incrementHydratedKeysCount() {
    return hydratedKeysCount.incrementAndGet();
  }

  public long getHydratedTombstonesCount() {
    return hydratedTombstonesCount.get();
  }

  public long incrementHydratedTombstonesCount() {
    return hydratedTombstonesCount.incrementAndGet();
  }

  public long getAeqDeltaHydrationCount() {
    return aeqDeltaHydrationCount.get();
  }

  public long incrementAeqDeltaHydrationCount() {
    return aeqDeltaHydrationCount.incrementAndGet();
  }

  public long getFullScanHydrationCount() {
    return fullScanHydrationCount.get();
  }

  public long incrementFullScanHydrationCount() {
    return fullScanHydrationCount.incrementAndGet();
  }

  public long getReconciledStaleIndexKeysCount() {
    return reconciledStaleIndexKeysCount.get();
  }

  public long incrementReconciledStaleIndexKeysCount() {
    return reconciledStaleIndexKeysCount.incrementAndGet();
  }

  public boolean isFlushCycleSamplingEnabled() {
    return flushCycleSamplingEnabled;
  }

  public void setFlushCycleSamplingEnabled(boolean flushCycleSamplingEnabled) {
    this.flushCycleSamplingEnabled = flushCycleSamplingEnabled;
  }

  /**
   * Records a per-bucket AEQ flush-cycle sample into a bounded circular ring buffer when flush
   * cycle sampling is enabled.
   */
  public void recordFlushCycle(String regionPath, String indexName, int bucketId, int batchSize,
      int preEvictTier0Size, long flushDurationNanos) {
    if (!flushCycleSamplingEnabled) {
      return;
    }
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    FlushCycleSample sample = new FlushCycleSample(
        bucketId, batchSize, preEvictTier0Size, flushDurationNanos, System.nanoTime());
    flushCycleRings
        .computeIfAbsent(key, k -> new ConcurrentHashMap<>())
        .computeIfAbsent(bucketId, b -> new FlushCycleRing(DEFAULT_FLUSH_CYCLE_RING_CAPACITY))
        .record(sample);
  }

  /**
   * Drains all recorded flush-cycle samples for {@code (regionPath, indexName, bucketId)} in
   * chronological order and clears the bucket ring buffer.
   */
  public List<FlushCycleSample> drainFlushCycleSamples(String regionPath, String indexName,
      int bucketId) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, FlushCycleRing> bucketMap = flushCycleRings.get(key);
    if (bucketMap == null) {
      return Collections.emptyList();
    }
    FlushCycleRing ring = bucketMap.get(bucketId);
    return ring == null ? Collections.emptyList() : ring.drain();
  }

  /**
   * Drains all recorded flush-cycle samples across all buckets for {@code (regionPath, indexName)}
   * and clears their ring buffers.
   */
  public List<FlushCycleSample> drainFlushCycleSamples(String regionPath, String indexName) {
    IndexKey key = new IndexKey(normalizeRegionPath(regionPath), indexName);
    ConcurrentHashMap<Integer, FlushCycleRing> bucketMap = flushCycleRings.get(key);
    if (bucketMap == null || bucketMap.isEmpty()) {
      return Collections.emptyList();
    }
    List<FlushCycleSample> all = new ArrayList<>();
    for (FlushCycleRing ring : bucketMap.values()) {
      all.addAll(ring.drain());
    }
    return all;
  }

  public long getLastHydrationEventsInspected() {
    return lastHydrationEventsInspected.get();
  }

  public long getLastHydrationKeysRestored() {
    return lastHydrationKeysRestored.get();
  }

  public void recordLastHydrationStats(long eventsInspected, long keysRestored) {
    lastHydrationEventsInspected.set(Math.max(0L, eventsInspected));
    lastHydrationKeysRestored.set(Math.max(0L, keysRestored));
  }

  public long getUnsupportedFilterFlushFallbackCount() {
    return unsupportedFilterFlushFallbackCount.get();
  }

  public long incrementUnsupportedFilterFlushFallbackCount() {
    return unsupportedFilterFlushFallbackCount.incrementAndGet();
  }

  public long getInlineMaskQueryCount() {
    return inlineMaskQueryCount.get();
  }

  public long incrementInlineMaskQueryCount() {
    return inlineMaskQueryCount.incrementAndGet();
  }

  public long getOversampleFallbackQueryCount() {
    return oversampleFallbackQueryCount.get();
  }

  public long incrementOversampleFallbackQueryCount() {
    return oversampleFallbackQueryCount.incrementAndGet();
  }

  public long getStaleAeqEventsDroppedCount() {
    return staleAeqEventsDroppedCount.get();
  }

  public long incrementStaleAeqEventsDroppedCount() {
    return staleAeqEventsDroppedCount.incrementAndGet();
  }

  public long getDeferredUnpinnedAeqEventsCount() {
    return deferredUnpinnedAeqEventsCount.get();
  }

  public long incrementDeferredUnpinnedAeqEventsCount() {
    return deferredUnpinnedAeqEventsCount.incrementAndGet();
  }

  private void releaseHydrationLatch(IndexKey key, int bucketId) {
    ConcurrentHashMap<Integer, CountDownLatch> bucketMap = hydrationBarriers.get(key);
    if (bucketMap != null) {
      CountDownLatch latch = bucketMap.remove(bucketId);
      if (latch != null) {
        latch.countDown();
      }
    }
  }

  private void releaseHydrationLatchesForIndex(IndexKey key) {
    ConcurrentHashMap<Integer, CountDownLatch> bucketMap = hydrationBarriers.remove(key);
    if (bucketMap != null) {
      bucketMap.values().forEach(CountDownLatch::countDown);
      bucketMap.clear();
    }
  }

  /**
   * Returns {@code true} if a registry instance is currently tracked for {@code cache}.
   */
  public static boolean hasCache(Cache cache) {
    if (cache == null) {
      return false;
    }
    synchronized (CACHE_REGISTRIES) {
      return CACHE_REGISTRIES.containsKey(cache);
    }
  }

  public void clearAll() {
    List<Tier0VectorDeltaBuffer<Object>> removedBuffers = new ArrayList<>();
    buffers.values().forEach(map -> {
      removedBuffers.addAll(map.values());
      map.clear();
    });
    buffers.clear();
    long resetGen = ownershipGenerationSequence.incrementAndGet();
    globalResetGeneration.accumulateAndGet(resetGen, Math::max);
    regionResetGenerations.clear();
    indexResetGenerations.clear();
    ownershipGenerations.clear();
    bucketFlushLocks.clear();
    managedIndexes.clear();
    hydrationBarriers.values().forEach(map -> {
      map.values().forEach(CountDownLatch::countDown);
      map.clear();
    });
    hydrationBarriers.clear();
    flushCycleRings.values().forEach(map -> {
      map.values().forEach(FlushCycleRing::clear);
      map.clear();
    });
    flushCycleRings.clear();
    for (Tier0VectorDeltaBuffer<Object> removed : removedBuffers) {
      removed.clear();
    }
  }

  /**
   * Executes a complete Theorem 2 dual-epoch flush cycle for a single bucket:
   * <ol>
   * <li>Atomically swaps {@code (E_active, empty) -> (newActive, E_flushing)}.</li>
   * <li>Applies every entry in the flush batch to {@code repository}.</li>
   * <li>Calls {@link IndexRepository#commitAndRefreshBlocking()} so Lucene {@code IndexWriter}
   * commit and {@code SearcherManager.maybeRefreshBlocking()} both finish before clearing
   * {@code E_flushing}.</li>
   * <li>Calls {@link Tier0VectorDeltaBuffer#completeFlush(long)} (or {@code abortFlush} on
   * failure).</li>
   * </ol>
   *
   * @return {@code true} if a non-empty batch was flushed, {@code false} otherwise
   */
  public boolean flushBucket(String regionPath, String indexName, int bucketId,
      IndexRepository repository,
      Function<Tier0VectorDeltaBuffer.DeltaEntry<Object>, Object> valueResolver)
      throws IOException {
    Objects.requireNonNull(repository, "repository must not be null");
    Objects.requireNonNull(valueResolver, "valueResolver must not be null");
    return flushBuffer(getBuffer(regionPath, indexName, bucketId), repository, valueResolver);
  }

  /**
   * Executes a complete Theorem 2 dual-epoch flush cycle against a specific pinned
   * {@link Tier0VectorDeltaBuffer} instance.
   *
   * @return {@code true} if a non-empty batch was flushed, {@code false} otherwise
   */
  public boolean flushBuffer(Tier0VectorDeltaBuffer<Object> buffer, IndexRepository repository,
      Function<Tier0VectorDeltaBuffer.DeltaEntry<Object>, Object> valueResolver)
      throws IOException {
    return flushBuffer(buffer, repository, valueResolver, false);
  }

  /**
   * Executes a complete Theorem 2 single-flight dual-epoch flush cycle against a specific pinned
   * {@link Tier0VectorDeltaBuffer} instance, holding its canonical per-bucket {@code flushLock}
   * across {@code beginFlush -> update/delete -> commitAndRefreshBlocking ->
   * completeFlush/abortFlush}.
   *
   * <p>
   * When the calling thread already holds {@code buffer.lockPathBWrite()}, {@code flushLock} is
   * acquired non-blockingly via {@code tryLock()} to preserve the strict lock hierarchy
   * ({@code flushLock -> pathBBarrierLock -> evictionLock}) and throw
   * {@link IllegalStateException} if another flusher is currently active.
   *
   * @param refreshIfEmpty if {@code true} and {@code E_active} is empty, still invokes
   *        {@link IndexRepository#commitAndRefreshBlocking()} while holding {@code flushLock}
   * @return {@code true} if a non-empty batch was flushed, {@code false} otherwise
   */
  public boolean flushBuffer(Tier0VectorDeltaBuffer<Object> buffer, IndexRepository repository,
      Function<Tier0VectorDeltaBuffer.DeltaEntry<Object>, Object> valueResolver,
      boolean refreshIfEmpty) throws IOException {
    Objects.requireNonNull(repository, "repository must not be null");
    Objects.requireNonNull(valueResolver, "valueResolver must not be null");
    if (buffer == null) {
      return false;
    }

    ReentrantLock flushLock = buffer.getFlushLock();
    if (buffer.isPathBWriteHeldByCurrentThread()) {
      if (!flushLock.tryLock()) {
        throw new IllegalStateException(
            "Flush already in progress for bucket " + buffer.getBucketId());
      }
    } else {
      flushLock.lock();
    }
    try {
      Tier0VectorDeltaBuffer.FlushBatch<Object> batch = buffer.beginFlush();
      if (batch == null) {
        if (refreshIfEmpty) {
          repository.commitAndRefreshBlocking();
        }
        return false;
      }

      boolean completed = false;
      try {
        for (Tier0VectorDeltaBuffer.DeltaEntry<Object> entry : batch.getEntries().values()) {
          if (entry.isTombstone()) {
            repository.delete(entry.getKey());
          } else {
            Object value = valueResolver.apply(entry);
            if (value != null) {
              repository.update(entry.getKey(), value);
            } else {
              repository.delete(entry.getKey());
            }
          }
        }
        repository.commitAndRefreshBlocking();
        buffer.completeFlush(batch.getEpoch());
        completed = true;
        return true;
      } finally {
        if (!completed) {
          buffer.abortFlush(batch.getEpoch());
        }
      }
    } finally {
      flushLock.unlock();
    }
  }

  static String normalizeRegionPath(String regionPath) {
    Objects.requireNonNull(regionPath, "regionPath must not be null");
    return regionPath.startsWith(SEPARATOR) ? regionPath : SEPARATOR + regionPath;
  }

  private static final class IndexKey {
    private final String regionPath;
    private final String indexName;

    IndexKey(String regionPath, String indexName) {
      this.regionPath = regionPath;
      this.indexName = Objects.requireNonNull(indexName, "indexName must not be null");
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof IndexKey)) {
        return false;
      }
      IndexKey that = (IndexKey) o;
      return regionPath.equals(that.regionPath) && indexName.equals(that.indexName);
    }

    @Override
    public int hashCode() {
      return Objects.hash(regionPath, indexName);
    }
  }

  /**
   * Per-bucket true flush-cycle sample measured around AEQ commit/refresh and prior to Tier-0
   * eviction.
   */
  public static final class FlushCycleSample {
    private final int bucketId;
    private final int batchSize;
    private final int preEvictTier0Size;
    private final long flushDurationNanos;
    private final long recordedAtNanos;

    public FlushCycleSample(int bucketId, int batchSize, int preEvictTier0Size,
        long flushDurationNanos, long recordedAtNanos) {
      this.bucketId = bucketId;
      this.batchSize = batchSize;
      this.preEvictTier0Size = preEvictTier0Size;
      this.flushDurationNanos = flushDurationNanos;
      this.recordedAtNanos = recordedAtNanos;
    }

    public int getBucketId() {
      return bucketId;
    }

    public int getBatchSize() {
      return batchSize;
    }

    public int getPreEvictTier0Size() {
      return preEvictTier0Size;
    }

    public long getFlushDurationNanos() {
      return flushDurationNanos;
    }

    public long getRecordedAtNanos() {
      return recordedAtNanos;
    }
  }

  private static final class FlushCycleRing {
    private final FlushCycleSample[] ring;
    private int head;
    private int size;

    FlushCycleRing(int capacity) {
      this.ring = new FlushCycleSample[capacity];
    }

    synchronized void record(FlushCycleSample sample) {
      int tail = (head + size) % ring.length;
      ring[tail] = sample;
      if (size == ring.length) {
        head = (head + 1) % ring.length;
      } else {
        size++;
      }
    }

    synchronized List<FlushCycleSample> drain() {
      if (size == 0) {
        return Collections.emptyList();
      }
      List<FlushCycleSample> out = new ArrayList<>(size);
      for (int i = 0; i < size; i++) {
        out.add(ring[(head + i) % ring.length]);
      }
      Arrays.fill(ring, null);
      head = 0;
      size = 0;
      return out;
    }

    synchronized void clear() {
      if (size > 0) {
        Arrays.fill(ring, null);
        head = 0;
        size = 0;
      }
    }
  }
}
