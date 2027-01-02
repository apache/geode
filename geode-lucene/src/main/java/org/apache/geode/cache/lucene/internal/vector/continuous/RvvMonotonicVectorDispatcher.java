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

package org.apache.geode.cache.lucene.internal.vector.continuous;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.logging.log4j.Logger;

import org.apache.geode.cache.EntryEvent;
import org.apache.geode.cache.Region;
import org.apache.geode.internal.cache.BucketRegion;
import org.apache.geode.internal.cache.CachedDeserializable;
import org.apache.geode.internal.cache.EntryEventImpl;
import org.apache.geode.internal.cache.PartitionedRegion;
import org.apache.geode.internal.cache.RegionEntry;
import org.apache.geode.internal.cache.Token;
import org.apache.geode.internal.cache.versions.RegionVersionVector;
import org.apache.geode.internal.cache.versions.VersionSource;
import org.apache.geode.internal.cache.versions.VersionStamp;
import org.apache.geode.internal.cache.versions.VersionTag;
import org.apache.geode.logging.internal.log4j.api.LogService;

/**
 * Server-side Region Version Vector (RVV) monotonic continuous vector dispatcher implementing
 * Theorem 3 (At-Least-Once Completeness &amp; Idempotent Deduplication Under Primary Failover).
 *
 * <p>
 * Key responsibilities:
 * <ul>
 * <li>Stamps outgoing {@link ContinuousVectorEvent}s with {@code (bucketId, memberId,
 * regionVersion)} sourced from Apache Geode's {@link VersionTag}, {@link VersionStamp}, and
 * {@link RegionVersionVector}.</li>
 * <li>Maintains a per-bucket replayable delta tail buffer on primaries and secondaries bounded by
 * checkpoint {@code V_ckpt[b, m] <= V_client[b, m]}.</li>
 * <li>On primary failover ({@link #onPrimaryPromotion}), replays all uncheckpointed tail mutations
 * with {@code v_{b,m} > V_ckpt[b, m]} in strictly ascending {@code regionVersion} order per
 * {@code memberId}, merging authentic replicated entries from Geode's promoted
 * {@link BucketRegion}.</li>
 * </ul>
 */
public class RvvMonotonicVectorDispatcher {

  private static final Logger logger = LogService.getLogger();
  public static final int DEFAULT_MAX_TAIL_PER_STREAM = 100_000;
  /**
   * Default per-{@code (bucketId, memberId)} mutation stride between lightweight RVV watermark
   * heartbeats ({@code O(1/H)} per connection, independent of subscription count {@code M}). Set
   * to {@code 0} to disable heartbeats.
   */
  public static final int DEFAULT_HEARTBEAT_INTERVAL_EVENTS = 64;
  /**
   * Default bounded per-{@code (bucketId, memberId)} out-of-order version holdback window before a
   * missing hole is skipped to prevent indefinite stalling under aborted writes.
   */
  public static final int DEFAULT_MAX_HOLDBACK_GAP = 128;
  /**
   * Default bounded per-{@code (bucketId, memberId)} maximum holdback age (milliseconds) before a
   * persistent missing predecessor version gap is closed and marked resync-required so contiguous
   * dispatch and watermark checkpoints cannot stall indefinitely ({@code 0} disables age expiry).
   */
  public static final long DEFAULT_MAX_HOLDBACK_AGE_MILLIS = 5_000L;

  /**
   * Monotonic primary {@code canonicalTerm} stamped by a never-promoted original bucket primary.
   * Every primary promotion advances the bucket's term to {@code max(observed) + 1}; speculative
   * entries carry term {@code 0}.
   */
  public static final long INITIAL_CANONICAL_TERM = 1L;

  /**
   * Callback invoked whenever a per-{@code (bucketId, memberId)} holdback gap is force-closed due
   * to exceeding {@code maxHoldbackGap} or {@code maxHoldbackAgeMillis}, notifying listeners that
   * the skipped version hole requires subscriber resynchronization.
   */
  @FunctionalInterface
  public interface HoldbackGapListener {
    void onHoldbackGapClosed(int bucketId, String memberId, long expectedVersion,
        long resumedVersion, String reason);
  }

  /**
   * Callback invoked whenever a rejoining or reconnecting subscriber presents a client high-water
   * mark strictly below the stream's compacted replay-retention floor {@code V_floor[b, m]},
   * requiring a full snapshot resynchronization before continuity admission.
   */
  @FunctionalInterface
  public interface ReplayFloorResyncListener {
    void onReplayFloorResyncRequired(int bucketId, String memberId, long clientHighWater,
        long replayFloor);
  }

  /**
   * Callback invoked whenever a per-{@code (bucketId, memberId)} tail buffer exceeds
   * {@code maxTailPerStream} and must evict an un-checkpointed mutation, signaling that a client
   * behind the evicted version requires a full bucket resync.
   */
  @FunctionalInterface
  public interface TailOverflowListener {
    void onTailOverflow(int bucketId, String memberId, long evictedRegionVersion,
        long checkpointVersion, int maxTailPerStream);
  }

  /**
   * Immutable acknowledgement returned by a promotable backup replica (or aggregated across all
   * promotable backups {@code r in P(b)}) upon accepting a synchronous lower pin
   * {@code (V_floor, V_ckpt_lowered)}. Carries BOTH {@code backupFloor} ({@code V_floor^(r)}) and
   * {@code backupContiguousEnq} ({@code V_enq^(r)}) so the admitting primary computes the shared
   * durable replay frontier {@code V_enq_dur = min_{r in P(b)} V_enq^(r)} guaranteed to survive
   * post-admission primary crash.
   */
  public static final class LowerPinAck {
    private final int bucketId;
    private final String memberId;
    private final long backupFloor;
    private final long backupContiguousEnq;

    public LowerPinAck(int bucketId, String memberId, long backupFloor, long backupContiguousEnq) {
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.backupFloor = backupFloor;
      this.backupContiguousEnq = backupContiguousEnq;
    }

    public int getBucketId() {
      return bucketId;
    }

    public String getMemberId() {
      return memberId;
    }

    public long getBackupFloor() {
      return backupFloor;
    }

    public long getBackupContiguousEnq() {
      return backupContiguousEnq;
    }
  }

  /**
   * Result of {@link #admitAndReplayForReconnectWithResult} exposing admission status, replayed
   * events enqueued up to {@code V_enq^(local)} (atomically closing the replay-to-live handoff so
   * a surviving primary never skips versions in {@code (V_enq_dur, V_enq^(local)]} before attaching
   * live dispatch at {@code V_enq^(local) + 1}), and the shared durable replay frontier
   * {@code V_enq_dur = min(localContiguousEnq, min_{r in P(b)} V_enq^(r))} guaranteed to survive
   * a post-admission primary failure prior to replay dispatch.
   */
  public static final class ReconnectAdmissionResult {
    private final boolean admitted;
    private final List<ContinuousVectorEvent> replayedEvents;
    private final Map<String, Long> durableReplayFrontierByMember;
    private final Map<String, Long> localContiguousEnqByMember;

    public ReconnectAdmissionResult(boolean admitted, List<ContinuousVectorEvent> replayedEvents,
        Map<String, Long> durableReplayFrontierByMember,
        Map<String, Long> localContiguousEnqByMember) {
      this.admitted = admitted;
      this.replayedEvents = Collections.unmodifiableList(new ArrayList<>(replayedEvents));
      this.durableReplayFrontierByMember =
          Collections.unmodifiableMap(new HashMap<>(durableReplayFrontierByMember));
      this.localContiguousEnqByMember =
          Collections.unmodifiableMap(new HashMap<>(localContiguousEnqByMember));
    }

    public boolean isAdmitted() {
      return admitted;
    }

    public List<ContinuousVectorEvent> getReplayedEvents() {
      return replayedEvents;
    }

    public Map<String, Long> getDurableReplayFrontierByMember() {
      return durableReplayFrontierByMember;
    }

    public long getDurableReplayFrontier(String memberId) {
      return durableReplayFrontierByMember.getOrDefault(memberId, 0L);
    }

    /**
     * Convenience accessor returning the minimum durable replay frontier across all tracked
     * streams on this bucket (equal to {@link #getDurableReplayFrontier(String)} for single-stream
     * buckets), or {@code 0} if not admitted or no streams are tracked.
     */
    public long getDurableReplayFrontier() {
      if (!admitted || durableReplayFrontierByMember.isEmpty()) {
        return 0L;
      }
      long min = Long.MAX_VALUE;
      for (Long v : durableReplayFrontierByMember.values()) {
        if (v != null && v < min) {
          min = v;
        }
      }
      return min == Long.MAX_VALUE ? 0L : min;
    }

    public long getLocalContiguousEnq(String memberId) {
      return localContiguousEnqByMember.getOrDefault(memberId, 0L);
    }
  }

  /**
   * Synchronous replication hook invoked on the primary strictly BEFORE live dispatch or mutation
   * acknowledgement to replicate the primary-authoritative canonical {@code admissionMatches} and
   * {@code subscriptionGeneration} for {@code (bucketId, memberId, regionVersion)} to backup
   * replicas, overwriting any speculative local backup capture under concurrent subscription churn.
   */
  @FunctionalInterface
  public interface CanonicalAdmissionMatchReplicator {
    void replicateCanonicalAdmissionMatches(int bucketId, String memberId, long regionVersion,
        List<ChordalVoronoiRouter.MatchResult> canonicalMatches, long subscriptionGeneration);

    /**
     * Term-stamped variant always invoked by the dispatcher. Legacy (term-less) replicators drop
     * {@code canonicalTerm}; {@link TermFencedCanonicalAdmissionMatchReplicator} implementations
     * forward it to
     * {@link RvvMonotonicVectorDispatcher#applyReplicatedCanonicalAdmissionMatches(int, String, long, List, long, long)}
     * on every surviving promotable backup so Rule 1 term fencing applies.
     */
    default void replicateCanonicalAdmissionMatches(int bucketId, String memberId,
        long regionVersion, List<ChordalVoronoiRouter.MatchResult> canonicalMatches,
        long subscriptionGeneration, long canonicalTerm) {
      replicateCanonicalAdmissionMatches(bucketId, memberId, regionVersion, canonicalMatches,
          subscriptionGeneration);
    }
  }

  /**
   * Term-fenced {@link CanonicalAdmissionMatchReplicator}: synchronously replicates the canonical
   * decision {@code (canonicalMatches, subscriptionGeneration, canonicalTerm)} for
   * {@code (bucketId, memberId, regionVersion)} to ALL surviving promotable backups and returns
   * only
   * after every backup applied it (or throws, aborting dispatch / promotion publication).
   */
  @FunctionalInterface
  public interface TermFencedCanonicalAdmissionMatchReplicator
      extends CanonicalAdmissionMatchReplicator {
    @Override
    default void replicateCanonicalAdmissionMatches(int bucketId, String memberId,
        long regionVersion, List<ChordalVoronoiRouter.MatchResult> canonicalMatches,
        long subscriptionGeneration) {
      replicateCanonicalAdmissionMatches(bucketId, memberId, regionVersion, canonicalMatches,
          subscriptionGeneration, 0L);
    }

    @Override
    void replicateCanonicalAdmissionMatches(int bucketId, String memberId, long regionVersion,
        List<ChordalVoronoiRouter.MatchResult> canonicalMatches, long subscriptionGeneration,
        long canonicalTerm);
  }

  /**
   * Synchronous replication hook invoked strictly BEFORE releasing reconnect replay batches to
   * durably replicate the lower-pinned {@code (V_floor, V_ckpt_lowered)} pair and enrolled
   * subscriber ID to backup replicas. If replication throws (e.g., primary death prior to the
   * lower-pin durability point or {@link ReplayFloorExceededException} because a backup already
   * compacted past {@code V_client}), replay release is aborted atomically.
   */
  @FunctionalInterface
  public interface CheckpointPinReplicator {
    void replicateFloorAndCheckpointPin(int bucketId, String memberId, String subscriberId,
        long replayFloor, long checkpointVersion);

    /**
     * Replicates the lower pin to all promotable backups and returns the aggregated
     * {@link LowerPinAck} carrying {@code (maxBackupFloor, minBackupContiguousEnq)} across
     * {@code P(b)}, or {@code null} when a legacy replicator does not return backup frontiers.
     */
    default LowerPinAck replicateFloorAndCheckpointPinWithAck(int bucketId, String memberId,
        String subscriberId, long replayFloor, long checkpointVersion) {
      replicateFloorAndCheckpointPin(bucketId, memberId, subscriberId, replayFloor,
          checkpointVersion);
      return null;
    }

    /**
     * Session-epoch-aware variant replicating the bumped client {@code sessionEpoch} alongside
     * {@code (V_floor, V_ckpt_lowered)} so promoted backups also reject delayed stale-epoch ACKs.
     */
    default LowerPinAck replicateFloorAndCheckpointPinWithAck(int bucketId, String memberId,
        String subscriberId, long replayFloor, long checkpointVersion, long sessionEpoch) {
      return replicateFloorAndCheckpointPinWithAck(bucketId, memberId, subscriberId, replayFloor,
          checkpointVersion);
    }
  }

  /**
   * Functional {@link CheckpointPinReplicator} specialization returning {@link LowerPinAck}
   * carrying both {@code backupFloor} and {@code backupContiguousEnq} so reconnect admission
   * computes the exact shared durable replay frontier {@code V_enq_dur}.
   */
  @FunctionalInterface
  public interface AckCheckpointPinReplicator extends CheckpointPinReplicator {
    @Override
    default void replicateFloorAndCheckpointPin(int bucketId, String memberId, String subscriberId,
        long replayFloor, long checkpointVersion) {
      replicateFloorAndCheckpointPinWithAck(bucketId, memberId, subscriberId, replayFloor,
          checkpointVersion);
    }

    @Override
    LowerPinAck replicateFloorAndCheckpointPinWithAck(int bucketId, String memberId,
        String subscriberId, long replayFloor, long checkpointVersion);
  }

  /**
   * Thrown by a backup replica (via {@link #applyReplicatedLowerPinOrThrow}) when it has already
   * compacted past the reconnecting subscriber's {@code V_client} ({@code V_floor^(backup) >
   * V_client}), instructing the primary to abort reconnect admission deterministically into
   * {@code RESYNC_REQUIRED} rather than promising a replay that a promotable successor cannot
   * satisfy.
   */
  public static final class ReplayFloorExceededException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final int bucketId;
    private final String memberId;
    private final long clientHighWater;
    private final long backupFloor;

    public ReplayFloorExceededException(int bucketId, String memberId, long clientHighWater,
        long backupFloor) {
      super("Backup replica already compacted past V_client=" + clientHighWater + " (V_floor="
          + backupFloor + ") on bucket=" + bucketId + ", member=" + memberId);
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.clientHighWater = clientHighWater;
      this.backupFloor = backupFloor;
    }

    public int getBucketId() {
      return bucketId;
    }

    public String getMemberId() {
      return memberId;
    }

    public long getClientHighWater() {
      return clientHighWater;
    }

    public long getBackupFloor() {
      return backupFloor;
    }
  }

  /**
   * Immutable mutation record stored in a bucket's replayable delta tail buffer.
   *
   * <p>
   * When admitted via {@link #onBucketMutation}, each {@code TailMutation} retains an immutable
   * snapshot of its admission match set ({@link #getAdmissionMatches()}, computed under
   * {@link ChordalVoronoiRouter}'s linearizable read lock at admission time on both primary and
   * backup replicas). Promoted-backup and reconnect replay reuse this immutable admission match
   * set directly so persistent subscribers observe the exact admission-time tuple set
   * {@code (subscriptionId, key, similarityScore, bucketId, memberId, regionVersion, entryVersion,
   * timestamp)} regardless of intervening {@code addSubscription}/{@code removeSubscription} churn
   * between admission and replay. Subscription mutations linearize strictly with respect to
   * mutation admission: subscriptions added before admission appear in the admission match set;
   * subscriptions added after admission appear only on subsequent mutations; subscriptions removed
   * after admission remain in already-admitted tail entries for faithful replay.
   */
  public static final class TailMutation {
    /**
     * Explicit confirmation state of a retained {@link TailMutation}'s admission match set:
     * <ul>
     * <li>{@link #SPECULATIVE}: locally computed on a backup replica upon bucket entry replication
     * before receiving the primary's authoritative canonical match set.</li>
     * <li>{@link #CANONICAL}: primary-authoritative match set confirmed on primary (and replicated
     * synchronously to all {@code rf} backups strictly BEFORE live dispatch and mutation ACK), or
     * finalized by a promoted backup on a pre-dispatch/pre-ACK primary crash.</li>
     * </ul>
     */
    public enum AdmissionMatchState {
      SPECULATIVE,
      CANONICAL
    }

    private static final float[] NO_VECTOR_MARKER = new float[0];

    private final Object key;
    private final float[] normalizedVector;
    private final int bucketId;
    private final String memberId;
    private final long regionVersion;
    private final int entryVersion;
    private final long timestamp;
    private final boolean nonMatchingMarker;
    private final List<ChordalVoronoiRouter.MatchResult> admissionMatches;
    private final long subscriptionGeneration;
    private final boolean canonicalAdmissionMatches;
    /**
     * Monotonic primary term {@code canonicalTerm >= 0} under which this entry's canonical decision
     * was made ({@code 0} for speculative entries or legacy term-less canonical decisions).
     */
    private final long canonicalTerm;

    public TailMutation(Object key, float[] normalizedVector, int bucketId, String memberId,
        long regionVersion, int entryVersion, long timestamp) {
      this(key, normalizedVector, bucketId, memberId, regionVersion, entryVersion, timestamp, null,
          0L, false);
    }

    public TailMutation(Object key, float[] normalizedVector, int bucketId, String memberId,
        long regionVersion, int entryVersion, long timestamp,
        List<ChordalVoronoiRouter.MatchResult> admissionMatches) {
      this(key, normalizedVector, bucketId, memberId, regionVersion, entryVersion, timestamp,
          admissionMatches, 0L, false);
    }

    public TailMutation(Object key, float[] normalizedVector, int bucketId, String memberId,
        long regionVersion, int entryVersion, long timestamp,
        List<ChordalVoronoiRouter.MatchResult> admissionMatches, long subscriptionGeneration,
        boolean canonicalAdmissionMatches) {
      this(key, normalizedVector, bucketId, memberId, regionVersion, entryVersion, timestamp,
          admissionMatches, subscriptionGeneration, canonicalAdmissionMatches, 0L);
    }

    /**
     * Creates a retained tail entry whose (canonical) admission decision is stamped with the
     * monotonic primary term {@code canonicalTerm} (ignored and forced to {@code 0} for speculative
     * entries).
     */
    public TailMutation(Object key, float[] normalizedVector, int bucketId, String memberId,
        long regionVersion, int entryVersion, long timestamp,
        List<ChordalVoronoiRouter.MatchResult> admissionMatches, long subscriptionGeneration,
        boolean canonicalAdmissionMatches, long canonicalTerm) {
      if (memberId == null || memberId.isEmpty()) {
        throw new IllegalArgumentException("memberId must not be null or empty");
      }
      if (regionVersion <= 0L) {
        throw new IllegalArgumentException("regionVersion must be > 0, got: " + regionVersion);
      }
      this.key = key;
      this.normalizedVector =
          Objects.requireNonNull(normalizedVector, "normalizedVector must not be null");
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.regionVersion = regionVersion;
      this.entryVersion = entryVersion;
      this.timestamp = timestamp;
      this.nonMatchingMarker = false;
      this.admissionMatches = admissionMatches == null
          ? null
          : Collections.unmodifiableList(new ArrayList<>(admissionMatches));
      this.subscriptionGeneration = Math.max(0L, subscriptionGeneration);
      this.canonicalAdmissionMatches = canonicalAdmissionMatches && admissionMatches != null;
      this.canonicalTerm = this.canonicalAdmissionMatches ? Math.max(0L, canonicalTerm) : 0L;
    }

    private TailMutation(int bucketId, String memberId, long regionVersion, long timestamp) {
      if (memberId == null || memberId.isEmpty()) {
        throw new IllegalArgumentException("memberId must not be null or empty");
      }
      if (regionVersion <= 0L) {
        throw new IllegalArgumentException("regionVersion must be > 0, got: " + regionVersion);
      }
      this.key = null;
      this.normalizedVector = NO_VECTOR_MARKER;
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.regionVersion = regionVersion;
      this.entryVersion = 0;
      this.timestamp = timestamp;
      this.nonMatchingMarker = true;
      this.admissionMatches = Collections.emptyList();
      this.subscriptionGeneration = 0L;
      this.canonicalAdmissionMatches = true;
      this.canonicalTerm = 0L;
    }

    /**
     * Returns an immutable copy of this {@code TailMutation} whose speculative local match set has
     * been overwritten by the primary-authoritative canonical match set and subscription
     * generation, retaining this entry's current {@code canonicalTerm} (legacy term-less path).
     */
    TailMutation withCanonicalAdmissionMatches(
        List<ChordalVoronoiRouter.MatchResult> canonicalMatches, long subGen) {
      return withCanonicalAdmissionMatches(canonicalMatches, subGen, canonicalTerm);
    }

    /**
     * Returns an immutable copy of this {@code TailMutation} carrying the canonical decision
     * {@code (canonicalMatches, subGen)} stamped with monotonic primary term {@code term}.
     */
    TailMutation withCanonicalAdmissionMatches(
        List<ChordalVoronoiRouter.MatchResult> canonicalMatches, long subGen, long term) {
      if (nonMatchingMarker) {
        return this;
      }
      List<ChordalVoronoiRouter.MatchResult> safeMatches =
          canonicalMatches == null ? Collections.emptyList() : canonicalMatches;
      return new TailMutation(key, normalizedVector, bucketId, memberId, regionVersion,
          entryVersion, timestamp, safeMatches, subGen, true, term);
    }

    static TailMutation nonMatchingMarker(int bucketId, String memberId, long regionVersion,
        long timestamp) {
      return new TailMutation(bucketId, memberId, regionVersion, timestamp);
    }

    boolean isNonMatchingMarker() {
      return nonMatchingMarker;
    }

    public boolean hasAdmissionMatches() {
      return admissionMatches != null;
    }

    /**
     * Returns {@code true} iff this mutation's admission match set is confirmed
     * {@link AdmissionMatchState#CANONICAL} (either computed on the primary, replicated via
     * {@link #applyReplicatedCanonicalAdmissionMatches}, or finalized on primary promotion).
     */
    public boolean isCanonicalConfirmed() {
      return canonicalAdmissionMatches;
    }

    public boolean isCanonicalAdmissionMatches() {
      return isCanonicalConfirmed();
    }

    public AdmissionMatchState getAdmissionMatchState() {
      return canonicalAdmissionMatches ? AdmissionMatchState.CANONICAL
          : AdmissionMatchState.SPECULATIVE;
    }

    public long getSubscriptionGeneration() {
      return subscriptionGeneration;
    }

    /**
     * Returns the monotonic primary term under which this entry's canonical decision was made
     * ({@code 0} for {@link AdmissionMatchState#SPECULATIVE} entries).
     */
    public long getCanonicalTerm() {
      return canonicalTerm;
    }

    /**
     * Returns the immutable admission-time routing match set captured when this mutation was
     * admitted (or an empty list if this record was constructed from a state snapshot without a
     * pre-computed match set, in which case {@link #hasAdmissionMatches()} is {@code false}).
     */
    public List<ChordalVoronoiRouter.MatchResult> getAdmissionMatches() {
      return admissionMatches == null ? Collections.emptyList() : admissionMatches;
    }

    List<ChordalVoronoiRouter.MatchResult> getAdmissionMatchesUnsafe() {
      return admissionMatches;
    }

    public Object getKey() {
      return key;
    }

    public float[] getNormalizedVector() {
      return normalizedVector.clone();
    }

    float[] getNormalizedVectorUnsafe() {
      return normalizedVector;
    }

    public int getBucketId() {
      return bucketId;
    }

    public String getMemberId() {
      return memberId;
    }

    public long getRegionVersion() {
      return regionVersion;
    }

    public int getEntryVersion() {
      return entryVersion;
    }

    public long getTimestamp() {
      return timestamp;
    }
  }

  /**
   * Extracted RVV coordinate metadata from a Geode {@link EntryEvent}.
   */
  public static final class ExtractedRvvStamp {
    private final int bucketId;
    private final String memberId;
    private final long regionVersion;
    private final int entryVersion;
    private final boolean primary;

    public ExtractedRvvStamp(int bucketId, String memberId, long regionVersion, int entryVersion,
        boolean primary) {
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.regionVersion = regionVersion;
      this.entryVersion = entryVersion;
      this.primary = primary;
    }

    public int getBucketId() {
      return bucketId;
    }

    public String getMemberId() {
      return memberId;
    }

    public long getRegionVersion() {
      return regionVersion;
    }

    public int getEntryVersion() {
      return entryVersion;
    }

    public boolean isPrimary() {
      return primary;
    }
  }

  private static final class PendingDispatchBatch {
    final List<ContinuousVectorEvent> events;
    final ContinuousVectorEventSink targetSink;
    final Runnable barrierAction;

    PendingDispatchBatch(List<ContinuousVectorEvent> events, ContinuousVectorEventSink targetSink) {
      this.events = events;
      this.targetSink = targetSink;
      this.barrierAction = null;
    }

    PendingDispatchBatch(Runnable barrierAction) {
      this.events = Collections.emptyList();
      this.targetSink = null;
      this.barrierAction = barrierAction;
    }
  }

  private static final class CanonicalMatchRecord {
    final List<ChordalVoronoiRouter.MatchResult> matches;
    final long subscriptionGeneration;
    final long canonicalTerm;

    CanonicalMatchRecord(List<ChordalVoronoiRouter.MatchResult> matches,
        long subscriptionGeneration, long canonicalTerm) {
      this.matches = matches == null ? Collections.emptyList()
          : Collections.unmodifiableList(new ArrayList<>(matches));
      this.subscriptionGeneration = Math.max(0L, subscriptionGeneration);
      this.canonicalTerm = Math.max(0L, canonicalTerm);
    }
  }

  /** Outcome of applying a replicated canonical decision on a backup replica. */
  enum CanonicalApplyOutcome {
    /** Installed onto an already-buffered tail / holdback entry. */
    UPDATED_IN_PLACE,
    /** Staged in {@code pendingCanonicalMatchesByMember} until the bucket entry arrives. */
    STAGED,
    /** Rejected: strictly lower {@code canonicalTerm} than the retained canonical decision. */
    REJECTED_STALE_TERM,
    /** Ignored: same {@code canonicalTerm} canonical decision already retained (idempotent). */
    DUPLICATE_TERM,
    /** Ignored: {@code regionVersion <= V_floor}. */
    BELOW_FLOOR
  }

  private static final class BucketState {
    /**
     * Highest monotonic primary term observed for this bucket (own promotions and replicated
     * canonical decisions). A never-promoted original primary stamps
     * {@link #INITIAL_CANONICAL_TERM}.
     */
    volatile long canonicalTerm = INITIAL_CANONICAL_TERM;
    /**
     * Term under which this replica currently acts as PROMOTED primary ({@code 0} if never
     * promoted). Inherited canonical entries with {@code canonicalTerm < promotedPrimaryTerm} must
     * be re-published to all surviving backups before being exposed (Rule 2).
     */
    long promotedPrimaryTerm = 0L;
    final Map<String, TreeMap<Long, TailMutation>> tailByMember = new HashMap<>();
    final Map<String, TreeMap<Long, CanonicalMatchRecord>> pendingCanonicalMatchesByMember =
        new HashMap<>();
    final Map<String, Long> checkpointByMember = new HashMap<>();
    final Map<String, Long> replayFloorByMember = new HashMap<>();
    final Map<String, Map<String, Long>> subscriberAcksByMember = new HashMap<>();
    final Map<String, Long> subscriberSessionEpochBySubscriber = new HashMap<>();
    long currentSessionEpoch = 0L;
    final Map<String, AtomicLong> fallbackVersionByMember = new HashMap<>();
    final Map<String, Long> eventsSinceHeartbeatByMember = new HashMap<>();
    final Map<String, Long> oldestUncoveredMutationTimeMsByMember = new HashMap<>();
    final Map<String, Long> nextExpectedVersionByMember = new HashMap<>();
    final Map<String, TreeMap<Long, TailMutation>> holdbackByMember = new HashMap<>();
    final Map<String, Long> holdbackGapStartTimeMsByMember = new HashMap<>();
    final Map<String, Long> lastDispatchedVersionByMember = new HashMap<>();
    final ConcurrentHashMap<String, Long> lastSinkDeliveredVersionByMember =
        new ConcurrentHashMap<>();
    final List<TailMutation> pendingLiveMutations = new ArrayList<>();
    final ConcurrentLinkedQueue<PendingDispatchBatch> pendingDispatchBatches =
        new ConcurrentLinkedQueue<>();
    final AtomicBoolean dispatchDraining = new AtomicBoolean(false);
    volatile Thread drainOwnerThread = null;
    int pendingAsyncPromotions = 0;

    synchronized boolean shouldEmitPeriodicHeartbeat(String memberId, int interval) {
      return shouldEmitPeriodicHeartbeat(memberId, interval, System.currentTimeMillis());
    }

    synchronized boolean shouldEmitPeriodicHeartbeat(String memberId, int interval,
        long mutationTimestampMs) {
      if (interval <= 0) {
        return false;
      }
      long prev = eventsSinceHeartbeatByMember.getOrDefault(memberId, 0L);
      long next = prev + 1L;
      if (next >= interval) {
        eventsSinceHeartbeatByMember.put(memberId, 0L);
        oldestUncoveredMutationTimeMsByMember.put(memberId, 0L);
        return true;
      }
      if (prev == 0L) {
        long firstTs = mutationTimestampMs > 0L ? mutationTimestampMs : System.currentTimeMillis();
        oldestUncoveredMutationTimeMsByMember.put(memberId, firstTs);
      }
      eventsSinceHeartbeatByMember.put(memberId, next);
      return false;
    }

    synchronized void resetHeartbeatCounter(String memberId) {
      eventsSinceHeartbeatByMember.put(memberId, 0L);
      oldestUncoveredMutationTimeMsByMember.put(memberId, 0L);
    }

    /**
     * Ensures that whenever a reconnect lower-pin or recovery leaves a contiguous uncheckpointed
     * resident suffix {@code (V_ckpt[b, m], V_contig[b, m]]}, the uncovered-event count and
     * {@code oldestUncoveredMutationTimeMs} are initialized (anchored to the oldest resident entry
     * above {@code V_ckpt}, clamped to {@code nowMs}) so the age-bounded heartbeat deadline
     * {@code Delta_hb} holds unconditionally even if an earlier heartbeat already reset the
     * counter.
     */
    synchronized void ensureUncoveredHeartbeatTimerInitialized(String memberId, long nowMs,
        boolean enforceContiguous) {
      long ckpt = checkpointByMember.getOrDefault(memberId, 0L);
      long contig = getContiguousHeadVersion(memberId, enforceContiguous);
      if (contig <= ckpt) {
        return;
      }
      long prevPending = eventsSinceHeartbeatByMember.getOrDefault(memberId, 0L);
      if (prevPending <= 0L) {
        eventsSinceHeartbeatByMember.put(memberId, contig - ckpt);
      }
      long anchorTs = nowMs > 0L ? nowMs : System.currentTimeMillis();
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      if (stream != null && !stream.isEmpty()) {
        Map.Entry<Long, TailMutation> firstUnckpt = stream.higherEntry(ckpt);
        if (firstUnckpt != null && firstUnckpt.getValue().timestamp > 0L) {
          anchorTs = Math.min(anchorTs, firstUnckpt.getValue().timestamp);
        }
      }
      // Strictly monotone anchor: never move oldestUncoveredMutationTimeMs forward to nowMs
      // across reconnect or lower-pin, and pull earlier if a lower pin exposes an older entry.
      long existingOldest = oldestUncoveredMutationTimeMsByMember.getOrDefault(memberId, 0L);
      long monotoneOldest = existingOldest > 0L ? Math.min(existingOldest, anchorTs) : anchorTs;
      oldestUncoveredMutationTimeMsByMember.put(memberId, monotoneOldest);
    }

    synchronized long getOldestUncoveredMutationTimeMs(String memberId) {
      return oldestUncoveredMutationTimeMsByMember.getOrDefault(memberId, 0L);
    }

    synchronized boolean wouldOverflow(String memberId, long regionVersion, int maxTailPerStream) {
      long floor = replayFloorByMember.getOrDefault(memberId, 0L);
      if (regionVersion <= floor) {
        return false;
      }
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      if (stream == null) {
        return maxTailPerStream <= 0;
      }
      return !stream.containsKey(regionVersion) && (stream.size() + 1 > maxTailPerStream);
    }

    synchronized long getStreamHeadVersion(String memberId) {
      long head = lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      if (stream != null && !stream.isEmpty()) {
        head = Math.max(head, stream.lastKey());
      }
      head = Math.max(head, replayFloorByMember.getOrDefault(memberId, 0L));
      head = Math.max(head, checkpointByMember.getOrDefault(memberId, 0L));
      return head;
    }

    /**
     * Returns {@code V_enq[b, m]} (contiguous admitted/enqueued frontier, aliased as
     * {@code V_contig[b, m]}): the highest contiguous recoverable version admitted into the
     * per-bucket FIFO with zero holes in {@code (V_floor[b, m], V_enq[b, m]]}. When an active
     * holdback gap exists, strictly equals {@code max(V_floor, nextExpectedVersion - 1)} so
     * physical entries strictly above {@code V_enq} are unconditionally bounded by
     * {@code maxHoldbackGap = 128} independent of async FIFO dispatch backlog ({@code V_disp}),
     * and reconnect replay sets {@code V_S = V_enq} ahead of live handoff at {@code V_enq + 1}.
     */
    synchronized long getContiguousHeadVersion(String memberId, boolean enforceContiguous) {
      long floor = replayFloorByMember.getOrDefault(memberId, 0L);
      long lastEnqueued = lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      if (!enforceContiguous) {
        long head = Math.max(floor, lastEnqueued);
        if (stream != null && !stream.isEmpty()) {
          head = Math.max(head, stream.lastKey());
        }
        return head;
      }
      TreeMap<Long, TailMutation> held = holdbackByMember.get(memberId);
      if (held != null && !held.isEmpty()) {
        long nextExpected = nextExpectedVersionByMember.getOrDefault(memberId, 1L);
        return Math.max(floor, nextExpected - 1L);
      }
      long contig = Math.max(floor, lastEnqueued);
      if (stream != null && !stream.isEmpty()) {
        for (Long v : stream.tailMap(contig, false).keySet()) {
          if (v == contig + 1L) {
            contig = v;
          } else {
            break;
          }
        }
      }
      return contig;
    }

    /**
     * Returns {@code V_canon[b, m]} (durable canonical frontier): the highest contiguous version
     * above {@code V_floor[b, m]} whose admission match set is confirmed
     * {@link TailMutation.AdmissionMatchState#CANONICAL}, stopping strictly before any
     * {@link TailMutation.AdmissionMatchState#SPECULATIVE} entry or open holdback gap.
     */
    synchronized long getDurableCanonicalFrontier(String memberId, boolean enforceContiguous) {
      long floor = replayFloorByMember.getOrDefault(memberId, 0L);
      long lastEnqueued = lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      long frontier = Math.max(floor, lastEnqueued);
      if (!enforceContiguous) {
        if (stream != null && !stream.isEmpty()) {
          for (Map.Entry<Long, TailMutation> entry : stream.tailMap(frontier, false).entrySet()) {
            if (isDurablyCanonicalLocked(entry.getValue())) {
              frontier = entry.getKey();
            } else {
              break;
            }
          }
        }
        return frontier;
      }
      TreeMap<Long, TailMutation> held = holdbackByMember.get(memberId);
      long ceiling = Long.MAX_VALUE;
      if (held != null && !held.isEmpty()) {
        long nextExpected = nextExpectedVersionByMember.getOrDefault(memberId, 1L);
        ceiling = Math.max(floor, nextExpected - 1L);
        if (frontier > ceiling) {
          return ceiling;
        }
      }
      if (stream != null && !stream.isEmpty()) {
        for (Map.Entry<Long, TailMutation> entry : stream.tailMap(frontier, false).entrySet()) {
          long v = entry.getKey();
          if (v == frontier + 1L && v <= ceiling && isDurablyCanonicalLocked(entry.getValue())) {
            frontier = v;
          } else {
            break;
          }
        }
      }
      return frontier;
    }

    /**
     * Rule 2 publication guard for {@code V_canon}: on a promoted primary (term
     * {@code promotedPrimaryTerm > 0}) an inherited canonical entry counts toward the durable
     * canonical frontier only once it has been re-published to all surviving promotable backups
     * under the promoted term ({@code canonicalTerm >= promotedPrimaryTerm}).
     */
    private boolean isDurablyCanonicalLocked(TailMutation mutation) {
      if (!mutation.isCanonicalConfirmed()) {
        return false;
      }
      return mutation.isNonMatchingMarker() || promotedPrimaryTerm <= 0L
          || mutation.getCanonicalTerm() >= promotedPrimaryTerm;
    }

    long getSinkDeliveredVersion(String memberId) {
      return lastSinkDeliveredVersionByMember.getOrDefault(memberId, 0L);
    }

    synchronized void removeSubscriberAckForMember(String subscriberId, String memberId) {
      Map<String, Long> acks = subscriberAcksByMember.get(memberId);
      if (acks != null) {
        acks.remove(subscriberId);
      }
    }

    synchronized List<Long> append(TailMutation mutation, int maxTailPerStream) {
      long floor = replayFloorByMember.getOrDefault(mutation.memberId, 0L);
      if (mutation.regionVersion <= floor) {
        return Collections.emptyList();
      }
      TreeMap<Long, CanonicalMatchRecord> pendingCanonical =
          pendingCanonicalMatchesByMember.get(mutation.memberId);
      if (pendingCanonical != null && !mutation.isNonMatchingMarker()) {
        CanonicalMatchRecord canonical = pendingCanonical.get(mutation.regionVersion);
        if (canonical != null && (!mutation.isCanonicalAdmissionMatches()
            || canonical.canonicalTerm > mutation.getCanonicalTerm())) {
          pendingCanonical.remove(mutation.regionVersion);
          mutation = mutation.withCanonicalAdmissionMatches(canonical.matches,
              canonical.subscriptionGeneration, canonical.canonicalTerm);
        }
      }
      TreeMap<Long, TailMutation> stream =
          tailByMember.computeIfAbsent(mutation.memberId, ignored -> new TreeMap<>());
      TailMutation existing = stream.get(mutation.regionVersion);
      if (existing == null) {
        stream.put(mutation.regionVersion, mutation);
      } else if (mutation.isCanonicalAdmissionMatches()
          && (!existing.isCanonicalAdmissionMatches()
              || mutation.getCanonicalTerm() > existing.getCanonicalTerm())) {
        // Rule 1: canonical-to-canonical replacement only under a strictly higher canonicalTerm
        stream.put(mutation.regionVersion, mutation);
      }
      List<Long> evictedVersions = null;
      while (stream.size() > maxTailPerStream) {
        Map.Entry<Long, TailMutation> evicted = stream.pollFirstEntry();
        if (evicted != null) {
          replayFloorByMember.merge(mutation.memberId, evicted.getKey(), Math::max);
          if (pendingCanonical != null) {
            pendingCanonical.headMap(evicted.getKey(), true).clear();
          }
          if (evictedVersions == null) {
            evictedVersions = new ArrayList<>(2);
          }
          evictedVersions.add(evicted.getKey());
        }
      }
      return evictedVersions == null ? Collections.emptyList() : evictedVersions;
    }

    /**
     * Legacy term-less canonical application (unconditional overwrite, retaining each entry's
     * existing {@code canonicalTerm}). Prefer the term-fenced
     * {@link #applyCanonicalAdmissionMatches(String, long, List, long, long, boolean)}.
     */
    synchronized boolean applyCanonicalAdmissionMatches(String memberId, long regionVersion,
        List<ChordalVoronoiRouter.MatchResult> canonicalMatches, long subscriptionGeneration) {
      return applyCanonicalAdmissionMatches(memberId, regionVersion, canonicalMatches,
          subscriptionGeneration, -1L, false) == CanonicalApplyOutcome.UPDATED_IN_PLACE;
    }

    /**
     * Applies a replicated canonical decision. When {@code termFenced}, enforces Rule 1: an
     * incoming
     * decision {@code (canonicalMatches, subscriptionGeneration, canonicalTerm)} replaces a
     * retained
     * entry (tail, holdback, or staged pending record) iff that entry is not yet canonical or
     * {@code canonicalTerm > existing.canonicalTerm}; a strictly lower term is rejected as stale
     * and
     * an equal term is an idempotent duplicate. The bucket's observed term advances monotonically.
     */
    synchronized CanonicalApplyOutcome applyCanonicalAdmissionMatches(String memberId,
        long regionVersion, List<ChordalVoronoiRouter.MatchResult> canonicalMatches,
        long subscriptionGeneration, long incomingTerm, boolean termFenced) {
      long floor = replayFloorByMember.getOrDefault(memberId, 0L);
      if (regionVersion <= floor) {
        return CanonicalApplyOutcome.BELOW_FLOOR;
      }
      if (termFenced && incomingTerm > canonicalTerm) {
        canonicalTerm = incomingTerm;
      }
      List<ChordalVoronoiRouter.MatchResult> safeMatches = canonicalMatches == null
          ? Collections.emptyList()
          : Collections.unmodifiableList(new ArrayList<>(canonicalMatches));
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      TailMutation existing = stream == null ? null : stream.get(regionVersion);
      TreeMap<Long, TailMutation> held = holdbackByMember.get(memberId);
      TailMutation existingHeld = held == null ? null : held.get(regionVersion);
      TreeMap<Long, CanonicalMatchRecord> pending = pendingCanonicalMatchesByMember.get(memberId);
      CanonicalMatchRecord existingPending = pending == null ? null : pending.get(regionVersion);
      if (termFenced) {
        CanonicalApplyOutcome fence = fenceCanonicalTerm(existing, incomingTerm);
        if (fence == null) {
          fence = fenceCanonicalTerm(existingHeld, incomingTerm);
        }
        if (fence == null && existing == null && existingHeld == null
            && existingPending != null) {
          if (incomingTerm < existingPending.canonicalTerm) {
            fence = CanonicalApplyOutcome.REJECTED_STALE_TERM;
          } else if (incomingTerm == existingPending.canonicalTerm) {
            fence = CanonicalApplyOutcome.DUPLICATE_TERM;
          }
        }
        if (fence != null) {
          return fence;
        }
      }
      boolean updatedInPlace = false;
      if (existing != null) {
        stream.put(regionVersion, termFenced
            ? existing.withCanonicalAdmissionMatches(safeMatches, subscriptionGeneration,
                incomingTerm)
            : existing.withCanonicalAdmissionMatches(safeMatches, subscriptionGeneration));
        updatedInPlace = true;
      }
      if (existingHeld != null) {
        held.put(regionVersion, termFenced
            ? existingHeld.withCanonicalAdmissionMatches(safeMatches, subscriptionGeneration,
                incomingTerm)
            : existingHeld.withCanonicalAdmissionMatches(safeMatches, subscriptionGeneration));
        updatedInPlace = true;
      }
      if (!updatedInPlace) {
        pendingCanonicalMatchesByMember
            .computeIfAbsent(memberId, ignored -> new TreeMap<>())
            .put(regionVersion, new CanonicalMatchRecord(safeMatches, subscriptionGeneration,
                termFenced ? incomingTerm : 0L));
        return CanonicalApplyOutcome.STAGED;
      }
      return CanonicalApplyOutcome.UPDATED_IN_PLACE;
    }

    private static CanonicalApplyOutcome fenceCanonicalTerm(TailMutation existing,
        long incomingTerm) {
      if (existing == null || existing.isNonMatchingMarker()
          || !existing.isCanonicalConfirmed()) {
        return null;
      }
      if (incomingTerm < existing.getCanonicalTerm()) {
        return CanonicalApplyOutcome.REJECTED_STALE_TERM;
      }
      if (incomingTerm == existing.getCanonicalTerm()) {
        return CanonicalApplyOutcome.DUPLICATE_TERM;
      }
      return null;
    }

    /**
     * Rule 2 entry point: advances this bucket to promoted-primary term
     * {@code max(observed + 1, requestedTerm)} and returns it.
     */
    synchronized long beginPromotionTerm(long requestedTerm) {
      long newTerm = Math.max(canonicalTerm + 1L, requestedTerm);
      canonicalTerm = newTerm;
      promotedPrimaryTerm = newTerm;
      return newTerm;
    }

    synchronized TailMutation getTailMutation(String memberId, long regionVersion) {
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      return stream == null ? null : stream.get(regionVersion);
    }

    synchronized long nextFallbackVersion(String memberId) {
      return fallbackVersionByMember
          .computeIfAbsent(memberId, ignored -> new AtomicLong(0L))
          .incrementAndGet();
    }

    synchronized void observeVersion(String memberId, long version) {
      fallbackVersionByMember
          .computeIfAbsent(memberId, ignored -> new AtomicLong(0L))
          .accumulateAndGet(version, Math::max);
    }

    synchronized List<TailMutation> collectReplayableTail(Collection<TailMutation> recoveredEntries,
        int maxTailPerStream, List<TailOverflowRecord> overflowCollector) {
      if (recoveredEntries != null) {
        for (TailMutation entry : recoveredEntries) {
          List<Long> evicted = append(entry, maxTailPerStream);
          if (!evicted.isEmpty() && overflowCollector != null) {
            long ckpt = checkpointByMember.getOrDefault(entry.memberId, 0L);
            for (long evictedVersion : evicted) {
              overflowCollector.add(
                  new TailOverflowRecord(entry.bucketId, entry.memberId, evictedVersion, ckpt));
            }
          }
        }
      }
      List<TailMutation> replay = new ArrayList<>();
      List<String> sortedMembers = new ArrayList<>(tailByMember.keySet());
      Collections.sort(sortedMembers);
      for (String memberId : sortedMembers) {
        long floor = replayFloorByMember.getOrDefault(memberId, 0L);
        TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
        if (stream == null || stream.isEmpty()) {
          continue;
        }
        NavigableMap<Long, TailMutation> tail = stream.tailMap(floor, false);
        replay.addAll(tail.values());
      }
      return replay;
    }

    synchronized List<TailMutation> collectReplayableTailForReconnect(int bucketId,
        Map<String, Long> clientHighWaterByMember, boolean respectHoldbackCeiling,
        Map<String, Long> maxVersionByMemberOut,
        List<ReplayFloorViolationRecord> floorViolationsOut) {
      return collectReplayableTailForReconnect(bucketId, clientHighWaterByMember,
          respectHoldbackCeiling, null, maxVersionByMemberOut, floorViolationsOut);
    }

    synchronized List<TailMutation> collectReplayableTailForReconnect(int bucketId,
        Map<String, Long> clientHighWaterByMember, boolean respectHoldbackCeiling,
        Map<String, Long> durableFrontierCeilingByMember,
        Map<String, Long> maxVersionByMemberOut,
        List<ReplayFloorViolationRecord> floorViolationsOut) {
      List<TailMutation> replay = new ArrayList<>();
      Set<String> allMembers = new HashSet<>(tailByMember.keySet());
      allMembers.addAll(replayFloorByMember.keySet());
      allMembers.addAll(lastDispatchedVersionByMember.keySet());
      List<String> sortedMembers = new ArrayList<>(allMembers);
      Collections.sort(sortedMembers);
      for (String memberId : sortedMembers) {
        long floor = replayFloorByMember.getOrDefault(memberId, 0L);
        long ckpt = checkpointByMember.getOrDefault(memberId, 0L);
        long lowerExclusive;
        if (clientHighWaterByMember != null) {
          Long hw = clientHighWaterByMember.get(memberId);
          long clientHighWater = (hw != null && hw > 0L) ? hw : 0L;
          if (floor > 0L && clientHighWater < floor) {
            if (floorViolationsOut != null) {
              floorViolationsOut.add(
                  new ReplayFloorViolationRecord(bucketId, memberId, clientHighWater, floor));
            }
            continue;
          }
          // Admitted returning subscriber (V_client >= V_floor): replay strictly above V_client
          // (never max(V_ckpt, V_client)) so retained versions in (V_client, V_ckpt] when
          // V_floor <= V_client < V_ckpt are delivered without gaps.
          lowerExclusive = Math.max(floor, clientHighWater);
        } else {
          lowerExclusive = Math.max(ckpt, floor);
        }
        long streamHighWater = getContiguousHeadVersion(memberId, respectHoldbackCeiling);
        if (durableFrontierCeilingByMember != null
            && durableFrontierCeilingByMember.containsKey(memberId)) {
          streamHighWater =
              Math.min(streamHighWater, durableFrontierCeilingByMember.get(memberId));
        }
        if (lowerExclusive < streamHighWater) {
          maxVersionByMemberOut.put(memberId, streamHighWater);
          TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
          if (stream != null && !stream.isEmpty()) {
            NavigableMap<Long, TailMutation> tail =
                stream.subMap(lowerExclusive, false, streamHighWater, true);
            replay.addAll(tail.values());
          }
        }
      }
      return replay;
    }

    synchronized boolean advanceSessionEpoch(long sessionEpoch) {
      if (sessionEpoch <= 0L || sessionEpoch < currentSessionEpoch) {
        return false;
      }
      currentSessionEpoch = sessionEpoch;
      return true;
    }

    synchronized long getCurrentSessionEpoch() {
      return currentSessionEpoch;
    }

    synchronized boolean advanceSubscriberSessionEpoch(String subscriberId, long sessionEpoch) {
      if (subscriberId == null || subscriberId.isEmpty() || sessionEpoch <= 0L) {
        return false;
      }
      long current = subscriberSessionEpochBySubscriber.getOrDefault(subscriberId, 0L);
      if (sessionEpoch < current) {
        return false;
      }
      subscriberSessionEpochBySubscriber.put(subscriberId, sessionEpoch);
      return true;
    }

    synchronized long getSubscriberSessionEpoch(String subscriberId) {
      if (subscriberId == null || subscriberId.isEmpty()) {
        return 0L;
      }
      return subscriberSessionEpochBySubscriber.getOrDefault(subscriberId, 0L);
    }

    synchronized boolean advanceCheckpointWithEpoch(String memberId, long ackedVersion,
        long sessionEpoch) {
      if (sessionEpoch > 0L) {
        if (sessionEpoch < currentSessionEpoch) {
          return false;
        }
        if (sessionEpoch > currentSessionEpoch) {
          currentSessionEpoch = sessionEpoch;
        }
      }
      advanceCheckpoint(memberId, ackedVersion);
      return true;
    }

    synchronized boolean recordSubscriberAckWithEpoch(String subscriberId, String memberId,
        long ackedVersion, long sessionEpoch, Set<String> healthySubscribers,
        long[] resultingCkptOut) {
      if (sessionEpoch > 0L) {
        long currentSubEpoch = subscriberSessionEpochBySubscriber.getOrDefault(subscriberId, 0L);
        if (sessionEpoch < currentSubEpoch) {
          resultingCkptOut[0] = checkpointByMember.getOrDefault(memberId, 0L);
          return false;
        }
        if (sessionEpoch > currentSubEpoch) {
          subscriberSessionEpochBySubscriber.put(subscriberId, sessionEpoch);
        }
      }
      resultingCkptOut[0] = recordSubscriberAck(subscriberId, memberId, ackedVersion,
          healthySubscribers);
      return true;
    }

    synchronized void advanceCheckpoint(String memberId, long ackedVersion) {
      long prevCkpt = checkpointByMember.getOrDefault(memberId, 0L);
      long prevFloor = replayFloorByMember.getOrDefault(memberId, 0L);
      if (ackedVersion <= prevCkpt && ackedVersion <= prevFloor) {
        return;
      }
      if (ackedVersion > prevCkpt) {
        checkpointByMember.put(memberId, ackedVersion);
      }
      if (ackedVersion > prevFloor) {
        replayFloorByMember.put(memberId, ackedVersion);
        TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
        if (stream != null) {
          stream.headMap(ackedVersion, true).clear();
        }
        TreeMap<Long, CanonicalMatchRecord> pendingCanonical =
            pendingCanonicalMatchesByMember.get(memberId);
        if (pendingCanonical != null) {
          pendingCanonical.headMap(ackedVersion, true).clear();
        }
      }
      long lastDispatched = lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      if (ackedVersion >= lastDispatched && (stream == null || stream.isEmpty())) {
        resetHeartbeatCounter(memberId);
      }
    }

    synchronized void advanceCheckpointWithoutCompaction(String memberId, long checkpointVersion) {
      long prevCkpt = checkpointByMember.getOrDefault(memberId, 0L);
      if (checkpointVersion > prevCkpt) {
        checkpointByMember.put(memberId, checkpointVersion);
      }
    }

    synchronized void setCheckpointExact(String memberId, long checkpointVersion) {
      checkpointByMember.put(memberId, Math.max(0L, checkpointVersion));
    }

    synchronized void advanceFloorForEmptyHealthySet() {
      Set<String> members = new HashSet<>(tailByMember.keySet());
      members.addAll(lastDispatchedVersionByMember.keySet());
      for (String memberId : members) {
        long high = lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
        TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
        if (stream != null && !stream.isEmpty()) {
          high = Math.max(high, stream.lastKey());
        }
        if (high > 0L) {
          advanceCheckpoint(memberId, high);
        }
      }
    }

    synchronized void pinSubscriberAckForAdmission(String subscriberId, String memberId,
        long clientHighWater) {
      Map<String, Long> acks =
          subscriberAcksByMember.computeIfAbsent(memberId, ignored -> new HashMap<>());
      long sanitized = Math.max(0L, clientHighWater);
      if (sanitized == 0L) {
        acks.putIfAbsent(subscriberId, 0L);
      } else {
        acks.merge(subscriberId, sanitized, Math::max);
      }
    }

    /**
     * Atomically lower-pins {@code V_ckpt[b, m] = max(V_floor[b, m], min(V_ckpt[b, m], V_client))}
     * when a returning subscriber with {@code V_floor <= V_client < V_ckpt} is admitted into
     * {@code S_healthy}, preventing subsequent checkpoint-driven compaction from removing
     * {@code (V_client, V_head]} during replay while preserving {@code V_floor <= V_ckpt}.
     */
    synchronized void pinCheckpointForAdmittedSubscriber(String memberId, long clientHighWater) {
      long floor = replayFloorByMember.getOrDefault(memberId, 0L);
      long prevCkpt = checkpointByMember.getOrDefault(memberId, 0L);
      long pinned = Math.max(floor, Math.min(prevCkpt, Math.max(0L, clientHighWater)));
      if (pinned < prevCkpt) {
        checkpointByMember.put(memberId, pinned);
      }
    }

    /**
     * Atomically advances {@code V_floor} to {@code targetFloor} and physically removes ONLY
     * entries with {@code regionVersion <= targetFloor}, preserving the exact retention invariant
     * that every version in {@code (V_floor, V_head]} remains physically present in {@code tail}.
     */
    synchronized void compactToFloor(String memberId, long targetFloor) {
      long prevFloor = replayFloorByMember.getOrDefault(memberId, 0L);
      if (targetFloor > prevFloor) {
        replayFloorByMember.put(memberId, targetFloor);
        TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
        if (stream != null) {
          stream.headMap(targetFloor, true).clear();
        }
        TreeMap<Long, CanonicalMatchRecord> pendingCanonical =
            pendingCanonicalMatchesByMember.get(memberId);
        if (pendingCanonical != null) {
          pendingCanonical.headMap(targetFloor, true).clear();
        }
      }
    }

    synchronized long getCheckpoint(String memberId) {
      return checkpointByMember.getOrDefault(memberId, 0L);
    }

    synchronized long getReplayFloor(String memberId) {
      return replayFloorByMember.getOrDefault(memberId, 0L);
    }

    synchronized long recordSubscriberAck(String subscriberId, String memberId, long ackedVersion,
        Set<String> healthySubscribers) {
      Map<String, Long> acks =
          subscriberAcksByMember.computeIfAbsent(memberId, ignored -> new HashMap<>());
      acks.merge(subscriberId, ackedVersion, Math::max);
      return recomputeMinHealthyCheckpoint(memberId, healthySubscribers);
    }

    synchronized void removeSubscriberFromAcks(String subscriberId,
        Set<String> remainingHealthySubscribers) {
      if (subscriberAcksByMember.isEmpty()) {
        return;
      }
      List<String> members = new ArrayList<>(subscriberAcksByMember.keySet());
      for (String memberId : members) {
        Map<String, Long> acks = subscriberAcksByMember.get(memberId);
        if (acks != null) {
          acks.remove(subscriberId);
        }
        recomputeMinHealthyCheckpoint(memberId, remainingHealthySubscribers);
      }
    }

    synchronized long recomputeMinHealthyCheckpoint(String memberId,
        Set<String> healthySubscribers) {
      if (healthySubscribers == null || healthySubscribers.isEmpty()) {
        return checkpointByMember.getOrDefault(memberId, 0L);
      }
      Map<String, Long> acks = subscriberAcksByMember.get(memberId);
      if (acks == null || acks.isEmpty()) {
        return checkpointByMember.getOrDefault(memberId, 0L);
      }
      long minAck = Long.MAX_VALUE;
      for (String subscriberId : healthySubscribers) {
        long ack = acks.getOrDefault(subscriberId, 0L);
        if (ack <= 0L) {
          minAck = 0L;
          break;
        }
        if (ack < minAck) {
          minAck = ack;
        }
      }
      if (minAck > 0L && minAck != Long.MAX_VALUE) {
        advanceCheckpoint(memberId, minAck);
      }
      return checkpointByMember.getOrDefault(memberId, 0L);
    }

    synchronized long getSubscriberAck(String subscriberId, String memberId) {
      Map<String, Long> acks = subscriberAcksByMember.get(memberId);
      return acks == null ? 0L : acks.getOrDefault(subscriberId, 0L);
    }

    synchronized long getLastDispatchedVersion(String memberId) {
      return lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
    }

    synchronized long getNextExpectedVersion(String memberId) {
      return nextExpectedVersionByMember.getOrDefault(memberId, 1L);
    }

    synchronized int getTailSize() {
      int total = 0;
      for (TreeMap<Long, TailMutation> stream : tailByMember.values()) {
        total += stream.size();
      }
      return total;
    }

    synchronized int getTailSize(String memberId) {
      TreeMap<Long, TailMutation> stream = tailByMember.get(memberId);
      return stream == null ? 0 : stream.size();
    }

    synchronized int getHoldbackSize() {
      int total = 0;
      for (TreeMap<Long, TailMutation> holdback : holdbackByMember.values()) {
        total += holdback.size();
      }
      return total;
    }

    synchronized long getHoldbackGapStartTimeMs(String memberId) {
      TreeMap<Long, TailMutation> holdback = holdbackByMember.get(memberId);
      if (holdback == null || holdback.isEmpty()) {
        return 0L;
      }
      Long recorded = holdbackGapStartTimeMsByMember.get(memberId);
      if (recorded != null && recorded > 0L) {
        return recorded;
      }
      long oldestTs = holdback.firstEntry().getValue().timestamp;
      return oldestTs > 0L ? oldestTs : 0L;
    }
  }

  private static final class TailOverflowRecord {
    final int bucketId;
    final String memberId;
    final long evictedVersion;
    final long checkpointVersion;

    TailOverflowRecord(int bucketId, String memberId, long evictedVersion, long checkpointVersion) {
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.evictedVersion = evictedVersion;
      this.checkpointVersion = checkpointVersion;
    }
  }

  private static final class HoldbackGapRecord {
    final int bucketId;
    final String memberId;
    final long expectedVersion;
    final long resumedVersion;
    final String reason;

    HoldbackGapRecord(int bucketId, String memberId, long expectedVersion, long resumedVersion,
        String reason) {
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.expectedVersion = expectedVersion;
      this.resumedVersion = resumedVersion;
      this.reason = reason;
    }
  }

  private static final class ReplayFloorViolationRecord {
    final int bucketId;
    final String memberId;
    final long clientHighWater;
    final long replayFloor;

    ReplayFloorViolationRecord(int bucketId, String memberId, long clientHighWater,
        long replayFloor) {
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.clientHighWater = clientHighWater;
      this.replayFloor = replayFloor;
    }
  }

  private final ChordalVoronoiRouter router;
  private final int maxTailPerStream;
  private final ConcurrentHashMap<Integer, BucketState> bucketStates = new ConcurrentHashMap<>();
  private final CopyOnWriteArrayList<ContinuousVectorEventSink> sinks =
      new CopyOnWriteArrayList<>();
  private final CopyOnWriteArrayList<TailOverflowListener> overflowListeners =
      new CopyOnWriteArrayList<>();
  private final CopyOnWriteArrayList<HoldbackGapListener> holdbackGapListeners =
      new CopyOnWriteArrayList<>();
  private final CopyOnWriteArrayList<ReplayFloorResyncListener> replayFloorListeners =
      new CopyOnWriteArrayList<>();
  private final Set<RvvStreamKey> resyncRequiredStreams = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<RvvStreamKey, Set<String>> resyncRequiredSubscribersByStream =
      new ConcurrentHashMap<>();
  private final Set<String> registeredCheckpointSubscribers = ConcurrentHashMap.newKeySet();
  private final Object subscriberRegistryLock = new Object();

  private final AtomicLong totalEventsDispatched = new AtomicLong();
  private final AtomicLong totalBatchesDispatched = new AtomicLong();
  private final AtomicLong totalHeartbeatsDispatched = new AtomicLong();
  private final AtomicLong totalReplayedEventsDispatched = new AtomicLong();
  private final AtomicLong totalPromotionsHandled = new AtomicLong();
  private final AtomicLong totalReconnectReplaysHandled = new AtomicLong();
  private final AtomicLong tailOverflowCount = new AtomicLong();
  private final AtomicLong holdbackGapClosedCount = new AtomicLong();
  private final AtomicLong replayFloorResyncCount = new AtomicLong();
  private final AtomicLong totalIdleHeartbeatsFlushed = new AtomicLong();
  private final AtomicLong totalHoldbackBufferedCount = new AtomicLong();
  private final AtomicLong totalNonMatchingVersionsObserved = new AtomicLong();
  private final AtomicLong staleSessionAcksRejectedCount = new AtomicLong();
  private final AtomicLong canonicalAdmissionMatchesReplicatedCount = new AtomicLong();
  private final AtomicLong canonicalAdmissionMatchesAppliedCount = new AtomicLong();
  private final AtomicLong speculativeEntriesFinalizedOnPromotionCount = new AtomicLong();
  private final AtomicLong staleCanonicalTermRejectedCount = new AtomicLong();
  private final AtomicLong inheritedCanonicalRepublishedCount = new AtomicLong();
  private final Object idleSchedulerLock = new Object();
  private volatile Executor dispatchExecutor;
  private volatile int heartbeatIntervalEvents;
  private volatile boolean enforceContiguousVersions = true;
  private volatile int maxHoldbackGap = DEFAULT_MAX_HOLDBACK_GAP;
  private volatile long maxHoldbackAgeMillis = DEFAULT_MAX_HOLDBACK_AGE_MILLIS;
  private volatile CheckpointPinReplicator checkpointPinReplicator;
  private volatile CanonicalAdmissionMatchReplicator canonicalAdmissionMatchReplicator;
  private volatile Consumer<ReconnectAdmissionResult> afterLowerPinAckBeforeDispatchHookForTest;
  private volatile BiConsumer<Integer, Long> beforePrimaryAdmissionRouteHookForTest;
  private ScheduledExecutorService idleHeartbeatScheduler;

  public RvvMonotonicVectorDispatcher(ChordalVoronoiRouter router) {
    this(router, DEFAULT_MAX_TAIL_PER_STREAM, null, DEFAULT_HEARTBEAT_INTERVAL_EVENTS);
  }

  public RvvMonotonicVectorDispatcher(ChordalVoronoiRouter router, int maxTailPerStream) {
    this(router, maxTailPerStream, null, DEFAULT_HEARTBEAT_INTERVAL_EVENTS);
  }

  public RvvMonotonicVectorDispatcher(ChordalVoronoiRouter router, int maxTailPerStream,
      Executor dispatchExecutor) {
    this(router, maxTailPerStream, dispatchExecutor, DEFAULT_HEARTBEAT_INTERVAL_EVENTS);
  }

  public RvvMonotonicVectorDispatcher(ChordalVoronoiRouter router, int maxTailPerStream,
      Executor dispatchExecutor, int heartbeatIntervalEvents) {
    this.router = Objects.requireNonNull(router, "router must not be null");
    if (maxTailPerStream <= 0) {
      throw new IllegalArgumentException("maxTailPerStream must be > 0, got: " + maxTailPerStream);
    }
    if (heartbeatIntervalEvents < 0) {
      throw new IllegalArgumentException(
          "heartbeatIntervalEvents must be >= 0, got: " + heartbeatIntervalEvents);
    }
    this.maxTailPerStream = maxTailPerStream;
    this.dispatchExecutor = dispatchExecutor;
    this.heartbeatIntervalEvents = heartbeatIntervalEvents;
  }

  /**
   * Configures the per-{@code (bucketId, memberId)} mutation stride between lightweight RVV
   * watermark heartbeats. Pass {@code 0} to disable periodic heartbeats.
   */
  public void setHeartbeatIntervalEvents(int heartbeatIntervalEvents) {
    if (heartbeatIntervalEvents < 0) {
      throw new IllegalArgumentException(
          "heartbeatIntervalEvents must be >= 0, got: " + heartbeatIntervalEvents);
    }
    this.heartbeatIntervalEvents = heartbeatIntervalEvents;
  }

  public int getHeartbeatIntervalEvents() {
    return heartbeatIntervalEvents;
  }

  public long getTotalHeartbeatsDispatched() {
    return totalHeartbeatsDispatched.get();
  }

  /**
   * Controls whether live primary events must strictly follow contiguous ascending
   * {@code regionVersion} ordering per {@code (bucketId, memberId)} via the bounded holdback
   * buffer (default {@code true}).
   */
  public void setEnforceContiguousVersions(boolean enforceContiguousVersions) {
    this.enforceContiguousVersions = enforceContiguousVersions;
  }

  public boolean isEnforceContiguousVersions() {
    return enforceContiguousVersions;
  }

  /**
   * Configures the maximum out-of-order version gap held in the per-{@code (bucketId, memberId)}
   * holdback buffer before advancing past a missing hole (default {@code 128}).
   */
  public void setMaxHoldbackGap(int maxHoldbackGap) {
    if (maxHoldbackGap <= 0) {
      throw new IllegalArgumentException("maxHoldbackGap must be > 0, got: " + maxHoldbackGap);
    }
    this.maxHoldbackGap = maxHoldbackGap;
  }

  public int getMaxHoldbackGap() {
    return maxHoldbackGap;
  }

  /**
   * Configures the bounded maximum holdback age (milliseconds) before a delayed predecessor gap in
   * the per-{@code (bucketId, memberId)} holdback buffer is closed and flagged as resync-required
   * (default {@code 5000 ms}; pass {@code 0} to disable age-based gap closure).
   */
  public void setMaxHoldbackAgeMillis(long maxHoldbackAgeMillis) {
    if (maxHoldbackAgeMillis < 0L) {
      throw new IllegalArgumentException(
          "maxHoldbackAgeMillis must be >= 0, got: " + maxHoldbackAgeMillis);
    }
    this.maxHoldbackAgeMillis = maxHoldbackAgeMillis;
  }

  public long getMaxHoldbackAgeMillis() {
    return maxHoldbackAgeMillis;
  }

  /**
   * Closes any held out-of-order version gaps whose oldest holdback entry has waited at least
   * {@link #getMaxHoldbackAgeMillis()}, marking the affected {@code (bucketId, memberId)} stream
   * as resync-required and draining buffered successors contiguously.
   *
   * @return number of holdback version gaps closed.
   */
  public int flushExpiredHoldbackGaps() {
    return flushExpiredHoldbackGaps(System.currentTimeMillis());
  }

  /**
   * Closes any held out-of-order version gaps whose oldest holdback entry reached
   * {@link #getMaxHoldbackAgeMillis()} as of {@code nowMillis}, marking affected streams
   * resync-required and draining ready successors contiguously.
   *
   * @return number of holdback version gaps closed.
   */
  public int flushExpiredHoldbackGaps(long nowMillis) {
    if (!enforceContiguousVersions || maxHoldbackAgeMillis <= 0L) {
      return 0;
    }
    List<HoldbackGapRecord> gapRecords = new ArrayList<>();
    for (Map.Entry<Integer, BucketState> bucketEntry : bucketStates.entrySet()) {
      int bucketId = bucketEntry.getKey();
      BucketState state = bucketEntry.getValue();
      synchronized (state) {
        if (state.holdbackByMember.isEmpty()) {
          continue;
        }
        List<String> members = new ArrayList<>(state.holdbackByMember.keySet());
        Collections.sort(members);
        for (String memberId : members) {
          TreeMap<Long, TailMutation> holdback = state.holdbackByMember.get(memberId);
          if (holdback == null || holdback.isEmpty()) {
            continue;
          }
          long gapStartMs = resolveOldestHoldbackTimestampLocked(state, memberId, holdback,
              nowMillis);
          if (gapStartMs <= 0L || (nowMillis - gapStartMs) < maxHoldbackAgeMillis) {
            continue;
          }
          long nextExpected = state.nextExpectedVersionByMember.getOrDefault(memberId, 1L);
          long firstHeld = holdback.firstKey();
          if (firstHeld > nextExpected) {
            gapRecords.add(new HoldbackGapRecord(bucketId, memberId, nextExpected, firstHeld,
                "MAX_HOLDBACK_AGE_EXCEEDED"));
            state.nextExpectedVersionByMember.put(memberId, firstHeld);
          }
          drainContiguousHoldbackLocked(state, bucketId, memberId, holdback, nowMillis, gapRecords);
        }
      }
    }
    if (!gapRecords.isEmpty()) {
      notifyHoldbackGaps(gapRecords);
    }
    return gapRecords.size();
  }

  /**
   * Starts a background daemon scheduler that periodically flushes idle-tail watermark heartbeats
   * via {@link #flushIdleHeartbeats(long, long)}.
   */
  public void startIdleHeartbeatScheduler(long maxIdleMillis, long checkPeriodMillis) {
    if (maxIdleMillis < 0L) {
      throw new IllegalArgumentException("maxIdleMillis must be >= 0, got: " + maxIdleMillis);
    }
    if (checkPeriodMillis <= 0L) {
      throw new IllegalArgumentException(
          "checkPeriodMillis must be > 0, got: " + checkPeriodMillis);
    }
    synchronized (idleSchedulerLock) {
      stopIdleHeartbeatScheduler();
      ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "rvv-idle-heartbeat-flusher");
        t.setDaemon(true);
        return t;
      });
      scheduler.scheduleWithFixedDelay(
          () -> flushIdleHeartbeats(System.currentTimeMillis(), maxIdleMillis), checkPeriodMillis,
          checkPeriodMillis, TimeUnit.MILLISECONDS);
      this.idleHeartbeatScheduler = scheduler;
    }
  }

  /** Stops the background idle-tail watermark heartbeat scheduler, if running. */
  public void stopIdleHeartbeatScheduler() {
    synchronized (idleSchedulerLock) {
      if (idleHeartbeatScheduler != null) {
        idleHeartbeatScheduler.shutdownNow();
        idleHeartbeatScheduler = null;
      }
    }
  }

  /**
   * Flushes trailing watermark heartbeats for streams whose oldest uncovered mutation reached
   * {@code maxAgeMillis}.
   */
  public int flushIdleHeartbeats(long maxAgeMillis) {
    return flushIdleHeartbeats(System.currentTimeMillis(), maxAgeMillis);
  }

  /**
   * Checks every {@code (bucketId, memberId)} stream and emits a trailing
   * {@link ContinuousVectorEvent#watermarkHeartbeat} carrying the last contiguously dispatched
   * version whenever {@code eventsSinceHeartbeat > 0} and the age since the oldest uncovered
   * mutation reaches {@code maxAgeMillis}
   * ({@code nowMillis - oldestUncoveredMutationTimeMs >= maxAgeMillis}), resetting both
   * {@code eventsSinceHeartbeat} and {@code oldestUncoveredMutationTimeMs} to {@code 0}. This
   * prevents starvation under both idle tails and steady sub-{@code H} trickles.
   *
   * @return number of age-bounded watermark heartbeats emitted.
   */
  public int flushIdleHeartbeats(long nowMillis, long maxAgeMillis) {
    if (maxAgeMillis < 0L) {
      throw new IllegalArgumentException("maxAgeMillis must be >= 0, got: " + maxAgeMillis);
    }
    if (maxHoldbackAgeMillis > 0L) {
      flushExpiredHoldbackGaps(nowMillis);
    }
    if (heartbeatIntervalEvents <= 0) {
      return 0;
    }
    int flushed = 0;
    for (Map.Entry<Integer, BucketState> bucketEntry : bucketStates.entrySet()) {
      int bucketId = bucketEntry.getKey();
      BucketState state = bucketEntry.getValue();
      synchronized (state) {
        if (state.eventsSinceHeartbeatByMember.isEmpty()) {
          continue;
        }
        List<String> members = new ArrayList<>(state.eventsSinceHeartbeatByMember.keySet());
        Collections.sort(members);
        for (String memberId : members) {
          long pending = state.eventsSinceHeartbeatByMember.getOrDefault(memberId, 0L);
          if (pending <= 0L) {
            continue;
          }
          long oldestUncoveredMs =
              state.oldestUncoveredMutationTimeMsByMember.getOrDefault(memberId, 0L);
          if (oldestUncoveredMs <= 0L || (nowMillis - oldestUncoveredMs) < maxAgeMillis) {
            continue;
          }
          long lastVersion = state.lastDispatchedVersionByMember.getOrDefault(memberId, 0L);
          if (lastVersion <= 0L) {
            continue;
          }
          state.resetHeartbeatCounter(memberId);
          ContinuousVectorEvent hb = ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId,
              lastVersion, nowMillis);
          totalHeartbeatsDispatched.incrementAndGet();
          totalIdleHeartbeatsFlushed.incrementAndGet();
          enqueueOrDispatchBatchLocked(state, Collections.singletonList(hb), null);
          flushed++;
        }
      }
    }
    return flushed;
  }

  /**
   * Sets an optional asynchronous dispatch executor. When non-null, coalesced event batches are
   * enqueued onto a strictly ordered per-bucket FIFO queue and drained serially per bucket so
   * region mutation threads never block on network I/O while preserving Theorem 3's per-stream
   * RVV monotonicity. Pass {@code null} to revert to synchronous coalesced batch dispatch.
   */
  public void setDispatchExecutor(Executor dispatchExecutor) {
    this.dispatchExecutor = dispatchExecutor;
  }

  public Executor getDispatchExecutor() {
    return dispatchExecutor;
  }

  /**
   * Waits up to {@code timeoutMillis} for all queued asynchronous dispatch batches across all
   * buckets to finish draining to sinks.
   */
  public boolean awaitPendingDispatches(long timeoutMillis) throws InterruptedException {
    long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMillis);
    while (true) {
      boolean anyPending = false;
      for (BucketState state : bucketStates.values()) {
        if (!state.pendingDispatchBatches.isEmpty() || state.dispatchDraining.get()) {
          anyPending = true;
          break;
        }
      }
      if (!anyPending) {
        return true;
      }
      if (System.currentTimeMillis() >= deadline) {
        return false;
      }
      Thread.sleep(2L);
    }
  }

  public void addEventSink(ContinuousVectorEventSink sink) {
    sinks.add(Objects.requireNonNull(sink, "sink must not be null"));
  }

  public boolean removeEventSink(ContinuousVectorEventSink sink) {
    return sinks.remove(sink);
  }

  public void addTailOverflowListener(TailOverflowListener listener) {
    overflowListeners.add(Objects.requireNonNull(listener, "listener must not be null"));
  }

  public boolean removeTailOverflowListener(TailOverflowListener listener) {
    return overflowListeners.remove(listener);
  }

  public void addHoldbackGapListener(HoldbackGapListener listener) {
    holdbackGapListeners.add(Objects.requireNonNull(listener, "listener must not be null"));
  }

  public boolean removeHoldbackGapListener(HoldbackGapListener listener) {
    return holdbackGapListeners.remove(listener);
  }

  public void addReplayFloorResyncListener(ReplayFloorResyncListener listener) {
    replayFloorListeners.add(Objects.requireNonNull(listener, "listener must not be null"));
  }

  public boolean removeReplayFloorResyncListener(ReplayFloorResyncListener listener) {
    return replayFloorListeners.remove(listener);
  }

  /**
   * Configures a synchronous replication callback invoked strictly BEFORE releasing reconnect
   * replay batches to durably replicate {@code (V_floor, V_ckpt_lowered)} and the enrolled
   * subscriber ID to backup replicas.
   */
  public void setCheckpointPinReplicator(CheckpointPinReplicator replicator) {
    this.checkpointPinReplicator = replicator;
  }

  public CheckpointPinReplicator getCheckpointPinReplicator() {
    return checkpointPinReplicator;
  }

  /**
   * Configures a synchronous replication callback invoked on the primary strictly BEFORE live
   * dispatch or acknowledgement to replicate the primary-authoritative canonical
   * {@code admissionMatches} and {@code subscriptionGeneration} to all backup replicas.
   */
  public void setCanonicalAdmissionMatchReplicator(
      CanonicalAdmissionMatchReplicator replicator) {
    this.canonicalAdmissionMatchReplicator = replicator;
  }

  public CanonicalAdmissionMatchReplicator getCanonicalAdmissionMatchReplicator() {
    return canonicalAdmissionMatchReplicator;
  }

  /**
   * Applies a primary-authoritative canonical {@code admissionMatches} set and
   * {@code subscriptionGeneration} onto this replica's {@code TailMutation} for
   * {@code (bucketId, memberId, regionVersion)}, overwriting any speculative local backup capture
   * (or staging it for immediate attachment if this replica's bucket mutation arrives after
   * canonical match replication).
   *
   * @return {@code true} if an already-buffered {@link TailMutation} was updated in place, or
   *         {@code false} if buffered for attachment on arrival (or already below {@code V_floor}).
   */
  public boolean applyReplicatedCanonicalAdmissionMatches(int bucketId, String memberId,
      long regionVersion, List<ChordalVoronoiRouter.MatchResult> canonicalMatches,
      long subscriptionGeneration) {
    if (memberId == null || memberId.isEmpty() || regionVersion <= 0L) {
      return false;
    }
    canonicalAdmissionMatchesAppliedCount.incrementAndGet();
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    return state.applyCanonicalAdmissionMatches(memberId, regionVersion, canonicalMatches,
        subscriptionGeneration);
  }

  /**
   * Term-fenced application (Rule 1) of a replicated canonical decision
   * {@code (canonicalMatches, subscriptionGeneration, canonicalTerm)} for
   * {@code (bucketId, memberId, regionVersion)}. The decision is accepted iff the retained entry is
   * not yet canonical or {@code canonicalTerm > existing.getCanonicalTerm()}: a promoted
   * successor's higher-term decision {@code (C2, term=2)} overwrites a stale term-1 {@code C1},
   * while a delayed lower-term {@code (C1, term=1)} is rejected (counted in
   * {@link #getStaleCanonicalTermRejectedCount()}); an equal-term re-delivery is an idempotent
   * no-op. The bucket's observed {@code canonicalTerm} advances monotonically to
   * {@code max(observed, canonicalTerm)}.
   *
   * @return {@code true} iff an already-buffered {@link TailMutation} was updated in place.
   */
  public boolean applyReplicatedCanonicalAdmissionMatches(int bucketId, String memberId,
      long regionVersion, List<ChordalVoronoiRouter.MatchResult> canonicalMatches,
      long subscriptionGeneration, long canonicalTerm) {
    if (memberId == null || memberId.isEmpty() || regionVersion <= 0L) {
      return false;
    }
    if (canonicalTerm < 0L) {
      throw new IllegalArgumentException("canonicalTerm must be >= 0, got: " + canonicalTerm);
    }
    canonicalAdmissionMatchesAppliedCount.incrementAndGet();
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    CanonicalApplyOutcome outcome = state.applyCanonicalAdmissionMatches(memberId,
        regionVersion, canonicalMatches, subscriptionGeneration, canonicalTerm, true);
    if (outcome == CanonicalApplyOutcome.REJECTED_STALE_TERM) {
      staleCanonicalTermRejectedCount.incrementAndGet();
    }
    return outcome == CanonicalApplyOutcome.UPDATED_IN_PLACE;
  }

  /**
   * Returns the highest monotonic primary {@code canonicalTerm} observed for {@code bucketId}
   * ({@link #INITIAL_CANONICAL_TERM} for a never-promoted bucket).
   */
  public long getCanonicalTerm(int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? INITIAL_CANONICAL_TERM : state.canonicalTerm;
  }

  /** Number of replicated canonical decisions rejected by Rule 1 for carrying a stale term. */
  public long getStaleCanonicalTermRejectedCount() {
    return staleCanonicalTermRejectedCount.get();
  }

  /**
   * Number of inherited canonical entries re-published under a promoted term to all surviving
   * backups before exposure (Rule 2 publication guard).
   */
  public long getInheritedCanonicalRepublishedCount() {
    return inheritedCanonicalRepublishedCount.get();
  }

  /**
   * Returns the retained {@link TailMutation} for {@code (bucketId, memberId, regionVersion)}, or
   * {@code null} if absent or compacted.
   */
  public TailMutation getRetainedTailMutation(int bucketId, String memberId, long regionVersion) {
    if (memberId == null || memberId.isEmpty() || regionVersion <= 0L) {
      return null;
    }
    BucketState state = bucketStates.get(bucketId);
    return state == null ? null : state.getTailMutation(memberId, regionVersion);
  }

  /**
   * Test seam invoked on the primary strictly BEFORE {@code router.routeNormalizedWithGeneration}
   * computes the canonical match set, enabling deterministic scheduling of subscription churn
   * between backup entry capture and primary admission capture.
   */
  public void setBeforePrimaryAdmissionRouteHookForTest(BiConsumer<Integer, Long> hook) {
    this.beforePrimaryAdmissionRouteHookForTest = hook;
  }

  /**
   * Test seam invoked strictly AFTER synchronous lower-pin ACK completes across backups (and
   * {@code V_enq_dur} is computed) and strictly BEFORE any replay batch is dispatched, enabling
   * deterministic verification of post-pin-ACK, pre-dispatch primary failure.
   */
  public void setAfterLowerPinAckBeforeDispatchHookForTest(
      Consumer<ReconnectAdmissionResult> hook) {
    this.afterLowerPinAckBeforeDispatchHookForTest = hook;
  }

  /**
   * Handles a bucket mutation on either a primary or secondary replica.
   *
   * <p>
   * Primaries compute the authoritative canonical admission match set and
   * {@code subscriptionGeneration} via
   * {@link ChordalVoronoiRouter#routeNormalizedWithGeneration(float[])} and synchronously
   * replicate them to backup replicas via {@link CanonicalAdmissionMatchReplicator} strictly BEFORE
   * dispatch or mutation acknowledgement, overwriting any speculative local backup capture so every
   * eligible successor holds the exact same canonical match set for every version in the durable
   * replay prefix. Only primaries emit {@link ContinuousVectorEvent} notifications immediately. A
   * mutation acknowledgement guarantees that an acknowledged version {@code v + 1} is
   * shadow-buffered on all promotable replicas (NOT contiguous enqueue while an earlier version
   * {@code v} is transiently missing): while {@code v} is open, {@code v + 1} remains held above
   * {@code V_enq = v - 1} until {@code v} arrives ({@code < T_gap}), at which point {@code v} and
   * {@code v + 1} drain contiguously in strict ascending order into live dispatch (both without
   * promotion and after promotion). When an asynchronous primary-promotion replay is pending for
   * {@code bucketId}, live primary mutations are buffered until replay completes so they cannot
   * overtake earlier tail versions in {@link RvvClientGate}.
   */
  public List<ContinuousVectorEvent> onBucketMutation(int bucketId, String memberId,
      long regionVersion, int entryVersion, Object key, float[] embedding, boolean isPrimary) {
    if (memberId == null || memberId.isEmpty()) {
      throw new IllegalArgumentException("memberId must not be null or empty");
    }
    float[] normalized = VectorSubscription.normalize(embedding);
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());

    long effectiveVersion;
    if (regionVersion > 0L) {
      effectiveVersion = regionVersion;
      state.observeVersion(memberId, effectiveVersion);
    } else {
      effectiveVersion = state.nextFallbackVersion(memberId);
    }

    if (isPrimary) {
      BiConsumer<Integer, Long> preRouteHook = this.beforePrimaryAdmissionRouteHookForTest;
      if (preRouteHook != null) {
        preRouteHook.accept(bucketId, effectiveVersion);
      }
    }

    ChordalVoronoiRouter.RoutingDecision decision =
        router.routeNormalizedWithGeneration(normalized);
    List<ChordalVoronoiRouter.MatchResult> admissionMatches = decision.getMatches();
    long subGen = decision.getSubscriptionGeneration();
    // Every canonical decision is stamped with this primary's monotonic canonicalTerm
    long primaryTerm = isPrimary ? state.canonicalTerm : 0L;

    if (isPrimary) {
      CanonicalAdmissionMatchReplicator matchReplicator = this.canonicalAdmissionMatchReplicator;
      if (matchReplicator != null) {
        matchReplicator.replicateCanonicalAdmissionMatches(bucketId, memberId, effectiveVersion,
            admissionMatches, subGen, primaryTerm);
        canonicalAdmissionMatchesReplicatedCount.incrementAndGet();
      }
    }

    TailMutation mutation = new TailMutation(key, normalized, bucketId, memberId, effectiveVersion,
        entryVersion, System.currentTimeMillis(), admissionMatches, subGen, isPrimary,
        primaryTerm);

    List<TailOverflowRecord> overflows = null;
    List<HoldbackGapRecord> gapRecords = null;
    List<ContinuousVectorEvent> emitted = null;
    boolean needsOverflowReconciliation = false;

    // Fast path: serialize append + contiguous ordering + dispatch per bucket under state lock
    // without contending on subscriberRegistryLock when the bounded tail does not overflow.
    synchronized (state) {
      if (isPrimary && state.pendingAsyncPromotions > 0) {
        // Gate live primary writes behind the pending async promotion replay barrier
        state.pendingLiveMutations.add(mutation);
        return Collections.emptyList();
      }
      if (state.wouldOverflow(memberId, effectiveVersion, maxTailPerStream)) {
        needsOverflowReconciliation = true;
      } else {
        state.append(mutation, maxTailPerStream);
        if (!isPrimary) {
          emitted = Collections.emptyList();
        } else if (enforceContiguousVersions) {
          gapRecords = new ArrayList<>(1);
          emitted = dispatchContiguousOrHoldLocked(state, bucketId, mutation, gapRecords);
        } else {
          emitted = dispatchSingleVersionLocked(state, mutation, false);
        }
      }
    }

    // Overflow slow path: acquire subscriberRegistryLock -> state atomically so lagging
    // subscribers with V_client < V_floor are evicted from S_healthy into resyncRequired and
    // V_ckpt is recomputed to preserve V_floor <= V_ckpt across every transition.
    if (needsOverflowReconciliation) {
      synchronized (subscriberRegistryLock) {
        synchronized (state) {
          if (isPrimary && state.pendingAsyncPromotions > 0) {
            state.pendingLiveMutations.add(mutation);
            return Collections.emptyList();
          }
          long ckptBefore = state.getCheckpoint(memberId);
          List<Long> evicted = state.append(mutation, maxTailPerStream);
          if (!evicted.isEmpty()) {
            reconcileOverflowLocked(bucketId, state, memberId);
            overflows = new ArrayList<>(evicted.size());
            for (long evictedVersion : evicted) {
              overflows.add(new TailOverflowRecord(bucketId, memberId, evictedVersion, ckptBefore));
            }
          }
          if (!isPrimary) {
            emitted = Collections.emptyList();
          } else if (enforceContiguousVersions) {
            gapRecords = new ArrayList<>(1);
            emitted = dispatchContiguousOrHoldLocked(state, bucketId, mutation, gapRecords);
          } else {
            emitted = dispatchSingleVersionLocked(state, mutation, false);
          }
        }
      }
    }
    if (overflows != null) {
      notifyOverflows(overflows);
    }
    if (gapRecords != null && !gapRecords.isEmpty()) {
      notifyHoldbackGaps(gapRecords);
    }
    return emitted;
  }

  /**
   * Records a non-matching bucket RVV version (e.g., {@code destroy}, {@code invalidate}, or a
   * non-vector entry mutation) so contiguous {@code nextExpectedVersion} sequencing advances
   * cleanly without leaving a permanent gap in the holdback buffer.
   */
  public void onNonMatchingBucketVersion(int bucketId, String memberId, long regionVersion) {
    if (memberId == null || memberId.isEmpty()) {
      throw new IllegalArgumentException("memberId must not be null or empty");
    }
    if (regionVersion <= 0L) {
      return;
    }
    totalNonMatchingVersionsObserved.incrementAndGet();
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    state.observeVersion(memberId, regionVersion);
    long nowMs = System.currentTimeMillis();
    TailMutation marker = TailMutation.nonMatchingMarker(bucketId, memberId, regionVersion, nowMs);
    List<HoldbackGapRecord> gapRecords = null;
    synchronized (state) {
      if (state.pendingAsyncPromotions > 0) {
        state.pendingLiveMutations.add(marker);
        return;
      }
      if (enforceContiguousVersions) {
        gapRecords = new ArrayList<>(1);
        dispatchContiguousOrHoldLocked(state, bucketId, marker, gapRecords);
      } else {
        dispatchSingleVersionLocked(state, marker, false);
      }
    }
    if (gapRecords != null && !gapRecords.isEmpty()) {
      notifyHoldbackGaps(gapRecords);
    }
  }

  /**
   * Records a replicated non-matching bucket RVV version (e.g., {@code destroy},
   * {@code invalidate}, or a non-vector entry mutation) in a secondary replica's shadow tail so
   * contiguous {@code V_enq} tracking and post-promotion replay advance cleanly across non-vector
   * versions without opening spurious holdback gaps.
   */
  public void onSecondaryNonMatchingBucketVersion(int bucketId, String memberId,
      long regionVersion) {
    if (memberId == null || memberId.isEmpty() || regionVersion <= 0L) {
      return;
    }
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    state.observeVersion(memberId, regionVersion);
    TailMutation marker =
        TailMutation.nonMatchingMarker(bucketId, memberId, regionVersion,
            System.currentTimeMillis());
    synchronized (state) {
      state.append(marker, maxTailPerStream);
    }
  }

  /**
   * Marks the start of an asynchronous primary-promotion replay on {@code bucketId}. Live primary
   * mutations arriving before {@link #completeAsyncPromotion(int, Collection)} are buffered and
   * drained strictly after tail replay finishes.
   */
  public void beginAsyncPromotion(int bucketId) {
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    synchronized (state) {
      state.pendingAsyncPromotions++;
    }
  }

  /**
   * Completes an asynchronous primary-promotion replay previously opened with
   * {@link #beginAsyncPromotion(int)}, replaying uncheckpointed tail entries first and then
   * draining any buffered live primary mutations in ascending version order.
   */
  public List<ContinuousVectorEvent> completeAsyncPromotion(int bucketId,
      Collection<TailMutation> recoveredBucketEntries) {
    totalPromotionsHandled.incrementAndGet();
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    List<TailOverflowRecord> overflows = new ArrayList<>();
    List<HoldbackGapRecord> gapRecords = new ArrayList<>();
    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    synchronized (subscriberRegistryLock) {
      synchronized (state) {
        state.beginPromotionTerm(0L);
        List<TailMutation> toReplay = state.collectReplayableTail(recoveredBucketEntries,
            maxTailPerStream, overflows);
        reconcileOverflowRecordsLocked(state, overflows);
        List<TailMutation> allReplayed = new ArrayList<>(toReplay.size());
        replayTailOnPromotionLocked(state, bucketId, toReplay, emitted, allReplayed, gapRecords);
        emitPromotionWatermarksLocked(state, bucketId, allReplayed);
        if (state.pendingAsyncPromotions > 0) {
          state.pendingAsyncPromotions--;
        }
        if (state.pendingAsyncPromotions == 0 && !state.pendingLiveMutations.isEmpty()) {
          int beforeLiveOverflows = overflows.size();
          drainPendingLiveMutationsLocked(state, emitted, overflows, gapRecords);
          if (overflows.size() > beforeLiveOverflows) {
            reconcileOverflowRecordsLocked(state,
                overflows.subList(beforeLiveOverflows, overflows.size()));
          }
        }
      }
    }
    if (!overflows.isEmpty()) {
      notifyOverflows(overflows);
    }
    if (!gapRecords.isEmpty()) {
      notifyHoldbackGaps(gapRecords);
    }
    return emitted;
  }

  /**
   * Cancels a pending asynchronous promotion barrier (e.g., if the replay executor rejects the
   * task during teardown) and drains any buffered live mutations if no other promotions remain.
   */
  public void cancelAsyncPromotion(int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    if (state == null) {
      return;
    }
    List<TailOverflowRecord> overflows = new ArrayList<>();
    List<HoldbackGapRecord> gapRecords = new ArrayList<>();
    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    synchronized (subscriberRegistryLock) {
      synchronized (state) {
        if (state.pendingAsyncPromotions > 0) {
          state.pendingAsyncPromotions--;
        }
        if (state.pendingAsyncPromotions == 0 && !state.pendingLiveMutations.isEmpty()) {
          drainPendingLiveMutationsLocked(state, emitted, overflows, gapRecords);
          reconcileOverflowRecordsLocked(state, overflows);
        }
      }
    }
    if (!overflows.isEmpty()) {
      notifyOverflows(overflows);
    }
    if (!gapRecords.isEmpty()) {
      notifyHoldbackGaps(gapRecords);
    }
  }

  /**
   * Replays all uncheckpointed tail mutations ({@code v > V_ckpt[b, m]}) for {@code bucketId} when
   * a secondary bucket promotes to primary.
   */
  public List<ContinuousVectorEvent> onPrimaryPromotion(int bucketId) {
    return onPrimaryPromotion(bucketId, Collections.emptyList());
  }

  /**
   * Replays all uncheckpointed tail mutations ({@code v > V_ckpt[b, m]}) for {@code bucketId},
   * merging any authentic replicated entries recovered directly from Geode's promoted
   * {@link BucketRegion}.
   */
  public List<ContinuousVectorEvent> onPrimaryPromotion(int bucketId,
      Collection<TailMutation> recoveredBucketEntries) {
    return onPrimaryPromotion(bucketId, recoveredBucketEntries, 0L);
  }

  /**
   * Promotes this replica to primary for {@code bucketId} under monotonic primary term
   * {@code max(observedTerm + 1, requestedTerm)} and replays all uncheckpointed tail mutations.
   * Rule 2 publication guard: every replayed entry (speculative entries finalized now, and
   * inherited
   * canonical entries whose {@code canonicalTerm} is older than the promoted term) is re-published
   * as {@code (matches, subscriptionGeneration, newTerm)} via
   * {@link CanonicalAdmissionMatchReplicator}
   * to ALL surviving promotable backups strictly BEFORE its version is exposed to subscribers,
   * advanced into {@code durableCanonicalFrontier}, or covered by a promotion watermark heartbeat.
   */
  public List<ContinuousVectorEvent> onPrimaryPromotion(int bucketId,
      Collection<TailMutation> recoveredBucketEntries, long requestedTerm) {
    totalPromotionsHandled.incrementAndGet();
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    List<TailOverflowRecord> overflows = new ArrayList<>();
    List<HoldbackGapRecord> gapRecords = new ArrayList<>();
    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    synchronized (subscriberRegistryLock) {
      synchronized (state) {
        state.beginPromotionTerm(requestedTerm);
        List<TailMutation> toReplay = state.collectReplayableTail(recoveredBucketEntries,
            maxTailPerStream, overflows);
        reconcileOverflowRecordsLocked(state, overflows);
        List<TailMutation> allReplayed = new ArrayList<>(toReplay.size());
        replayTailOnPromotionLocked(state, bucketId, toReplay, emitted, allReplayed, gapRecords);
        emitPromotionWatermarksLocked(state, bucketId, allReplayed);
      }
    }
    if (!overflows.isEmpty()) {
      notifyOverflows(overflows);
    }
    if (!gapRecords.isEmpty()) {
      notifyHoldbackGaps(gapRecords);
    }
    return emitted;
  }

  /**
   * Replays all retained tail mutations strictly above {@code clientHighWaterByMember[m]} (for
   * every admitted stream where {@code V_client[m] >= V_floor[b, m]}; or above
   * {@code max(V_ckpt[b, m], V_floor[b, m])} when {@code clientHighWaterByMember == null}) across
   * every retained stream {@code m} (both pre-crash {@code m_P} and post-promotion {@code m_S})
   * under {@code synchronized (state)}, followed by trailing watermark heartbeats per {@code m}.
   * Any stream with {@code clientHighWater < V_floor[b, m]} is immediately flagged
   * {@code resyncRequired} and skipped rather than partially replayed.
   */
  public List<ContinuousVectorEvent> replayUncheckpointedForReconnect(int bucketId,
      Map<String, Long> clientHighWaterByMember) {
    return replayUncheckpointedForReconnect(bucketId, clientHighWaterByMember, null, null);
  }

  /**
   * Replays uncheckpointed tail mutations for client reconnect under {@code synchronized (state)},
   * pushing replayed batches and trailing watermarks onto the per-bucket serial FIFO queue before
   * invoking {@code onReplayedUnderLock} and releasing the bucket lock so callers can atomically
   * transition from reconnect replay to live {@code m_S} event forwarding without overtaking
   * replayed versions.
   */
  public List<ContinuousVectorEvent> replayUncheckpointedForReconnect(int bucketId,
      Map<String, Long> clientHighWaterByMember, Runnable onReplayedUnderLock) {
    return replayUncheckpointedForReconnect(bucketId, clientHighWaterByMember, null,
        onReplayedUnderLock);
  }

  /**
   * Replays uncheckpointed tail mutations for a specific reconnecting client sink
   * ({@code targetSink}; {@code null} broadcasts to all registered sinks) under
   * {@code synchronized (state)}, pushing replayed batches and trailing watermarks onto the same
   * per-bucket serial FIFO queue before invoking {@code onReplayedUnderLock} and releasing the
   * bucket lock.
   */
  public List<ContinuousVectorEvent> replayUncheckpointedForReconnect(int bucketId,
      Map<String, Long> clientHighWaterByMember, ContinuousVectorEventSink targetSink,
      Runnable onReplayedUnderLock) {
    totalReconnectReplaysHandled.incrementAndGet();
    BucketState state = (onReplayedUnderLock != null)
        ? bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState())
        : bucketStates.get(bucketId);
    if (state == null) {
      return Collections.emptyList();
    }
    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    List<ReplayFloorViolationRecord> floorViolations = new ArrayList<>();
    synchronized (state) {
      TreeMap<String, Long> maxVersionByMember = new TreeMap<>();
      List<TailMutation> toReplay = state.collectReplayableTailForReconnect(bucketId,
          clientHighWaterByMember, enforceContiguousVersions, maxVersionByMember, floorViolations);
      for (TailMutation mutation : toReplay) {
        TailMutation published = publishBeforeReconnectExposureLocked(state, mutation);
        emitted.addAll(evaluateAndDispatch(state, published, true, targetSink));
      }
      emitStreamWatermarksLocked(state, bucketId, maxVersionByMember, targetSink);
      if (onReplayedUnderLock != null) {
        enqueueOrDispatchBarrierLocked(state, onReplayedUnderLock);
      }
    }
    if (!floorViolations.isEmpty()) {
      notifyReplayFloorViolations(floorViolations);
    }
    return emitted;
  }

  /**
   * Atomically validates {@code clientHighWaterByMember[m] >= V_floor[bucketId, m]} across every
   * tracked stream on {@code bucketId}, re-admits {@code subscriberId} into the healthy checkpoint
   * set {@code S_healthy} pinned at {@code clientHighWaterByMember[m]} (preventing concurrent
   * compaction from advancing {@code V_floor} past {@code V_client} during catch-up), and replays
   * strictly {@code (V_client[m], V_S[m]]} onto the per-bucket serial FIFO queue before releasing
   * locks. If any stream violates {@code V_client < V_floor}, {@code subscriberId} is NOT enrolled,
   * {@code resyncRequired} is flagged immediately, and no partial replay is emitted.
   */
  public List<ContinuousVectorEvent> admitAndReplayForReconnect(String subscriberId, int bucketId,
      Map<String, Long> clientHighWaterByMember) {
    return admitAndReplayForReconnect(subscriberId, bucketId, clientHighWaterByMember, null, null);
  }

  public List<ContinuousVectorEvent> admitAndReplayForReconnect(String subscriberId, int bucketId,
      Map<String, Long> clientHighWaterByMember, ContinuousVectorEventSink targetSink,
      Runnable onReplayedUnderLock) {
    return admitAndReplayForReconnectWithResult(subscriberId, bucketId, clientHighWaterByMember,
        targetSink, onReplayedUnderLock).getReplayedEvents();
  }

  /**
   * Executes reconnect admission and replay, returning a {@link ReconnectAdmissionResult} exposing
   * the shared durable replay frontier
   * {@code V_enq_dur[b, m] = min(localContiguousEnq, min_{r in P(b)} V_enq^(r))} reported by
   * backup {@link LowerPinAck}s (the crash-safe prefix guaranteed on all promotable replicas
   * {@code P(b)}).
   *
   * <p>
   * To eliminate any replay-to-live handoff gap when this primary holds local contiguous versions
   * strictly above {@code V_enq_dur} ({@code V_enq^(local) > V_enq_dur}), this method atomically
   * enqueues the full local contiguous replay suffix {@code (V_client, V_enq^(local)]} onto the
   * per-bucket FIFO queue strictly BEFORE invoking {@code onReplayedUnderLock} (which attaches
   * live dispatch at {@code V_enq^(local) + 1}). Thus:
   * <ul>
   * <li>If this primary survives, the subscriber receives {@code (V_client, V_enq^(local)]}
   * followed seamlessly by live {@code V_enq^(local) + 1} with zero skipped versions.</li>
   * <li>If this primary crashes after lower-pin ACK and before dispatch, every promotable backup
   * {@code r in P(b)} honors the lower pin and losslessly replays {@code (V_client, V_enq_dur]}.
   * </li>
   * <li>If an earlier version {@code v} is transiently missing while an acknowledged {@code v + 1}
   * is shadow-buffered in holdback on primary and backups, {@code V_enq^(local) = V_enq_dur = v -
   * 1}; reconnect replays {@code (V_client, v - 1]}, and once {@code v} arrives ({@code < T_gap}),
   * {@code v} and {@code v + 1} drain contiguously in strict ascending order into live dispatch.
   * </li>
   * </ul>
   */
  public ReconnectAdmissionResult admitAndReplayForReconnectWithResult(String subscriberId,
      int bucketId, Map<String, Long> clientHighWaterByMember) {
    return admitAndReplayForReconnectWithResult(subscriberId, bucketId, clientHighWaterByMember,
        null, null);
  }

  public ReconnectAdmissionResult admitAndReplayForReconnectWithResult(String subscriberId,
      int bucketId, Map<String, Long> clientHighWaterByMember, ContinuousVectorEventSink targetSink,
      Runnable onReplayedUnderLock) {
    return admitAndReplayForReconnectWithResult(subscriberId, bucketId, clientHighWaterByMember,
        0L, targetSink, onReplayedUnderLock);
  }

  /**
   * Session-epoch fenced variant of {@link #admitAndReplayForReconnectWithResult}: validates and
   * atomically advances the server's tracked client {@code sessionEpoch} (for {@code subscriberId}
   * on {@code bucketId}, or the bucket-wide single-client epoch when {@code subscriberId} is empty)
   * under {@code (subscriberRegistryLock, state)} strictly before releasing reconnect replay so
   * delayed ACKs carrying a stale {@code sessionEpoch < currentClientSessionEpoch} from a prior
   * session are deterministically rejected and can never advance {@code V_ckpt} past a lower-pinned
   * watermark.
   */
  public ReconnectAdmissionResult admitAndReplayForReconnectWithResult(String subscriberId,
      int bucketId, Map<String, Long> clientHighWaterByMember, long sessionEpoch,
      ContinuousVectorEventSink targetSink, Runnable onReplayedUnderLock) {
    totalReconnectReplaysHandled.incrementAndGet();
    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    List<ReplayFloorViolationRecord> floorViolations = new ArrayList<>();
    Map<String, Long> durableFrontierByMember = new HashMap<>();
    Map<String, Long> localEnqByMember = new HashMap<>();
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      synchronized (state) {
        if (sessionEpoch > 0L) {
          boolean staleEpoch = (subscriberId != null && !subscriberId.isEmpty())
              ? sessionEpoch < state.getSubscriberSessionEpoch(subscriberId)
              : sessionEpoch < state.getCurrentSessionEpoch();
          if (staleEpoch) {
            staleSessionAcksRejectedCount.incrementAndGet();
            return new ReconnectAdmissionResult(false, Collections.emptyList(),
                Collections.emptyMap(), Collections.emptyMap());
          }
        }
        Set<String> trackedMembers = new HashSet<>(state.tailByMember.keySet());
        trackedMembers.addAll(state.replayFloorByMember.keySet());
        if (clientHighWaterByMember != null) {
          trackedMembers.addAll(clientHighWaterByMember.keySet());
        }
        List<String> sortedMembers = new ArrayList<>(trackedMembers);
        Collections.sort(sortedMembers);
        for (String memberId : sortedMembers) {
          long floor = state.replayFloorByMember.getOrDefault(memberId, 0L);
          long clientHw = 0L;
          if (clientHighWaterByMember != null) {
            Long hw = clientHighWaterByMember.get(memberId);
            if (hw != null && hw > 0L) {
              clientHw = hw;
            }
          }
          if (floor > 0L && clientHw < floor) {
            floorViolations.add(
                new ReplayFloorViolationRecord(bucketId, memberId, clientHw, floor));
          }
        }
        if (floorViolations.isEmpty()) {
          CheckpointPinReplicator replicator = this.checkpointPinReplicator;
          long nowMs = System.currentTimeMillis();
          Map<String, Long> minBackupEnqByMember = null;
          if (subscriberId != null && !subscriberId.isEmpty()) {
            if (replicator != null) {
              for (String memberId : sortedMembers) {
                long floor = state.getReplayFloor(memberId);
                long prevCkpt = state.getCheckpoint(memberId);
                Long hw = clientHighWaterByMember != null ? clientHighWaterByMember.get(memberId)
                    : null;
                long clientHw = (hw != null && hw > 0L) ? hw : 0L;
                long pinnedCkpt = Math.max(floor, Math.min(prevCkpt, clientHw));
                try {
                  LowerPinAck ack = replicator.replicateFloorAndCheckpointPinWithAck(bucketId,
                      memberId, subscriberId, floor, pinnedCkpt, sessionEpoch);
                  if (ack != null) {
                    if (minBackupEnqByMember == null) {
                      minBackupEnqByMember = new HashMap<>();
                    }
                    minBackupEnqByMember.put(memberId, ack.getBackupContiguousEnq());
                  }
                } catch (ReplayFloorExceededException backupCompacted) {
                  long effectiveFloor = importBackupFloorLocked(bucketId, state,
                      backupCompacted.getMemberId(), subscriberId, backupCompacted.getBackupFloor(),
                      nowMs);
                  floorViolations.add(new ReplayFloorViolationRecord(bucketId,
                      backupCompacted.getMemberId(), clientHw, effectiveFloor));
                  break;
                }
              }
            }
            if (floorViolations.isEmpty()) {
              registeredCheckpointSubscribers.add(subscriberId);
              if (sessionEpoch > 0L) {
                state.advanceSubscriberSessionEpoch(subscriberId, sessionEpoch);
              }
              Set<String> healthy =
                  Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
              for (String memberId : sortedMembers) {
                clearSubscriberResyncRequired(subscriberId, bucketId, memberId);
                Long hw = clientHighWaterByMember != null ? clientHighWaterByMember.get(memberId)
                    : null;
                long clientHw = (hw != null && hw > 0L) ? hw : 0L;
                state.pinSubscriberAckForAdmission(subscriberId, memberId, clientHw);
                state.pinCheckpointForAdmittedSubscriber(memberId, clientHw);
                state.recomputeMinHealthyCheckpoint(memberId, healthy);
                state.ensureUncoveredHeartbeatTimerInitialized(memberId, nowMs,
                    enforceContiguousVersions);
              }
            }
          } else if (sessionEpoch > 0L) {
            state.advanceSessionEpoch(sessionEpoch);
          }
          if (floorViolations.isEmpty()) {
            for (String memberId : sortedMembers) {
              long localEnq = state.getContiguousHeadVersion(memberId, enforceContiguousVersions);
              localEnqByMember.put(memberId, localEnq);
              long durableEnq = (minBackupEnqByMember != null
                  && minBackupEnqByMember.containsKey(memberId))
                      ? Math.min(localEnq, minBackupEnqByMember.get(memberId))
                      : localEnq;
              durableFrontierByMember.put(memberId, durableEnq);
            }
            Consumer<ReconnectAdmissionResult> preDispatchHook =
                this.afterLowerPinAckBeforeDispatchHookForTest;
            if (preDispatchHook != null) {
              preDispatchHook.accept(new ReconnectAdmissionResult(true, Collections.emptyList(),
                  durableFrontierByMember, localEnqByMember));
            }
            TreeMap<String, Long> maxVersionByMember = new TreeMap<>();
            // Atomically enqueue the full local contiguous suffix (V_client, V_enq^(local)]
            // strictly BEFORE attaching live dispatch at V_enq^(local) + 1 via onReplayedUnderLock,
            // preventing any (V_enq_dur, V_enq^(local)] handoff gap when this primary survives
            // while ReconnectAdmissionResult.durableReplayFrontier still reports V_enq_dur.
            List<TailMutation> toReplay = state.collectReplayableTailForReconnect(bucketId,
                clientHighWaterByMember != null ? clientHighWaterByMember : Collections.emptyMap(),
                enforceContiguousVersions,
                null,
                maxVersionByMember, floorViolations);
            for (TailMutation mutation : toReplay) {
              TailMutation published = publishBeforeReconnectExposureLocked(state, mutation);
              emitted.addAll(evaluateAndDispatch(state, published, true, targetSink));
            }
            emitStreamWatermarksLocked(state, bucketId, maxVersionByMember, targetSink);
            if (onReplayedUnderLock != null) {
              enqueueOrDispatchBarrierLocked(state, onReplayedUnderLock);
            }
          }
        } else if (subscriberId != null && !subscriberId.isEmpty()) {
          for (ReplayFloorViolationRecord rec : floorViolations) {
            markSubscriberResyncRequired(subscriberId, rec.bucketId, rec.memberId);
          }
        }
      }
    }
    if (!floorViolations.isEmpty()) {
      notifyReplayFloorViolations(floorViolations);
      return new ReconnectAdmissionResult(false, Collections.emptyList(), Collections.emptyMap(),
          Collections.emptyMap());
    }
    return new ReconnectAdmissionResult(true, emitted, durableFrontierByMember, localEnqByMember);
  }

  /**
   * Validates a reconnecting or newly joining subscriber's high-water mark against the stream's
   * compacted replay-retention floor {@code V_floor[bucketId, memberId]} before admitting it to
   * uninterrupted continuity. If {@code clientHighWater < V_floor}, immediately flags
   * {@code resyncRequired} and returns {@code false} without enrolling {@code subscriberId}.
   * Otherwise atomically enrolls {@code subscriberId} into {@code S_healthy} pinned at
   * {@code clientHighWater} under {@code (subscriberRegistryLock, state)} so compaction cannot
   * advance {@code V_floor} past {@code clientHighWater} before catch-up replay completes.
   */
  public boolean admitSubscriberForContinuity(String subscriberId, int bucketId, String memberId,
      long clientHighWater) {
    if (memberId == null || memberId.isEmpty()) {
      throw new IllegalArgumentException("memberId must not be null or empty");
    }
    ReplayFloorViolationRecord violation = null;
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      synchronized (state) {
        long floor = state.getReplayFloor(memberId);
        if (floor > 0L && clientHighWater < floor) {
          violation = new ReplayFloorViolationRecord(bucketId, memberId, clientHighWater, floor);
          if (subscriberId != null && !subscriberId.isEmpty()) {
            markSubscriberResyncRequired(subscriberId, bucketId, memberId);
          }
        } else if (subscriberId != null && !subscriberId.isEmpty()) {
          CheckpointPinReplicator replicator = this.checkpointPinReplicator;
          long sanitizedHw = Math.max(0L, clientHighWater);
          if (replicator != null) {
            long prevCkpt = state.getCheckpoint(memberId);
            long pinnedCkpt = Math.max(floor, Math.min(prevCkpt, sanitizedHw));
            try {
              replicator.replicateFloorAndCheckpointPin(bucketId, memberId, subscriberId, floor,
                  pinnedCkpt);
            } catch (ReplayFloorExceededException backupCompacted) {
              long effectiveFloor = importBackupFloorLocked(bucketId, state,
                  backupCompacted.getMemberId(), subscriberId, backupCompacted.getBackupFloor(),
                  System.currentTimeMillis());
              violation =
                  new ReplayFloorViolationRecord(bucketId, memberId, sanitizedHw, effectiveFloor);
            }
          }
          if (violation == null) {
            long nowMs = System.currentTimeMillis();
            registeredCheckpointSubscribers.add(subscriberId);
            clearSubscriberResyncRequired(subscriberId, bucketId, memberId);
            state.pinSubscriberAckForAdmission(subscriberId, memberId, sanitizedHw);
            state.pinCheckpointForAdmittedSubscriber(memberId, sanitizedHw);
            Set<String> healthy =
                Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
            state.recomputeMinHealthyCheckpoint(memberId, healthy);
            state.ensureUncoveredHeartbeatTimerInitialized(memberId, nowMs,
                enforceContiguousVersions);
          }
        }
      }
    }
    if (violation != null) {
      notifyReplayFloorViolations(Collections.singletonList(violation));
      return false;
    }
    return true;
  }

  /**
   * Validates every tracked member stream on {@code bucketId} against
   * {@code clientHighWaterByMember}; flags {@code resyncRequired} for any stream whose compacted
   * replay floor {@code V_floor[bucketId, m]} exceeds {@code clientHighWaterByMember[m]}.
   *
   * @return {@code true} if all streams satisfy {@code V_client >= V_floor}, or {@code false} if
   *         one or more streams require full snapshot resynchronization.
   */
  public boolean admitSubscriberForContinuity(int bucketId,
      Map<String, Long> clientHighWaterByMember) {
    return admitSubscriberForContinuity(null, bucketId, clientHighWaterByMember);
  }

  /**
   * Validates every tracked member stream on {@code bucketId} against
   * {@code clientHighWaterByMember} and, if all streams satisfy {@code V_client >= V_floor} and
   * {@code subscriberId} is non-empty, atomically enrolls {@code subscriberId} into
   * {@code S_healthy} pinned at {@code clientHighWaterByMember[m]} across all tracked streams.
   */
  public boolean admitSubscriberForContinuity(String subscriberId, int bucketId,
      Map<String, Long> clientHighWaterByMember) {
    List<ReplayFloorViolationRecord> violations = new ArrayList<>();
    synchronized (subscriberRegistryLock) {
      BucketState state = (subscriberId != null && !subscriberId.isEmpty())
          ? bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState())
          : bucketStates.get(bucketId);
      if (state == null) {
        return true;
      }
      synchronized (state) {
        Set<String> trackedMembers = new HashSet<>(state.replayFloorByMember.keySet());
        trackedMembers.addAll(state.tailByMember.keySet());
        if (clientHighWaterByMember != null) {
          trackedMembers.addAll(clientHighWaterByMember.keySet());
        }
        List<String> members = new ArrayList<>(trackedMembers);
        Collections.sort(members);
        for (String memberId : members) {
          long floor = state.replayFloorByMember.getOrDefault(memberId, 0L);
          long clientHw = 0L;
          if (clientHighWaterByMember != null) {
            Long hw = clientHighWaterByMember.get(memberId);
            if (hw != null && hw > 0L) {
              clientHw = hw;
            }
          }
          if (floor > 0L && clientHw < floor) {
            violations.add(new ReplayFloorViolationRecord(bucketId, memberId, clientHw, floor));
          }
        }
        if (violations.isEmpty() && subscriberId != null && !subscriberId.isEmpty()) {
          CheckpointPinReplicator replicator = this.checkpointPinReplicator;
          if (replicator != null) {
            for (String memberId : members) {
              long floor = state.getReplayFloor(memberId);
              long prevCkpt = state.getCheckpoint(memberId);
              Long hw = clientHighWaterByMember != null ? clientHighWaterByMember.get(memberId)
                  : null;
              long clientHw = (hw != null && hw > 0L) ? hw : 0L;
              long pinnedCkpt = Math.max(floor, Math.min(prevCkpt, clientHw));
              try {
                replicator.replicateFloorAndCheckpointPin(bucketId, memberId, subscriberId, floor,
                    pinnedCkpt);
              } catch (ReplayFloorExceededException backupCompacted) {
                long effectiveFloor = importBackupFloorLocked(bucketId, state,
                    backupCompacted.getMemberId(), subscriberId, backupCompacted.getBackupFloor(),
                    System.currentTimeMillis());
                violations.add(new ReplayFloorViolationRecord(bucketId,
                    backupCompacted.getMemberId(), clientHw, effectiveFloor));
                break;
              }
            }
          }
          if (violations.isEmpty()) {
            long nowMs = System.currentTimeMillis();
            registeredCheckpointSubscribers.add(subscriberId);
            Set<String> healthy =
                Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
            for (String memberId : members) {
              clearSubscriberResyncRequired(subscriberId, bucketId, memberId);
              Long hw = clientHighWaterByMember != null ? clientHighWaterByMember.get(memberId)
                  : null;
              long clientHw = (hw != null && hw > 0L) ? hw : 0L;
              state.pinSubscriberAckForAdmission(subscriberId, memberId, clientHw);
              state.pinCheckpointForAdmittedSubscriber(memberId, clientHw);
              state.recomputeMinHealthyCheckpoint(memberId, healthy);
              state.ensureUncoveredHeartbeatTimerInitialized(memberId, nowMs,
                  enforceContiguousVersions);
            }
          }
        } else if (!violations.isEmpty() && subscriberId != null && !subscriberId.isEmpty()) {
          for (ReplayFloorViolationRecord rec : violations) {
            markSubscriberResyncRequired(subscriberId, rec.bucketId, rec.memberId);
          }
        }
      }
    }
    if (!violations.isEmpty()) {
      notifyReplayFloorViolations(violations);
      return false;
    }
    return true;
  }

  /**
   * Advances checkpoint {@code V_ckpt[bucketId, memberId]} monotonically up to
   * {@code ackedVersion} (maintaining {@code V_ckpt[b, m] <= V_client[b, m]}) and compacts tail
   * entries with {@code regionVersion <= V_ckpt[b, m]}, advancing {@code V_floor[b, m]}.
   */
  public void acknowledgeCheckpoint(int bucketId, String memberId, long ackedVersion) {
    if (memberId == null || memberId.isEmpty() || ackedVersion <= 0L) {
      return;
    }
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    state.advanceCheckpoint(memberId, ackedVersion);
  }

  /**
   * Session-epoch fenced variant of {@link #acknowledgeCheckpoint(int, String, long)}: strictly
   * rejects/ignores any delayed ACK carrying {@code sessionEpoch < currentClientSessionEpoch} on
   * {@code bucketId} (e.g., arriving after a reconnect/lower-pin bumped the client session epoch)
   * so stale ACKs can never advance {@code V_ckpt} or compact past a lower-pinned watermark.
   *
   * @return {@code true} if the ACK epoch was current and applied, or {@code false} if rejected as
   *         stale.
   */
  public boolean acknowledgeCheckpoint(int bucketId, String memberId, long ackedVersion,
      long sessionEpoch) {
    if (memberId == null || memberId.isEmpty() || ackedVersion <= 0L) {
      return false;
    }
    if (sessionEpoch <= 0L) {
      throw new IllegalArgumentException("sessionEpoch must be > 0, got: " + sessionEpoch);
    }
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    boolean accepted = state.advanceCheckpointWithEpoch(memberId, ackedVersion, sessionEpoch);
    if (!accepted) {
      staleSessionAcksRejectedCount.incrementAndGet();
    }
    return accepted;
  }

  /**
   * Advances the server-side single-client session epoch fence for {@code bucketId} monotonically.
   * Any subsequent {@link #acknowledgeCheckpoint(int, String, long, long)} with a smaller epoch is
   * deterministically rejected.
   */
  public boolean advanceClientSessionEpoch(int bucketId, long sessionEpoch) {
    if (sessionEpoch <= 0L) {
      throw new IllegalArgumentException("sessionEpoch must be > 0, got: " + sessionEpoch);
    }
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    return state.advanceSessionEpoch(sessionEpoch);
  }

  public long getClientSessionEpoch(int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getCurrentSessionEpoch();
  }

  public boolean advanceSubscriberSessionEpoch(String subscriberId, int bucketId,
      long sessionEpoch) {
    if (subscriberId == null || subscriberId.isEmpty()) {
      throw new IllegalArgumentException("subscriberId must not be null or empty");
    }
    if (sessionEpoch <= 0L) {
      throw new IllegalArgumentException("sessionEpoch must be > 0, got: " + sessionEpoch);
    }
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    return state.advanceSubscriberSessionEpoch(subscriberId, sessionEpoch);
  }

  public long getSubscriberSessionEpoch(String subscriberId, int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getSubscriberSessionEpoch(subscriberId);
  }

  /**
   * Advances logical replicated checkpoint {@code V_ckpt[bucketId, memberId]} monotonically without
   * yet compacting tail entries in {@code (V_floor[b, m], V_ckpt[b, m]]} (preserving the joint
   * invariant {@code V_floor <= V_ckpt} so returning subscribers with
   * {@code V_floor <= V_client < V_ckpt} replay strictly above {@code V_client} without gaps).
   */
  public void recordReplicatedCheckpoint(int bucketId, String memberId, long checkpointVersion) {
    if (memberId == null || memberId.isEmpty() || checkpointVersion <= 0L) {
      return;
    }
    BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
    state.advanceCheckpointWithoutCompaction(memberId, checkpointVersion);
  }

  /**
   * Atomically applies a replicated {@code (V_floor, V_ckpt)} pair on a replica under
   * {@code (subscriberRegistryLock, state)}: physically compacts ONLY entries
   * {@code <= replicatedFloor} while advancing {@code V_floor} to {@code replicatedFloor} in the
   * same critical section, evicts any healthy subscriber with {@code ack < V_floor} into
   * {@code resyncRequired}, and preserves {@code V_floor <= V_ckpt} with every version in
   * {@code (V_floor, V_head]} retained.
   */
  public void applyReplicatedFloorAndCheckpoint(int bucketId, String memberId, long replicatedFloor,
      long replicatedCheckpoint) {
    if (memberId == null || memberId.isEmpty()) {
      return;
    }
    long sanitizedFloor = Math.max(0L, replicatedFloor);
    long sanitizedCkpt = Math.max(sanitizedFloor, replicatedCheckpoint);
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      synchronized (state) {
        if (sanitizedFloor > 0L) {
          state.compactToFloor(memberId, sanitizedFloor);
          long effectiveFloor = state.getReplayFloor(memberId);
          RvvStreamKey streamKey = new RvvStreamKey(bucketId, memberId);
          List<String> lagging = null;
          for (String subId : registeredCheckpointSubscribers) {
            if (state.getSubscriberAck(subId, memberId) < effectiveFloor) {
              if (lagging == null) {
                lagging = new ArrayList<>(2);
              }
              lagging.add(subId);
            }
          }
          if (lagging != null) {
            Set<String> resyncSubs = resyncRequiredSubscribersByStream.computeIfAbsent(streamKey,
                ignored -> ConcurrentHashMap.newKeySet());
            for (String subId : lagging) {
              registeredCheckpointSubscribers.remove(subId);
              state.removeSubscriberAckForMember(subId, memberId);
              resyncSubs.add(subId);
            }
          }
        }
        if (sanitizedCkpt > 0L) {
          long effectiveFloor = state.getReplayFloor(memberId);
          long cappedCkpt = sanitizedCkpt;
          if (!registeredCheckpointSubscribers.isEmpty()) {
            long minHealthyAck = Long.MAX_VALUE;
            for (String subId : registeredCheckpointSubscribers) {
              long ack = state.getSubscriberAck(subId, memberId);
              if (ack < minHealthyAck) {
                minHealthyAck = ack;
              }
            }
            if (minHealthyAck != Long.MAX_VALUE && minHealthyAck >= effectiveFloor) {
              cappedCkpt = Math.max(effectiveFloor, Math.min(sanitizedCkpt, minHealthyAck));
            }
          }
          state.advanceCheckpointWithoutCompaction(memberId, cappedCkpt);
        }
      }
    }
  }

  /**
   * Atomically applies a synchronously replicated lower-pin {@code (V_floor, V_ckpt_lowered)} and
   * enrolled subscriber ID on a backup replica under {@code (subscriberRegistryLock, state)},
   * lowering {@code V_ckpt} to {@code max(V_floor, min(V_ckpt, replicatedCheckpoint))} so a
   * promoted survivor honors the lower pin against {@link #compactUpToCheckpoint(int, String)} and
   * preserves {@code oldestUncoveredMutationTimeMs} monotonically for {@code (V_ckpt, V_enq]}.
   *
   * <p>
   * If this backup has ALREADY compacted past {@code replicatedCheckpoint}
   * ({@code V_floor^(backup) > replicatedCheckpoint}, e.g., after an interrupted floor
   * propagation),
   * this backup refuses enrollment, marks {@code resyncRequired} for {@code subscriberId}, and
   * returns {@code false}.
   *
   * @return {@code true} if the lower pin was durably protected on this backup, or {@code false} if
   *         this backup's floor already exceeded {@code replicatedCheckpoint}.
   */
  public boolean applyReplicatedLowerPin(int bucketId, String memberId, String subscriberId,
      long replicatedFloor, long replicatedCheckpoint) {
    if (memberId == null || memberId.isEmpty()) {
      return true;
    }
    long sanitizedFloor = Math.max(0L, replicatedFloor);
    long sanitizedCkpt = Math.max(sanitizedFloor, replicatedCheckpoint);
    long nowMs = System.currentTimeMillis();
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      synchronized (state) {
        if (sanitizedFloor > 0L) {
          state.compactToFloor(memberId, sanitizedFloor);
        }
        long effectiveFloor = state.getReplayFloor(memberId);
        if (effectiveFloor > sanitizedCkpt) {
          resyncRequiredStreams.add(new RvvStreamKey(bucketId, memberId));
          if (subscriberId != null && !subscriberId.isEmpty()) {
            markSubscriberResyncRequired(subscriberId, bucketId, memberId);
          }
          return false;
        }
        long targetCkpt = Math.max(effectiveFloor, sanitizedCkpt);
        if (subscriberId != null && !subscriberId.isEmpty()) {
          registeredCheckpointSubscribers.add(subscriberId);
          clearSubscriberResyncRequired(subscriberId, bucketId, memberId);
          state.pinSubscriberAckForAdmission(subscriberId, memberId, targetCkpt);
        }
        state.pinCheckpointForAdmittedSubscriber(memberId, targetCkpt);
        state.ensureUncoveredHeartbeatTimerInitialized(memberId, nowMs, enforceContiguousVersions);
        return true;
      }
    }
  }

  /**
   * Strict variant of {@link #applyReplicatedLowerPin} that throws
   * {@link ReplayFloorExceededException} if this backup already compacted past
   * {@code replicatedCheckpoint}, allowing the primary's {@link CheckpointPinReplicator} to abort
   * reconnect admission deterministically into {@code RESYNC_REQUIRED}.
   */
  public void applyReplicatedLowerPinOrThrow(int bucketId, String memberId, String subscriberId,
      long replicatedFloor, long replicatedCheckpoint) {
    applyReplicatedLowerPinWithAck(bucketId, memberId, subscriberId, replicatedFloor,
        replicatedCheckpoint);
  }

  /**
   * Atomically applies a synchronously replicated lower-pin on this backup replica under
   * {@code (subscriberRegistryLock, state)}, throwing {@link ReplayFloorExceededException} if this
   * backup already compacted past {@code replicatedCheckpoint}, and otherwise returning a
   * {@link LowerPinAck} carrying BOTH {@code V_floor^(backup)} and {@code V_enq^(backup)} read in
   * the same critical section.
   */
  public LowerPinAck applyReplicatedLowerPinWithAck(int bucketId, String memberId,
      String subscriberId, long replicatedFloor, long replicatedCheckpoint) {
    return applyReplicatedLowerPinWithAck(bucketId, memberId, subscriberId, replicatedFloor,
        replicatedCheckpoint, 0L);
  }

  /**
   * Session-epoch-aware variant of {@link #applyReplicatedLowerPinWithAck} that also replicates the
   * client's bumped {@code sessionEpoch} onto this backup replica so delayed stale-epoch ACKs
   * arriving after backup promotion are strictly rejected.
   */
  public LowerPinAck applyReplicatedLowerPinWithAck(int bucketId, String memberId,
      String subscriberId, long replicatedFloor, long replicatedCheckpoint, long sessionEpoch) {
    if (memberId == null || memberId.isEmpty()) {
      return new LowerPinAck(bucketId, "", 0L, 0L);
    }
    long sanitizedFloor = Math.max(0L, replicatedFloor);
    long sanitizedCkpt = Math.max(sanitizedFloor, replicatedCheckpoint);
    long nowMs = System.currentTimeMillis();
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      synchronized (state) {
        if (sanitizedFloor > 0L) {
          state.compactToFloor(memberId, sanitizedFloor);
        }
        long effectiveFloor = state.getReplayFloor(memberId);
        if (effectiveFloor > sanitizedCkpt) {
          resyncRequiredStreams.add(new RvvStreamKey(bucketId, memberId));
          if (subscriberId != null && !subscriberId.isEmpty()) {
            markSubscriberResyncRequired(subscriberId, bucketId, memberId);
          }
          throw new ReplayFloorExceededException(bucketId, memberId, sanitizedCkpt, effectiveFloor);
        }
        long targetCkpt = Math.max(effectiveFloor, sanitizedCkpt);
        if (subscriberId != null && !subscriberId.isEmpty()) {
          registeredCheckpointSubscribers.add(subscriberId);
          clearSubscriberResyncRequired(subscriberId, bucketId, memberId);
          state.pinSubscriberAckForAdmission(subscriberId, memberId, targetCkpt);
          if (sessionEpoch > 0L) {
            state.advanceSubscriberSessionEpoch(subscriberId, sessionEpoch);
          }
        } else if (sessionEpoch > 0L) {
          state.advanceSessionEpoch(sessionEpoch);
        }
        state.pinCheckpointForAdmittedSubscriber(memberId, targetCkpt);
        state.ensureUncoveredHeartbeatTimerInitialized(memberId, nowMs, enforceContiguousVersions);
        long backupEnq = state.getContiguousHeadVersion(memberId, enforceContiguousVersions);
        return new LowerPinAck(bucketId, memberId, effectiveFloor, backupEnq);
      }
    }
  }

  /**
   * Atomically compacts tail entries up to the current {@code V_ckpt[bucketId, memberId]} and
   * advances {@code V_floor[bucketId, memberId]} to match in the same
   * {@code (subscriberRegistryLock, state)} critical section, so any subsequent returning
   * subscriber below the new floor is rejected into {@code resyncRequired} and any admitted
   * lower-pinned subscriber protects {@code (V_client, V_head]}.
   *
   * @return resulting {@code V_floor[bucketId, memberId]}.
   */
  public long compactUpToCheckpoint(int bucketId, String memberId) {
    if (memberId == null || memberId.isEmpty()) {
      return 0L;
    }
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.get(bucketId);
      if (state == null) {
        return 0L;
      }
      synchronized (state) {
        long target = state.getCheckpoint(memberId);
        if (target > 0L) {
          state.compactToFloor(memberId, target);
        }
        return state.getReplayFloor(memberId);
      }
    }
  }

  /**
   * Registers a healthy subscriber whose ACK stream participates in the bounded
   * {@code min_{i in healthy} ack[i]} checkpoint calculation.
   */
  public void registerSubscriberForCheckpoint(String subscriberId) {
    if (subscriberId == null || subscriberId.isEmpty()) {
      throw new IllegalArgumentException("subscriberId must not be null or empty");
    }
    synchronized (subscriberRegistryLock) {
      registeredCheckpointSubscribers.add(subscriberId);
    }
  }

  /**
   * Removes a subscriber from healthy checkpoint tracking and immediately advances {@code V_ckpt}
   * unconditionally to {@code min_{i in remainingHealthy} ack[i]} across all active streams. When
   * both {@code S_healthy} and the active subscription set {@code S} become empty, compacts any
   * remaining tail entries and advances {@code V_floor} and {@code V_ckpt} cleanly to {@code V_S}.
   */
  public boolean unregisterSubscriberForCheckpoint(String subscriberId) {
    if (subscriberId == null || subscriberId.isEmpty()) {
      return false;
    }
    synchronized (subscriberRegistryLock) {
      boolean removed = registeredCheckpointSubscribers.remove(subscriberId);
      if (!removed) {
        return false;
      }
      Set<String> healthy =
          Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
      boolean emptyAll = healthy.isEmpty() && router.getSubscriptionCount() == 0;
      for (BucketState state : bucketStates.values()) {
        state.removeSubscriberFromAcks(subscriberId, healthy);
        if (emptyAll) {
          state.advanceFloorForEmptyHealthySet();
        }
      }
      return true;
    }
  }

  public Set<String> getRegisteredCheckpointSubscribers() {
    synchronized (subscriberRegistryLock) {
      return Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
    }
  }

  /**
   * Records a healthy subscriber ACK {@code ack[subscriberId, bucketId, memberId]} monotonically
   * and advances server checkpoint {@code V_ckpt[bucketId, memberId]} unconditionally to
   * {@code min_{i in healthy} ack[i]} without lagging behind on idle tails or staggered arrival
   * order.
   *
   * @return resulting {@code V_ckpt[bucketId, memberId]}.
   */
  public long acknowledgeSubscriberCheckpoint(String subscriberId, int bucketId, String memberId,
      long ackedVersion) {
    if (subscriberId == null || subscriberId.isEmpty()) {
      throw new IllegalArgumentException("subscriberId must not be null or empty");
    }
    if (memberId == null || memberId.isEmpty() || ackedVersion <= 0L) {
      return getCheckpointVersion(bucketId, memberId);
    }
    synchronized (subscriberRegistryLock) {
      registeredCheckpointSubscribers.add(subscriberId);
      Set<String> healthy =
          Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      return state.recordSubscriberAck(subscriberId, memberId, ackedVersion, healthy);
    }
  }

  /**
   * Session-epoch fenced variant of
   * {@link #acknowledgeSubscriberCheckpoint(String, int, String, long)}: strictly rejects/ignores
   * any delayed ACK carrying {@code sessionEpoch < currentSubscriberSessionEpoch} so stale ACKs
   * arriving after reconnect/lower-pin can never advance {@code V_ckpt} past a lower-pinned
   * watermark.
   *
   * @return resulting {@code V_ckpt[bucketId, memberId]} (unchanged when rejected as stale).
   */
  public long acknowledgeSubscriberCheckpoint(String subscriberId, int bucketId, String memberId,
      long ackedVersion, long sessionEpoch) {
    if (subscriberId == null || subscriberId.isEmpty()) {
      throw new IllegalArgumentException("subscriberId must not be null or empty");
    }
    if (sessionEpoch <= 0L) {
      throw new IllegalArgumentException("sessionEpoch must be > 0, got: " + sessionEpoch);
    }
    if (memberId == null || memberId.isEmpty() || ackedVersion <= 0L) {
      return getCheckpointVersion(bucketId, memberId);
    }
    synchronized (subscriberRegistryLock) {
      BucketState state = bucketStates.computeIfAbsent(bucketId, ignored -> new BucketState());
      long[] resultingCkpt = new long[1];
      synchronized (state) {
        if (sessionEpoch < state.getSubscriberSessionEpoch(subscriberId)) {
          staleSessionAcksRejectedCount.incrementAndGet();
          return state.getCheckpoint(memberId);
        }
        registeredCheckpointSubscribers.add(subscriberId);
        Set<String> healthy =
            Collections.unmodifiableSet(new HashSet<>(registeredCheckpointSubscribers));
        if (!state.recordSubscriberAckWithEpoch(subscriberId, memberId, ackedVersion, sessionEpoch,
            healthy, resultingCkpt)) {
          staleSessionAcksRejectedCount.incrementAndGet();
        }
        return resultingCkpt[0];
      }
    }
  }

  public long getSubscriberCheckpointAck(String subscriberId, int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getSubscriberAck(subscriberId, memberId);
  }

  /**
   * Alias for {@link #acknowledgeCheckpoint(int, String, long)} that advances {@code V_ckpt} and
   * compacts acknowledged tail entries up to {@code ackedVersion}.
   */
  public void compactUpTo(int bucketId, String memberId, long ackedVersion) {
    acknowledgeCheckpoint(bucketId, memberId, ackedVersion);
  }

  public long getCheckpointVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getCheckpoint(memberId);
  }

  public long getReplayFloorVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getReplayFloor(memberId);
  }

  /**
   * Returns {@code V_recv[bucketId, memberId]}: the highest RVV version physically received or
   * observed on this replica (including out-of-order entries buffered in holdback).
   */
  public long getReceivedHeadVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getStreamHeadVersion(memberId);
  }

  /**
   * Returns {@code V_contig[bucketId, memberId]}: the highest contiguous recoverable RVV version
   * with zero holes in {@code (V_floor, V_contig]}; reconnect replay sets {@code V_S = V_contig}
   * and hands off live dispatch strictly at {@code V_contig + 1}.
   */
  public long getContiguousHeadVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getContiguousHeadVersion(memberId, enforceContiguousVersions);
  }

  /**
   * Returns {@code V_enq[bucketId, memberId]}: the highest contiguous admitted/enqueued RVV
   * version (distinct from {@link #getSinkDispatchedVersion(int, String)} {@code V_disp} when
   * async FIFO dispatch batches are still queued).
   */
  public long getEnqueuedHeadVersion(int bucketId, String memberId) {
    return getContiguousHeadVersion(bucketId, memberId);
  }

  /**
   * Returns {@code V_canon[bucketId, memberId]} (durable canonical frontier): the highest
   * contiguous RVV version whose admission match set is confirmed
   * {@link TailMutation.AdmissionMatchState#CANONICAL} (advancing strictly over contiguous
   * {@code CANONICAL} entries and never crossing a {@code SPECULATIVE} unconfirmed entry).
   */
  public long getDurableCanonicalFrontier(int bucketId, String memberId) {
    if (memberId == null || memberId.isEmpty()) {
      return 0L;
    }
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L
        : state.getDurableCanonicalFrontier(memberId, enforceContiguousVersions);
  }

  /**
   * Returns {@code V_disp[bucketId, memberId]}: the highest live (non-replayed) RVV version
   * actually delivered to downstream event sinks by the per-bucket FIFO drainer.
   */
  public long getSinkDispatchedVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getSinkDeliveredVersion(memberId);
  }

  /**
   * Returns the number of undispatched batches currently queued in {@code bucketId}'s per-bucket
   * FIFO dispatch queue.
   */
  public int getPendingDispatchQueueSize(int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0 : state.pendingDispatchBatches.size();
  }

  /**
   * Returns {@code oldestUncoveredMutationTimeMs[bucketId, memberId]} ({@code 0} when no uncovered
   * contiguous mutations are pending an age-bounded watermark heartbeat).
   */
  public long getOldestUncoveredMutationTimeMs(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getOldestUncoveredMutationTimeMs(memberId);
  }

  public int getMaxTailPerStream() {
    return maxTailPerStream;
  }

  public long getLastDispatchedVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getLastDispatchedVersion(memberId);
  }

  public long getNextExpectedVersion(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 1L : state.getNextExpectedVersion(memberId);
  }

  public int getTailSize(int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0 : state.getTailSize();
  }

  /**
   * Returns the physical tail occupancy {@code |tail[bucketId, memberId]|} currently retained on
   * this replica for {@code memberId}. Because {@code applyReplicatedLowerPin} and
   * {@code compactToFloor} only delete entries {@code <= V_floor} and never add entries, across
   * partial lower-pin replication and up to {@code f} promotions every promoted replica
   * {@code r*}'s occupancy satisfies {@code |tail_{r*}(t)| <= max_r |tail_r(t_0)| + |arrivals(t_0,
   * t]|}.
   */
  public int getTailSize(int bucketId, String memberId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0 : state.getTailSize(memberId);
  }

  public int getHoldbackSize(int bucketId) {
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0 : state.getHoldbackSize();
  }

  /**
   * Returns the original opening timestamp (epoch milliseconds) of the oldest open out-of-order
   * holdback gap on {@code (bucketId, memberId)}, or {@code 0} if no holdback gap is open.
   * Neither lower-pin admission ({@link #admitAndReplayForReconnect}) nor replicated lower-pin
   * application ({@link #applyReplicatedLowerPin}) resets this anchor, so an open gap carries its
   * inherited age {@code g_0 = max(0, t_0 - gapStartMs)} across {@code t_0}, requiring
   * {@code g_0 + Delta_tot < maxHoldbackAgeMillis} to avoid age-based gap closure.
   */
  public long getHoldbackGapStartTimeMs(int bucketId, String memberId) {
    if (memberId == null || memberId.isEmpty()) {
      return 0L;
    }
    BucketState state = bucketStates.get(bucketId);
    return state == null ? 0L : state.getHoldbackGapStartTimeMs(memberId);
  }

  /**
   * Returns the inherited age {@code g_0 = max(0, nowMillis - gapStartMs)} (milliseconds) of the
   * oldest open out-of-order holdback gap on {@code (bucketId, memberId)} as of {@code nowMillis},
   * or {@code 0} if no holdback gap is open.
   */
  public long getHoldbackGapAgeMillis(int bucketId, String memberId, long nowMillis) {
    long startMs = getHoldbackGapStartTimeMs(bucketId, memberId);
    if (startMs <= 0L) {
      return 0L;
    }
    return Math.max(0L, nowMillis - startMs);
  }

  /**
   * Convenience overload of {@link #getHoldbackGapAgeMillis(int, String, long)} using
   * {@link System#currentTimeMillis()}.
   */
  public long getHoldbackGapAgeMillis(int bucketId, String memberId) {
    return getHoldbackGapAgeMillis(bucketId, memberId, System.currentTimeMillis());
  }

  public long getTailOverflowCount() {
    return tailOverflowCount.get();
  }

  public boolean isResyncRequired(int bucketId, String memberId) {
    if (memberId == null || memberId.isEmpty()) {
      return false;
    }
    return resyncRequiredStreams.contains(new RvvStreamKey(bucketId, memberId));
  }

  public boolean isSubscriberResyncRequired(String subscriberId, int bucketId, String memberId) {
    if (subscriberId == null || subscriberId.isEmpty() || memberId == null || memberId.isEmpty()) {
      return false;
    }
    Set<String> subs = resyncRequiredSubscribersByStream.get(new RvvStreamKey(bucketId, memberId));
    return subs != null && subs.contains(subscriberId);
  }

  public Set<String> getResyncRequiredSubscribers(int bucketId, String memberId) {
    if (memberId == null || memberId.isEmpty()) {
      return Collections.emptySet();
    }
    Set<String> subs = resyncRequiredSubscribersByStream.get(new RvvStreamKey(bucketId, memberId));
    return subs == null ? Collections.emptySet() : Collections.unmodifiableSet(new HashSet<>(subs));
  }

  public Set<RvvStreamKey> getResyncRequiredStreams() {
    return Collections.unmodifiableSet(resyncRequiredStreams);
  }

  public void clearResyncRequired(int bucketId, String memberId) {
    if (memberId == null || memberId.isEmpty()) {
      return;
    }
    RvvStreamKey key = new RvvStreamKey(bucketId, memberId);
    resyncRequiredStreams.remove(key);
    resyncRequiredSubscribersByStream.remove(key);
  }

  public void onBucketRemoved(int bucketId) {
    bucketStates.remove(bucketId);
    resyncRequiredStreams.removeIf(key -> key.getBucketId() == bucketId);
    resyncRequiredSubscribersByStream.keySet().removeIf(key -> key.getBucketId() == bucketId);
  }

  private void markSubscriberResyncRequired(String subscriberId, int bucketId, String memberId) {
    resyncRequiredSubscribersByStream
        .computeIfAbsent(new RvvStreamKey(bucketId, memberId),
            ignored -> ConcurrentHashMap.newKeySet())
        .add(subscriberId);
  }

  private void clearSubscriberResyncRequired(String subscriberId, int bucketId, String memberId) {
    RvvStreamKey key = new RvvStreamKey(bucketId, memberId);
    Set<String> subs = resyncRequiredSubscribersByStream.get(key);
    if (subs != null) {
      subs.remove(subscriberId);
      if (subs.isEmpty()) {
        resyncRequiredSubscribersByStream.remove(key, subs);
      }
    }
  }

  /**
   * Atomically executes the full backup-compaction floor-import transition under
   * {@code (subscriberRegistryLock, state)} when a promotable backup rejects lower-pin replication
   * with {@link ReplayFloorExceededException} ({@code importedFloor > V_client}):
   * <ol>
   * <li>Advances {@code V_floor = max(V_floor, importedFloor)} and compacts local tail entries
   * {@code <= V_floor}.</li>
   * <li>Transitions EVERY subscriber below {@code V_floor} (both the rejected reconnecting
   * subscriber AND every active healthy subscriber in {@code S_healthy} with {@code ack < V_floor})
   * to {@code RESYNC_REQUIRED} and removes them from {@code S_healthy}.</li>
   * <li>Atomically recomputes {@code V_ckpt = min(V_enq, max(V_floor, minRemainingHealthyAck))} (or
   * {@code V_enq} when {@code S_healthy} becomes empty), unconditionally preserving
   * {@code V_floor <= V_ckpt <= V_enq}.</li>
   * <li>Reconciles the uncovered heartbeat age timer: clears it if {@code V_enq <= V_ckpt}, or
   * preserves the strictly monotone {@code min} anchor for the oldest uncovered version
   * {@code > V_ckpt} if {@code V_enq > V_ckpt}.</li>
   * </ol>
   *
   * @return resulting {@code V_floor[bucketId, memberId]}.
   */
  private long importBackupFloorLocked(int bucketId, BucketState state, String memberId,
      String rejectedSubscriberId, long importedFloor, long nowMs) {
    state.compactToFloor(memberId, importedFloor);
    long newFloor = state.getReplayFloor(memberId);
    RvvStreamKey streamKey = new RvvStreamKey(bucketId, memberId);
    resyncRequiredStreams.add(streamKey);

    if (rejectedSubscriberId != null && !rejectedSubscriberId.isEmpty()) {
      registeredCheckpointSubscribers.remove(rejectedSubscriberId);
      state.removeSubscriberAckForMember(rejectedSubscriberId, memberId);
      markSubscriberResyncRequired(rejectedSubscriberId, bucketId, memberId);
    }

    List<String> laggingHealthy = null;
    for (String subId : registeredCheckpointSubscribers) {
      if (state.getSubscriberAck(subId, memberId) < newFloor) {
        if (laggingHealthy == null) {
          laggingHealthy = new ArrayList<>(2);
        }
        laggingHealthy.add(subId);
      }
    }
    if (laggingHealthy != null) {
      for (String subId : laggingHealthy) {
        registeredCheckpointSubscribers.remove(subId);
        state.removeSubscriberAckForMember(subId, memberId);
        markSubscriberResyncRequired(subId, bucketId, memberId);
      }
    }

    long vEnq = state.getContiguousHeadVersion(memberId, enforceContiguousVersions);
    long targetCkpt;
    if (!registeredCheckpointSubscribers.isEmpty()) {
      long minHealthyAck = Long.MAX_VALUE;
      for (String subId : registeredCheckpointSubscribers) {
        long ack = state.getSubscriberAck(subId, memberId);
        if (ack < minHealthyAck) {
          minHealthyAck = ack;
        }
      }
      targetCkpt = Math.min(vEnq, Math.max(newFloor, minHealthyAck));
    } else {
      targetCkpt = Math.max(newFloor, vEnq);
    }
    state.setCheckpointExact(memberId, targetCkpt);

    if (vEnq <= targetCkpt) {
      state.resetHeartbeatCounter(memberId);
    } else {
      state.ensureUncoveredHeartbeatTimerInitialized(memberId, nowMs, enforceContiguousVersions);
    }
    return newFloor;
  }

  private void reconcileOverflowRecordsLocked(BucketState state,
      List<TailOverflowRecord> overflowRecords) {
    if (overflowRecords == null || overflowRecords.isEmpty()) {
      return;
    }
    Set<String> seenMembers = new HashSet<>();
    for (TailOverflowRecord rec : overflowRecords) {
      if (seenMembers.add(rec.memberId)) {
        reconcileOverflowLocked(rec.bucketId, state, rec.memberId);
      }
    }
  }

  /**
   * Atomically restores the joint {@code V_floor <= V_ckpt} invariant under
   * {@code (subscriberRegistryLock, state)} after tail-overflow eviction bumps {@code V_floor}:
   * evicts every lagging subscriber with {@code V_client[i] < V_floor} from {@code S_healthy} into
   * {@code resyncRequired}, then recomputes {@code V_ckpt = max(V_floor, min_{i in S_healthy'}
   * V_client[i])} (or {@code V_head} without discarding the surviving {@code (V_floor, V_head]}
   * tail when {@code S_healthy'} is empty).
   */
  private void reconcileOverflowLocked(int bucketId, BucketState state, String memberId) {
    long newFloor = state.getReplayFloor(memberId);
    RvvStreamKey streamKey = new RvvStreamKey(bucketId, memberId);
    resyncRequiredStreams.add(streamKey);

    List<String> lagging = null;
    for (String subId : registeredCheckpointSubscribers) {
      long subAck = state.getSubscriberAck(subId, memberId);
      if (subAck < newFloor) {
        if (lagging == null) {
          lagging = new ArrayList<>(2);
        }
        lagging.add(subId);
      }
    }
    if (lagging != null) {
      Set<String> resyncSubs = resyncRequiredSubscribersByStream.computeIfAbsent(streamKey,
          ignored -> ConcurrentHashMap.newKeySet());
      for (String subId : lagging) {
        registeredCheckpointSubscribers.remove(subId);
        state.removeSubscriberAckForMember(subId, memberId);
        resyncSubs.add(subId);
      }
    }

    if (!registeredCheckpointSubscribers.isEmpty()) {
      long minHealthyAck = Long.MAX_VALUE;
      for (String subId : registeredCheckpointSubscribers) {
        long ack = state.getSubscriberAck(subId, memberId);
        if (ack < minHealthyAck) {
          minHealthyAck = ack;
        }
      }
      long targetCkpt = Math.max(newFloor, minHealthyAck);
      state.advanceCheckpoint(memberId, targetCkpt);
    } else {
      long contiguousHead = state.getContiguousHeadVersion(memberId, enforceContiguousVersions);
      state.advanceCheckpointWithoutCompaction(memberId, Math.max(newFloor, contiguousHead));
    }
  }

  private void drainPendingLiveMutationsLocked(BucketState state,
      List<ContinuousVectorEvent> emitted, List<TailOverflowRecord> overflows,
      List<HoldbackGapRecord> gapRecords) {
    List<TailMutation> buffered = new ArrayList<>(state.pendingLiveMutations);
    state.pendingLiveMutations.clear();
    buffered.sort(Comparator.comparing(TailMutation::getMemberId)
        .thenComparingLong(TailMutation::getRegionVersion));
    for (TailMutation live : buffered) {
      if (!live.isNonMatchingMarker()) {
        List<Long> evicted = state.append(live, maxTailPerStream);
        if (!evicted.isEmpty()) {
          long ckpt = state.getCheckpoint(live.memberId);
          for (long evictedVersion : evicted) {
            overflows
                .add(new TailOverflowRecord(live.bucketId, live.memberId, evictedVersion, ckpt));
          }
        }
      }
      if (enforceContiguousVersions) {
        emitted.addAll(dispatchContiguousOrHoldLocked(state, live.bucketId, live, gapRecords));
      } else {
        emitted.addAll(dispatchSingleVersionLocked(state, live, false));
      }
    }
  }

  private List<ContinuousVectorEvent> dispatchContiguousOrHoldLocked(BucketState state,
      int bucketId, TailMutation mutation, List<HoldbackGapRecord> gapRecords) {
    long v = mutation.regionVersion;
    long nowMs = mutation.timestamp > 0L ? mutation.timestamp : System.currentTimeMillis();
    long nextExpected = state.nextExpectedVersionByMember.getOrDefault(mutation.memberId, 1L);
    if (v < nextExpected) {
      return Collections.emptyList();
    }
    if (v > nextExpected) {
      TreeMap<Long, TailMutation> holdback =
          state.holdbackByMember.computeIfAbsent(mutation.memberId, ignored -> new TreeMap<>());
      boolean wasEmpty = holdback.isEmpty();
      if (holdback.putIfAbsent(v, mutation) == null) {
        totalHoldbackBufferedCount.incrementAndGet();
      }
      if (wasEmpty) {
        state.holdbackGapStartTimeMsByMember.put(mutation.memberId, nowMs);
      } else {
        state.holdbackGapStartTimeMsByMember.putIfAbsent(mutation.memberId, nowMs);
      }
      long highestHeld = holdback.lastKey();
      boolean gapExceeded =
          (highestHeld - nextExpected) > maxHoldbackGap || holdback.size() > maxHoldbackGap;
      long gapStartMs =
          resolveOldestHoldbackTimestampLocked(state, mutation.memberId, holdback, nowMs);
      boolean ageExceeded =
          maxHoldbackAgeMillis > 0L && gapStartMs > 0L
              && (nowMs - gapStartMs) >= maxHoldbackAgeMillis;
      if (!gapExceeded && !ageExceeded) {
        return Collections.emptyList();
      }
      String reason = gapExceeded ? "MAX_HOLDBACK_GAP_EXCEEDED" : "MAX_HOLDBACK_AGE_EXCEEDED";
      long resumed = holdback.firstKey();
      if (gapRecords != null) {
        gapRecords.add(
            new HoldbackGapRecord(bucketId, mutation.memberId, nextExpected, resumed, reason));
      }
      state.nextExpectedVersionByMember.put(mutation.memberId, resumed);
      state.holdbackGapStartTimeMsByMember.put(mutation.memberId, nowMs);
      return drainContiguousHoldbackLocked(state, bucketId, mutation.memberId, holdback, nowMs,
          gapRecords);
    }

    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    emitted.addAll(dispatchSingleVersionLocked(state, mutation, false));
    TreeMap<Long, TailMutation> holdback = state.holdbackByMember.get(mutation.memberId);
    if (holdback != null && !holdback.isEmpty()) {
      emitted.addAll(drainContiguousHoldbackLocked(state, bucketId, mutation.memberId, holdback,
          nowMs, gapRecords));
    }
    return emitted;
  }

  private List<ContinuousVectorEvent> drainContiguousHoldbackLocked(BucketState state,
      int bucketId, String memberId, TreeMap<Long, TailMutation> holdback, long nowMillis,
      List<HoldbackGapRecord> gapRecords) {
    List<ContinuousVectorEvent> emitted = new ArrayList<>();
    long initialExpected = state.nextExpectedVersionByMember.getOrDefault(memberId, 1L);
    try {
      while (!holdback.isEmpty()) {
        long nextExpected = state.nextExpectedVersionByMember.getOrDefault(memberId, 1L);
        long first = holdback.firstKey();
        if (first < nextExpected) {
          holdback.pollFirstEntry();
          continue;
        }
        if (first > nextExpected) {
          boolean gapExceeded =
              (holdback.lastKey() - nextExpected) > maxHoldbackGap
                  || holdback.size() > maxHoldbackGap;
          long gapStartMs =
              resolveOldestHoldbackTimestampLocked(state, memberId, holdback, nowMillis);
          boolean ageExceeded = maxHoldbackAgeMillis > 0L && gapStartMs > 0L
              && (nowMillis - gapStartMs) >= maxHoldbackAgeMillis;
          if (!gapExceeded && !ageExceeded) {
            break;
          }
          String reason = gapExceeded ? "MAX_HOLDBACK_GAP_EXCEEDED" : "MAX_HOLDBACK_AGE_EXCEEDED";
          if (gapRecords != null) {
            gapRecords.add(new HoldbackGapRecord(bucketId, memberId, nextExpected, first, reason));
          }
          state.nextExpectedVersionByMember.put(memberId, first);
          state.holdbackGapStartTimeMsByMember.put(memberId, nowMillis);
        }
        TailMutation ready = holdback.pollFirstEntry().getValue();
        emitted.addAll(dispatchSingleVersionLocked(state, ready, false));
      }
    } finally {
      if (holdback.isEmpty()) {
        state.holdbackByMember.remove(memberId);
        state.holdbackGapStartTimeMsByMember.remove(memberId);
      } else {
        long afterExpected = state.nextExpectedVersionByMember.getOrDefault(memberId, 1L);
        if (afterExpected > initialExpected) {
          long oldestRemainingTs = holdback.firstEntry().getValue().timestamp;
          state.holdbackGapStartTimeMsByMember.put(memberId,
              oldestRemainingTs > 0L ? oldestRemainingTs : nowMillis);
        } else {
          state.holdbackGapStartTimeMsByMember.putIfAbsent(memberId, nowMillis);
        }
      }
    }
    return emitted;
  }

  private long resolveOldestHoldbackTimestampLocked(BucketState state, String memberId,
      TreeMap<Long, TailMutation> holdback, long fallbackNowMs) {
    Long recorded = state.holdbackGapStartTimeMsByMember.get(memberId);
    if (recorded != null && recorded > 0L) {
      return recorded;
    }
    if (!holdback.isEmpty()) {
      long ts = holdback.firstEntry().getValue().timestamp;
      if (ts > 0L) {
        state.holdbackGapStartTimeMsByMember.put(memberId, ts);
        return ts;
      }
    }
    state.holdbackGapStartTimeMsByMember.put(memberId, fallbackNowMs);
    return fallbackNowMs;
  }

  /**
   * Replays retained tail entries on primary promotion. When {@code enforceContiguousVersions} is
   * enabled, replays strictly the contiguous prefix starting from {@code V_floor + 1} for each
   * member stream and preserves any shadow-buffered entries strictly above an open gap {@code v}
   * (such as an acknowledged {@code v + 1} held while earlier {@code v} is transiently in flight)
   * inside {@code state.holdbackByMember} with {@code nextExpectedVersion = v}. Once {@code v}
   * arrives ({@code < T_gap}), {@code v} and {@code v + 1} drain contiguously in strict ascending
   * order into live dispatch.
   */
  private TailMutation finalizeSpeculativeOnPromotionLocked(BucketState state,
      TailMutation mutation) {
    if (!needsCanonicalPublicationLocked(state, mutation)) {
      return mutation;
    }
    // Rule 2 (publication guard): the decision exposed for v under this replica's promoted term is
    // either the inherited canonical decision (re-stamped with the new term) or, for a speculative
    // entry, a freshly derived canonical decision. It is replicated to ALL surviving promotable
    // backups strictly BEFORE the caller dispatches v, advances durableCanonicalFrontier, or emits
    // a
    // covering heartbeat; a replication failure propagates and aborts exposure of v.
    long term = state.canonicalTerm;
    boolean inherited = mutation.isCanonicalConfirmed();
    List<ChordalVoronoiRouter.MatchResult> matches;
    long subGen;
    if (inherited) {
      matches = mutation.getAdmissionMatches();
      subGen = mutation.getSubscriptionGeneration();
    } else {
      ChordalVoronoiRouter.RoutingDecision decision =
          router.routeNormalizedWithGeneration(mutation.getNormalizedVectorUnsafe());
      matches = decision.getMatches();
      subGen = decision.getSubscriptionGeneration();
    }
    TailMutation finalized = mutation.withCanonicalAdmissionMatches(matches, subGen, term);
    CanonicalAdmissionMatchReplicator matchReplicator = this.canonicalAdmissionMatchReplicator;
    if (matchReplicator != null) {
      matchReplicator.replicateCanonicalAdmissionMatches(mutation.bucketId, mutation.memberId,
          mutation.regionVersion, finalized.getAdmissionMatches(),
          finalized.getSubscriptionGeneration(), term);
      canonicalAdmissionMatchesReplicatedCount.incrementAndGet();
    }
    TreeMap<Long, TailMutation> stream = state.tailByMember.get(mutation.memberId);
    if (stream != null) {
      stream.put(mutation.regionVersion, finalized);
    }
    TreeMap<Long, TailMutation> held = state.holdbackByMember.get(mutation.memberId);
    if (held != null && held.containsKey(mutation.regionVersion)) {
      held.put(mutation.regionVersion, finalized);
    }
    if (inherited) {
      inheritedCanonicalRepublishedCount.incrementAndGet();
    } else {
      speculativeEntriesFinalizedOnPromotionCount.incrementAndGet();
    }
    return finalized;
  }

  /**
   * Rule 2 publication guard on reconnect replay: on a promoted primary, a retained entry whose
   * decision is still speculative or was inherited from an older term is re-published to all
   * surviving promotable backups under the promoted term strictly BEFORE it is replayed (and before
   * the covering reconnect watermark heartbeat emitted after the replay loop).
   */
  private TailMutation publishBeforeReconnectExposureLocked(BucketState state,
      TailMutation mutation) {
    if (state.promotedPrimaryTerm > 0L && needsCanonicalPublicationLocked(state, mutation)) {
      return finalizeSpeculativeOnPromotionLocked(state, mutation);
    }
    return mutation;
  }

  /**
   * Returns {@code true} iff {@code mutation} must be (re-)published before exposure: it is still
   * {@code SPECULATIVE}, or this replica is a promoted primary and the entry's canonical decision
   * was inherited from an older term ({@code canonicalTerm < promotedPrimaryTerm}).
   */
  private static boolean needsCanonicalPublicationLocked(BucketState state,
      TailMutation mutation) {
    if (mutation.isNonMatchingMarker()) {
      return false;
    }
    if (!mutation.isCanonicalConfirmed()) {
      return true;
    }
    return state.promotedPrimaryTerm > 0L
        && mutation.getCanonicalTerm() < state.promotedPrimaryTerm;
  }

  private void replayTailOnPromotionLocked(BucketState state, int bucketId,
      List<TailMutation> toReplay, List<ContinuousVectorEvent> emitted,
      List<TailMutation> replayedOut, List<HoldbackGapRecord> gapRecords) {
    if (!enforceContiguousVersions) {
      for (TailMutation mutation : toReplay) {
        TailMutation finalized = finalizeSpeculativeOnPromotionLocked(state, mutation);
        emitted.addAll(dispatchSingleVersionLocked(state, finalized, true));
        state.nextExpectedVersionByMember.merge(finalized.memberId, finalized.regionVersion + 1L,
            Math::max);
        replayedOut.add(finalized);
      }
      drainAllHoldbackOnPromotionLocked(state, emitted, replayedOut);
      return;
    }

    Map<String, Long> expectedByMember = new HashMap<>();
    Set<String> membersWithOpenGap = new HashSet<>();
    for (TailMutation mutation : toReplay) {
      String memberId = mutation.memberId;
      long expected = expectedByMember.computeIfAbsent(memberId,
          m -> state.getReplayFloor(m) + 1L);
      if (!membersWithOpenGap.contains(memberId) && mutation.regionVersion == expected) {
        TailMutation finalized = finalizeSpeculativeOnPromotionLocked(state, mutation);
        emitted.addAll(dispatchSingleVersionLocked(state, finalized, true));
        replayedOut.add(finalized);
        expectedByMember.put(memberId, finalized.regionVersion + 1L);
      } else if (mutation.regionVersion > expected) {
        membersWithOpenGap.add(memberId);
        state.nextExpectedVersionByMember.put(memberId, expected);
        TreeMap<Long, TailMutation> holdback =
            state.holdbackByMember.computeIfAbsent(memberId, ignored -> new TreeMap<>());
        boolean wasEmpty = holdback.isEmpty();
        if (holdback.putIfAbsent(mutation.regionVersion, mutation) == null) {
          totalHoldbackBufferedCount.incrementAndGet();
        }
        long ts = mutation.timestamp > 0L ? mutation.timestamp : System.currentTimeMillis();
        if (wasEmpty) {
          state.holdbackGapStartTimeMsByMember.put(memberId, ts);
        } else {
          state.holdbackGapStartTimeMsByMember.putIfAbsent(memberId, ts);
        }
      }
    }
    for (Map.Entry<String, Long> entry : expectedByMember.entrySet()) {
      String memberId = entry.getKey();
      long expected = entry.getValue();
      if (!membersWithOpenGap.contains(memberId)) {
        state.nextExpectedVersionByMember.merge(memberId, expected, Math::max);
      }
    }
    if (!state.holdbackByMember.isEmpty()) {
      long nowMs = System.currentTimeMillis();
      List<String> heldMembers = new ArrayList<>(state.holdbackByMember.keySet());
      Collections.sort(heldMembers);
      for (String memberId : heldMembers) {
        TreeMap<Long, TailMutation> holdback = state.holdbackByMember.get(memberId);
        if (holdback != null && !holdback.isEmpty()) {
          while (!holdback.isEmpty()) {
            long nextExpected = state.nextExpectedVersionByMember.getOrDefault(memberId, 1L);
            long first = holdback.firstKey();
            if (first < nextExpected) {
              holdback.pollFirstEntry();
              continue;
            }
            if (first > nextExpected) {
              break;
            }
            TailMutation ready =
                finalizeSpeculativeOnPromotionLocked(state, holdback.pollFirstEntry().getValue());
            emitted.addAll(dispatchSingleVersionLocked(state, ready, true));
            if (!ready.isNonMatchingMarker()) {
              replayedOut.add(ready);
            }
          }
          if (holdback.isEmpty()) {
            state.holdbackByMember.remove(memberId);
            state.holdbackGapStartTimeMsByMember.remove(memberId);
          } else {
            long oldestTs = holdback.firstEntry().getValue().timestamp;
            state.holdbackGapStartTimeMsByMember.putIfAbsent(memberId,
                oldestTs > 0L ? oldestTs : nowMs);
          }
        }
      }
    }
  }

  private void drainAllHoldbackOnPromotionLocked(BucketState state,
      List<ContinuousVectorEvent> emitted, List<TailMutation> replayedOut) {
    if (state.holdbackByMember.isEmpty()) {
      return;
    }
    List<String> members = new ArrayList<>(state.holdbackByMember.keySet());
    Collections.sort(members);
    for (String memberId : members) {
      TreeMap<Long, TailMutation> holdback = state.holdbackByMember.get(memberId);
      if (holdback == null) {
        continue;
      }
      while (!holdback.isEmpty()) {
        long nextExpected = state.nextExpectedVersionByMember.getOrDefault(memberId, 1L);
        TailMutation ready = holdback.pollFirstEntry().getValue();
        if (ready.regionVersion < nextExpected) {
          continue;
        }
        ready = finalizeSpeculativeOnPromotionLocked(state, ready);
        emitted.addAll(dispatchSingleVersionLocked(state, ready, true));
        if (!ready.isNonMatchingMarker()) {
          replayedOut.add(ready);
        }
      }
    }
    state.holdbackByMember.clear();
    state.holdbackGapStartTimeMsByMember.clear();
  }

  private List<ContinuousVectorEvent> dispatchSingleVersionLocked(BucketState state,
      TailMutation mutation, boolean replayed) {
    if (needsCanonicalPublicationLocked(state, mutation)) {
      mutation = finalizeSpeculativeOnPromotionLocked(state, mutation);
    }
    state.lastDispatchedVersionByMember.merge(mutation.memberId, mutation.regionVersion, Math::max);
    state.nextExpectedVersionByMember.merge(mutation.memberId, mutation.regionVersion + 1L,
        Math::max);
    if (!replayed && router.getSubscriptionCount() == 0
        && registeredCheckpointSubscribers.isEmpty()) {
      // Across empty |S| = 0 intervals with no registered checkpoint subscribers, maintain strict
      // version continuity while reclaiming pre-subscription tail entries so zero-subscriber load
      // never triggers spurious tail overflow.
      state.advanceCheckpoint(mutation.memberId, mutation.regionVersion);
    }
    if (mutation.isNonMatchingMarker()) {
      boolean emitHeartbeat =
          !replayed
              && state.shouldEmitPeriodicHeartbeat(mutation.memberId, heartbeatIntervalEvents,
                  mutation.timestamp);
      if (emitHeartbeat) {
        ContinuousVectorEvent hb = ContinuousVectorEvent.watermarkHeartbeat(mutation.bucketId,
            mutation.memberId, mutation.regionVersion, mutation.timestamp);
        totalHeartbeatsDispatched.incrementAndGet();
        enqueueOrDispatchBatchLocked(state, Collections.singletonList(hb), null);
      }
      return Collections.emptyList();
    }
    return evaluateAndDispatch(state, mutation, replayed);
  }

  private void notifyOverflows(List<TailOverflowRecord> overflows) {
    for (TailOverflowRecord rec : overflows) {
      tailOverflowCount.incrementAndGet();
      resyncRequiredStreams.add(new RvvStreamKey(rec.bucketId, rec.memberId));
      logger.warn(
          "RVV delta tail overflow on bucket={}, member={}: evicted un-checkpointed regionVersion={} "
              + "(V_ckpt={}, maxTailPerStream={}); stream marked for full resync",
          rec.bucketId, rec.memberId, rec.evictedVersion, rec.checkpointVersion, maxTailPerStream);
      for (TailOverflowListener listener : overflowListeners) {
        listener.onTailOverflow(rec.bucketId, rec.memberId, rec.evictedVersion,
            rec.checkpointVersion, maxTailPerStream);
      }
    }
  }

  private void notifyHoldbackGaps(List<HoldbackGapRecord> gapRecords) {
    for (HoldbackGapRecord rec : gapRecords) {
      holdbackGapClosedCount.incrementAndGet();
      resyncRequiredStreams.add(new RvvStreamKey(rec.bucketId, rec.memberId));
      logger.warn(
          "RVV holdback gap closed on bucket={}, member={}: missing expectedVersion={}..{} "
              + "(reason={}); stream marked for resync",
          rec.bucketId, rec.memberId, rec.expectedVersion, rec.resumedVersion - 1L, rec.reason);
      for (HoldbackGapListener listener : holdbackGapListeners) {
        listener.onHoldbackGapClosed(rec.bucketId, rec.memberId, rec.expectedVersion,
            rec.resumedVersion, rec.reason);
      }
    }
  }

  private void notifyReplayFloorViolations(List<ReplayFloorViolationRecord> violations) {
    for (ReplayFloorViolationRecord rec : violations) {
      replayFloorResyncCount.incrementAndGet();
      resyncRequiredStreams.add(new RvvStreamKey(rec.bucketId, rec.memberId));
      logger.warn(
          "RVV subscriber rejoin below compacted replay floor on bucket={}, member={}: "
              + "V_client={} < V_floor={}; stream marked for full resync",
          rec.bucketId, rec.memberId, rec.clientHighWater, rec.replayFloor);
      for (ReplayFloorResyncListener listener : replayFloorListeners) {
        listener.onReplayFloorResyncRequired(rec.bucketId, rec.memberId, rec.clientHighWater,
            rec.replayFloor);
      }
    }
  }

  public long getTotalEventsDispatched() {
    return totalEventsDispatched.get();
  }

  public long getTotalBatchesDispatched() {
    return totalBatchesDispatched.get();
  }

  public long getTotalReplayedEventsDispatched() {
    return totalReplayedEventsDispatched.get();
  }

  public long getTotalPromotionsHandled() {
    return totalPromotionsHandled.get();
  }

  public long getTotalReconnectReplaysHandled() {
    return totalReconnectReplaysHandled.get();
  }

  public long getTotalIdleHeartbeatsFlushed() {
    return totalIdleHeartbeatsFlushed.get();
  }

  public long getTotalHoldbackBufferedCount() {
    return totalHoldbackBufferedCount.get();
  }

  public long getTotalNonMatchingVersionsObserved() {
    return totalNonMatchingVersionsObserved.get();
  }

  public long getHoldbackGapClosedCount() {
    return holdbackGapClosedCount.get();
  }

  public long getReplayFloorResyncCount() {
    return replayFloorResyncCount.get();
  }

  public long getStaleSessionAcksRejectedCount() {
    return staleSessionAcksRejectedCount.get();
  }

  public long getCanonicalAdmissionMatchesReplicatedCount() {
    return canonicalAdmissionMatchesReplicatedCount.get();
  }

  public long getCanonicalAdmissionMatchesAppliedCount() {
    return canonicalAdmissionMatchesAppliedCount.get();
  }

  public long getSpeculativeEntriesFinalizedOnPromotionCount() {
    return speculativeEntriesFinalizedOnPromotionCount.get();
  }

  /**
   * Extracts authentic Geode RVV coordinates {@code (bucketId, memberId, regionVersion,
   * entryVersion, isPrimary)} from an {@link EntryEvent}.
   */
  public static ExtractedRvvStamp extractFromEntryEvent(EntryEvent<?, ?> event) {
    Objects.requireNonNull(event, "event must not be null");
    int bucketId = 0;
    boolean isPrimary = true;
    String memberId = null;
    long regionVersion = 0L;
    int entryVersion = 0;

    Region<?, ?> region = event.getRegion();
    BucketRegion bucketRegion = null;

    if (event instanceof EntryEventImpl) {
      EntryEventImpl impl = (EntryEventImpl) event;
      if (impl.getKeyInfo() != null && impl.getKeyInfo().getBucketId() >= 0) {
        bucketId = impl.getKeyInfo().getBucketId();
      }
      if (region instanceof PartitionedRegion) {
        PartitionedRegion pr = (PartitionedRegion) region;
        if (pr.getDataStore() != null) {
          bucketRegion = pr.getDataStore().getLocalBucketById(bucketId);
          if (bucketRegion != null) {
            isPrimary = bucketRegion.getBucketAdvisor().isPrimary();
          }
        }
      } else if (region instanceof BucketRegion) {
        bucketRegion = (BucketRegion) region;
        bucketId = bucketRegion.getId();
        isPrimary = bucketRegion.getBucketAdvisor().isPrimary();
      }

      VersionTag<?> tag = impl.getVersionTag();
      if (tag != null) {
        regionVersion = tag.getRegionVersion();
        entryVersion = tag.getEntryVersion();
        VersionSource<?> tagMember = tag.getMemberID();
        if (tagMember != null) {
          memberId = tagMember.toString();
        }
      }
    }

    if (memberId == null) {
      if (isPrimary && bucketRegion != null && bucketRegion.getVersionMember() != null) {
        // In Geode, a null VersionTag.getMemberID() on a local primary BucketRegion identifies
        // bucketRegion.getVersionMember() (the primary that generated regionVersion from its RVV),
        // even when event.isOriginRemote() is true (put routed from another cluster member).
        memberId = bucketRegion.getVersionMember().toString();
      } else if (!isPrimary && bucketRegion != null
          && bucketRegion.getBucketAdvisor().basicGetPrimaryMember() != null) {
        // On a secondary BucketRegion, never misattribute replicated mutations to the secondary's
        // own getVersionMember(); attribute to the bucket's primary member instead.
        memberId = bucketRegion.getBucketAdvisor().basicGetPrimaryMember().toString();
      } else if (event.getDistributedMember() != null) {
        memberId = event.getDistributedMember().toString();
      } else if (bucketRegion != null && bucketRegion.getVersionMember() != null) {
        memberId = bucketRegion.getVersionMember().toString();
      } else {
        memberId = "local";
      }
    }

    // Fallback to bucket's RegionVersionVector if VersionTag lacked a regionVersion
    if (regionVersion <= 0L && bucketRegion != null) {
      @SuppressWarnings("rawtypes")
      RegionVersionVector rvv = bucketRegion.getVersionVector();
      if (rvv != null) {
        @SuppressWarnings("unchecked")
        long localVer = rvv.getVersionForMember(bucketRegion.getVersionMember());
        if (localVer > 0L) {
          regionVersion = localVer;
        }
      }
    }

    return new ExtractedRvvStamp(bucketId, memberId, regionVersion, entryVersion, isPrimary);
  }

  /**
   * Snapshots replicated entries and their authentic Geode {@link VersionStamp}s from a promoted
   * {@link BucketRegion}, sorted in strictly ascending {@code (memberId, regionVersion)} order.
   */
  public static List<TailMutation> extractBucketSnapshot(PartitionedRegion partitionedRegion,
      int bucketId, Function<Object, float[]> vectorExtractor) {
    Objects.requireNonNull(partitionedRegion, "partitionedRegion must not be null");
    Objects.requireNonNull(vectorExtractor, "vectorExtractor must not be null");
    if (partitionedRegion.getDataStore() == null) {
      return Collections.emptyList();
    }
    BucketRegion bucketRegion = partitionedRegion.getDataStore().getLocalBucketById(bucketId);
    if (bucketRegion == null || bucketRegion.isDestroyed()) {
      return Collections.emptyList();
    }

    VersionSource<?> localVersionMember = bucketRegion.getVersionMember();
    String localMemberId = localVersionMember != null ? localVersionMember.toString() : "local";

    List<TailMutation> snapshot = new ArrayList<>();
    @SuppressWarnings("unchecked")
    Iterator<RegionEntry> iterator = bucketRegion.getRegionMap().regionEntries().iterator();
    while (iterator.hasNext()) {
      RegionEntry re = iterator.next();
      if (re == null || re.isRemoved() || re.isTombstone()) {
        continue;
      }
      Object key = re.getKey();
      Object rawVal = re.getValue(bucketRegion);
      if (rawVal == null || Token.isInvalidOrRemoved(rawVal)) {
        continue;
      }
      Object value = rawVal;
      if (rawVal instanceof CachedDeserializable) {
        value = ((CachedDeserializable) rawVal).getDeserializedValue(bucketRegion, re);
      }
      if (value == null || Token.isInvalidOrRemoved(value)) {
        continue;
      }
      float[] rawVec = vectorExtractor.apply(value);
      if (rawVec == null) {
        continue;
      }
      float[] normalized = VectorSubscription.normalize(rawVec);

      VersionStamp<?> stamp = re.getVersionStamp();
      String memberId = localMemberId;
      long regionVersion = 0L;
      int entryVersion = 0;
      long timestamp = re.getLastModified();
      if (stamp != null && stamp.hasValidVersion()) {
        VersionSource<?> stampMember = stamp.getMemberID();
        if (stampMember != null) {
          memberId = stampMember.toString();
        }
        regionVersion = stamp.getRegionVersion();
        entryVersion = stamp.getEntryVersion();
        if (stamp.getVersionTimeStamp() > 0L) {
          timestamp = stamp.getVersionTimeStamp();
        }
      }
      if (regionVersion > 0L) {
        snapshot.add(new TailMutation(key, normalized, bucketId, memberId, regionVersion,
            entryVersion, timestamp));
      }
    }

    snapshot.sort(Comparator.comparing(TailMutation::getMemberId)
        .thenComparingLong(TailMutation::getRegionVersion));
    return snapshot;
  }

  private List<ContinuousVectorEvent> evaluateAndDispatch(BucketState state, TailMutation mutation,
      boolean replayed) {
    return evaluateAndDispatch(state, mutation, replayed, null);
  }

  private List<ContinuousVectorEvent> evaluateAndDispatch(BucketState state, TailMutation mutation,
      boolean replayed, ContinuousVectorEventSink targetSink) {
    if (mutation.isNonMatchingMarker()) {
      return Collections.emptyList();
    }
    List<ChordalVoronoiRouter.MatchResult> matches = mutation.hasAdmissionMatches()
        ? mutation.getAdmissionMatchesUnsafe()
        : router.routeNormalized(mutation.getNormalizedVectorUnsafe());
    boolean emitHeartbeat =
        !replayed && state.shouldEmitPeriodicHeartbeat(mutation.memberId, heartbeatIntervalEvents,
            mutation.timestamp);
    if (matches.isEmpty() && !emitHeartbeat) {
      return Collections.emptyList();
    }

    List<ContinuousVectorEvent> matchEvents;
    if (matches.isEmpty()) {
      matchEvents = Collections.emptyList();
    } else {
      List<ContinuousVectorEvent> events = new ArrayList<>(matches.size());
      for (ChordalVoronoiRouter.MatchResult match : matches) {
        events.add(new ContinuousVectorEvent(match.getSubscriptionId(), mutation.key,
            match.getSimilarityScore(), mutation.bucketId, mutation.memberId,
            mutation.regionVersion, mutation.entryVersion, mutation.timestamp, replayed));
      }
      int count = events.size();
      totalEventsDispatched.addAndGet(count);
      if (replayed) {
        totalReplayedEventsDispatched.addAndGet(count);
      }
      matchEvents = Collections.unmodifiableList(events);
    }

    // Data-before-watermark invariant at equal version v_h: place all match alerts strictly before
    // the v_h watermark heartbeat in the same atomic batch pushed onto the per-bucket FIFO queue.
    List<ContinuousVectorEvent> sinkBatch;
    if (!emitHeartbeat) {
      sinkBatch = matchEvents;
    } else {
      ContinuousVectorEvent heartbeat = ContinuousVectorEvent.watermarkHeartbeat(mutation.bucketId,
          mutation.memberId, mutation.regionVersion, mutation.timestamp);
      totalHeartbeatsDispatched.incrementAndGet();
      if (matchEvents.isEmpty()) {
        sinkBatch = Collections.singletonList(heartbeat);
      } else {
        List<ContinuousVectorEvent> combined = new ArrayList<>(matchEvents.size() + 1);
        combined.addAll(matchEvents);
        combined.add(heartbeat);
        sinkBatch = Collections.unmodifiableList(combined);
      }
    }

    enqueueOrDispatchBatchLocked(state, sinkBatch, targetSink);
    return matchEvents;
  }

  private void emitPromotionWatermarksLocked(BucketState state, int bucketId,
      List<TailMutation> replayedMutations) {
    if (heartbeatIntervalEvents <= 0) {
      return;
    }
    TreeMap<String, Long> maxVersionByMember = new TreeMap<>();
    if (replayedMutations != null) {
      for (TailMutation m : replayedMutations) {
        maxVersionByMember.merge(m.memberId, m.regionVersion, Math::max);
      }
    }
    Set<String> trackedMembers = new HashSet<>(state.tailByMember.keySet());
    trackedMembers.addAll(state.lastDispatchedVersionByMember.keySet());
    trackedMembers.addAll(state.checkpointByMember.keySet());
    trackedMembers.addAll(state.replayFloorByMember.keySet());
    for (String memberId : trackedMembers) {
      long vEnq = state.getContiguousHeadVersion(memberId, enforceContiguousVersions);
      long vCkpt = state.getCheckpoint(memberId);
      if (vEnq > vCkpt) {
        maxVersionByMember.merge(memberId, vEnq, Math::max);
      }
    }
    if (!maxVersionByMember.isEmpty()) {
      emitStreamWatermarksLocked(state, bucketId, maxVersionByMember, null);
    }
  }

  private void emitStreamWatermarksLocked(BucketState state, int bucketId,
      Map<String, Long> maxVersionByMember, ContinuousVectorEventSink targetSink) {
    if (heartbeatIntervalEvents <= 0 || maxVersionByMember == null
        || maxVersionByMember.isEmpty()) {
      return;
    }
    long now = System.currentTimeMillis();
    for (Map.Entry<String, Long> entry : maxVersionByMember.entrySet()) {
      String memberId = entry.getKey();
      long maxVersion = entry.getValue();
      if (targetSink == null) {
        state.resetHeartbeatCounter(memberId);
      }
      ContinuousVectorEvent hb =
          ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, maxVersion, now, true);
      totalHeartbeatsDispatched.incrementAndGet();
      enqueueOrDispatchBatchLocked(state, Collections.singletonList(hb), targetSink);
    }
  }

  private void enqueueOrDispatchBatchLocked(BucketState state,
      List<ContinuousVectorEvent> sinkBatch, ContinuousVectorEventSink targetSink) {
    totalBatchesDispatched.incrementAndGet();
    PendingDispatchBatch batch = new PendingDispatchBatch(sinkBatch, targetSink);
    state.pendingDispatchBatches.offer(batch);
    Executor exec = this.dispatchExecutor;
    if (exec != null) {
      // Enqueued inside synchronized(state) -> preserves exact ascending per-(b, m) RVV order
      scheduleBucketDrain(state, exec);
    } else {
      drainSynchronously(state);
    }
  }

  private void enqueueOrDispatchBarrierLocked(BucketState state, Runnable barrierAction) {
    state.pendingDispatchBatches.offer(new PendingDispatchBatch(barrierAction));
    Executor exec = this.dispatchExecutor;
    if (exec != null) {
      scheduleBucketDrain(state, exec);
    } else {
      drainSynchronously(state);
    }
  }

  private void drainSynchronously(BucketState state) {
    Thread current = Thread.currentThread();
    while (!state.pendingDispatchBatches.isEmpty()) {
      if (state.dispatchDraining.compareAndSet(false, true)) {
        drainBucketDispatchQueue(state, null);
        return;
      }
      if (state.drainOwnerThread == current) {
        return;
      }
      Thread.yield();
    }
  }

  private void scheduleBucketDrain(BucketState state, Executor exec) {
    if (state.dispatchDraining.compareAndSet(false, true)) {
      try {
        exec.execute(() -> drainBucketDispatchQueue(state, exec));
      } catch (RejectedExecutionException rejected) {
        drainBucketDispatchQueue(state, null);
      }
    }
  }

  private void drainBucketDispatchQueue(BucketState state, Executor exec) {
    state.drainOwnerThread = Thread.currentThread();
    try {
      while (true) {
        PendingDispatchBatch next;
        while ((next = state.pendingDispatchBatches.poll()) != null) {
          dispatchBatchToSinks(state, next);
        }
        state.drainOwnerThread = null;
        state.dispatchDraining.set(false);
        if (state.pendingDispatchBatches.isEmpty()) {
          break;
        }
        if (exec == null) {
          if (!state.dispatchDraining.compareAndSet(false, true)) {
            break;
          }
          state.drainOwnerThread = Thread.currentThread();
        } else {
          scheduleBucketDrain(state, exec);
          break;
        }
      }
    } catch (RuntimeException | Error t) {
      state.drainOwnerThread = null;
      state.dispatchDraining.set(false);
      if (!state.pendingDispatchBatches.isEmpty() && exec != null) {
        scheduleBucketDrain(state, exec);
      }
      throw t;
    }
  }

  private void dispatchBatchToSinks(BucketState state, PendingDispatchBatch batch) {
    if (batch.barrierAction != null) {
      batch.barrierAction.run();
      return;
    }
    if (batch.targetSink != null) {
      batch.targetSink.onEventBatch(batch.events);
      return;
    }
    for (ContinuousVectorEventSink sink : sinks) {
      sink.onEventBatch(batch.events);
    }
    for (ContinuousVectorEvent ev : batch.events) {
      if (!ev.isReplayed()) {
        state.lastSinkDeliveredVersionByMember.merge(ev.getMemberId(), ev.getRegionVersion(),
            Math::max);
      }
    }
  }
}
