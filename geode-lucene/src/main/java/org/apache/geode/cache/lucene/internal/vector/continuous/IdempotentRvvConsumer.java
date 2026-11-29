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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * End-to-end crash-idempotent wrapper around {@link RvvClientGate} closing both client-crash
 * persistence windows for Theorem 3:
 *
 * <ol>
 * <li><b>Crash after watermark/intent persist, before effect execution</b>: incoming match events
 * are durably staged into a pending-intent log keyed by {@link EventDeliveryId}
 * {@code (subscriptionId, bucketId, memberId, regionVersion)} before advancing received
 * watermarks; on restart, {@link #recover()} replays any pending intents whose effects have not yet
 * executed.</li>
 * <li><b>Crash after effect execution, before committed-watermark persistence (Window A &amp;
 * Window B)</b>: committed reconnect watermarks advance strictly after {@link EffectHandler} and
 * durable deduplication recording complete; replayed events matching an already-recorded
 * {@link EventDeliveryId} are deterministically suppressed with zero duplicate side effects. For
 * crashes strictly inside <b>Window A</b> (after external sink effect commit, before the WAL
 * {@code OP_APPLIED} record is durably forced), recovery re-invokes {@link EffectHandler} with the
 * identical {@link EventDeliveryId}, yielding exact-once external state under either supported
 * sink contract:
 * <ul>
 * <li><b>Contract S1 (Idempotent sink)</b>: external state updates are idempotent operations keyed
 * by {@code EventDeliveryId = (subId, b, m, v)} (e.g., keyed upsert/put).</li>
 * <li><b>Contract S2 (Transactional sink)</b>: non-idempotent side effects commit atomically with
 * a deduplication key {@code dedupKey = (subId, b, m, v)} inside one sink transaction and
 * deduplicate retries on key collision.</li>
 * </ul>
 * </li>
 * </ol>
 *
 * <p>
 * <b>Global Lock Set &amp; Strict Acquisition Order (Zero Lock-Order Inversion)</b>:
 * <ol>
 * <li>{@code L1 — OrderedIngressBarrier} (per {@code b|m|sessionEpoch} monitor): acquired
 * standalone around ingress turn wait/advance; ALWAYS released before acquiring any of
 * {@code L2..L5}.</li>
 * <li>{@code L2 — streamExecutionFences[subId|b|m]} ({@link ReentrantLock}): when multiple fences
 * are held (in {@link #recover()} and {@link #prepareForReconnect(int)}), acquired strictly in
 * ascending lexicographic key order via {@code acquireSortedExecutionFences}; single-stream paths
 * ({@code executeStagedPhase2}, {@code executeStagedPhase2BeforeForce},
 * {@code flushExecutedMatchRun}) hold at most one {@code L2} fence, and
 * {@code drainPendingBeforeLocked} ONLY drains pending intents for that exact {@code (subId, b, m)}
 * without ever acquiring another subscription's {@code L2} fence.</li>
 * <li>{@code L3 — sessionEpochLifecycleLocks[b]} ({@link ReentrantReadWriteLock}):
 * {@code readLock()} is acquired strictly inside {@code L2} (or standalone in Phase 1 / heartbeat)
 * and strictly before {@code L4}; {@code writeLock()} is acquired standalone in
 * {@link #advanceSessionEpoch(int)} with zero other locks held.</li>
 * <li>{@code L4 — streamStageLocks[b|m]} (per-stream monitor): acquired strictly inside
 * {@code L2}/{@code L3} (never acquires {@code L1}, {@code L2}, or {@code L3}).</li>
 * <li>{@code L5 — Leaf locks} ({@code FileBackedDurableDeliveryStore.walLock} and
 * {@code RvvClientGate.StreamState} monitors): strictly leaf locks never acquiring any of
 * {@code L1..L4}.</li>
 * </ol>
 *
 * <p>
 * <b>Handler Non-Reentrancy Contract</b>: {@link EffectHandler#apply} executes while holding
 * {@code L2} ({@code streamExecutionFences}) and {@code L3.readLock()}
 * ({@code sessionEpochLifecycleLock[bucketId].readLock()}). Implementations MUST NOT re-enter
 * {@link IdempotentRvvConsumer} (including {@link #processEvent}, {@link #processOrderedFrame},
 * {@link #processOrderedFrameBatch}, {@link #stagePendingIntent}, {@link #recover},
 * {@link #prepareForReconnect}, or {@link #advanceSessionEpoch}) or acquire any of {@code L1..L5};
 * re-entrant calls from inside {@link EffectHandler#apply} are rejected with
 * {@link IllegalStateException} to preserve deadlock freedom.
 */
public class IdempotentRvvConsumer implements ContinuousVectorEventSink {

  /** Immutable idempotency key {@code (subscriptionId, bucketId, memberId, regionVersion)}. */
  public static final class EventDeliveryId implements Comparable<EventDeliveryId> {
    private final String subscriptionId;
    private final int bucketId;
    private final String memberId;
    private final long regionVersion;

    public EventDeliveryId(String subscriptionId, int bucketId, String memberId,
        long regionVersion) {
      if (subscriptionId == null || subscriptionId.isEmpty()) {
        throw new IllegalArgumentException("subscriptionId must not be null or empty");
      }
      if (memberId == null || memberId.isEmpty()) {
        throw new IllegalArgumentException("memberId must not be null or empty");
      }
      if (regionVersion <= 0L) {
        throw new IllegalArgumentException("regionVersion must be > 0, got: " + regionVersion);
      }
      this.subscriptionId = subscriptionId;
      this.bucketId = bucketId;
      this.memberId = memberId;
      this.regionVersion = regionVersion;
    }

    public static EventDeliveryId fromEvent(ContinuousVectorEvent event) {
      Objects.requireNonNull(event, "event must not be null");
      return new EventDeliveryId(event.getSubscriptionId(), event.getBucketId(),
          event.getMemberId(), event.getRegionVersion());
    }

    public String getSubscriptionId() {
      return subscriptionId;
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

    @Override
    public int compareTo(EventDeliveryId other) {
      int cmp = subscriptionId.compareTo(other.subscriptionId);
      if (cmp != 0) {
        return cmp;
      }
      cmp = Integer.compare(bucketId, other.bucketId);
      if (cmp != 0) {
        return cmp;
      }
      cmp = memberId.compareTo(other.memberId);
      if (cmp != 0) {
        return cmp;
      }
      return Long.compare(regionVersion, other.regionVersion);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof EventDeliveryId)) {
        return false;
      }
      EventDeliveryId that = (EventDeliveryId) o;
      return bucketId == that.bucketId
          && regionVersion == that.regionVersion
          && Objects.equals(subscriptionId, that.subscriptionId)
          && Objects.equals(memberId, that.memberId);
    }

    @Override
    public int hashCode() {
      return Objects.hash(subscriptionId, bucketId, memberId, regionVersion);
    }

    @Override
    public String toString() {
      return subscriptionId + "|" + bucketId + "|" + memberId + "|" + regionVersion;
    }
  }

  /**
   * Consumer side-effect callback invoked strictly at most once per {@link EventDeliveryId} once
   * {@code OP_APPLIED} is forced, and safely retried on Window A crashes (crash after sink commit,
   * before {@code OP_APPLIED} WAL force) under either supported Window A sink contract:
   * <ul>
   * <li><b>Contract S1 (Idempotent sink)</b>: sink applies an idempotent operation keyed by
   * {@code deliveryId = (subId, b, m, v)}.</li>
   * <li><b>Contract S2 (Transactional sink)</b>: sink atomically commits
   * {@code (effect, dedupKey=(subId, b, m, v))} in one sink transaction and deduplicates retries on
   * {@code dedupKey}.</li>
   * </ul>
   *
   * <p>
   * <b>Non-reentrancy contract</b>: handlers execute under {@code L2} and {@code L3.readLock()} and
   * MUST NOT re-enter {@link IdempotentRvvConsumer} or acquire {@code L1..L5}.
   */
  @FunctionalInterface
  public interface EffectHandler {
    void apply(ContinuousVectorEvent event, EventDeliveryId deliveryId);
  }

  /** Crash-boundary phases used for deterministic fault-injection testing. */
  public enum CrashPhase {
    /** Fires after gate admission check, strictly BEFORE atomic durable PENDING intent staging. */
    BEFORE_DURABLE_PENDING_STAGE,
    /** Fires after staging durable intent & received watermark, BEFORE executing effect. */
    AFTER_WATERMARK_PERSIST_BEFORE_EFFECT,
    /** Fires after executing effect & ledger deduplication record, BEFORE committed watermark. */
    AFTER_EFFECT_BEFORE_WATERMARK_COMMIT
  }

  /** Optional test hook invoked at deterministic crash persistence boundaries. */
  @FunctionalInterface
  public interface CrashBoundaryHook {
    void onBoundary(CrashPhase phase, ContinuousVectorEvent event, EventDeliveryId deliveryId);
  }

  /**
   * Optional callback invoked whenever the consumer's safe committed high-water mark
   * {@code V_client[bucketId, memberId] = min_{sub} committed[sub, bucketId, memberId]} strictly
   * advances (whether on heartbeat receipt, {@code PENDING} retirement unblocking a deferred
   * covering watermark, or crash recovery), enabling immediate checkpoint ACK emission without
   * waiting for any further server frame.
   */
  @FunctionalInterface
  public interface CheckpointAckListener {
    void onWatermarkCommitted(int bucketId, String memberId, long safeClientHighWater);
  }

  /** Durable client-side store holding pending WAL intents, applied ledger IDs, and watermarks. */
  public interface DurableDeliveryStore {
    void stagePendingIntent(ContinuousVectorEvent event, EventDeliveryId id);

    default boolean stagePendingIntentIfAbsent(ContinuousVectorEvent event, EventDeliveryId id) {
      stagePendingIntent(event, id);
      return true;
    }

    default boolean isPendingIntent(EventDeliveryId id) {
      return false;
    }

    void markPendingCompleted(EventDeliveryId id);

    List<ContinuousVectorEvent> getPendingIntentsOrdered();

    boolean isEffectApplied(EventDeliveryId id);

    boolean markEffectAppliedIfAbsent(EventDeliveryId id);

    void persistReceivedWatermark(String subscriptionId, int bucketId, String memberId,
        long regionVersion);

    long getReceivedWatermark(String subscriptionId, int bucketId, String memberId);

    void persistCommittedWatermark(String subscriptionId, int bucketId, String memberId,
        long regionVersion);

    long getCommittedWatermark(String subscriptionId, int bucketId, String memberId);

    Set<String> getTrackedSubscriptions(int bucketId, String memberId);

    Map<String, Long> getCommittedHighWaterByMember(int bucketId,
        Collection<String> activeSubscriptionIds);

    default long getLowestPendingVersion(String subscriptionId, int bucketId, String memberId) {
      return Long.MAX_VALUE;
    }

    /** Returns every committed {@code (subscriptionId, bucketId, memberId) -> version} entry. */
    default Map<EventDeliveryId, Long> getCommittedWatermarkSnapshot() {
      return Collections.emptyMap();
    }

    /**
     * Durably records the highest received covering watermark
     * {@code highestReceivedCoveringWatermark}
     * for {@code (bucketId, memberId)} so a covering heartbeat temporarily blocked behind an
     * in-flight {@code PENDING} match is retained across normal retirement and WAL crash recovery
     * without requiring any additional server frame.
     */
    default void persistCoveringWatermark(int bucketId, String memberId, long regionVersion) {}

    /**
     * Returns the highest received covering watermark for {@code (bucketId, memberId)}, or
     * {@code 0} if none has been recorded.
     */
    default long getCoveringWatermark(int bucketId, String memberId) {
      return 0L;
    }

    /**
     * Returns {@code true} when this store batches Phase-2 {@code APPLIED} durability forces across
     * all distinct-stream matches in a single incoming RVV frame (executing one
     * {@link #forceAppliedAndWatermarkDurability()} fsync per frame rather than per subscription).
     */
    default boolean isBatchedDurabilityEnabled() {
      return false;
    }

    /**
     * Opens an atomic multi-subscription {@code PENDING} frame transaction in the WAL so any crash
     * occurring between staging two subscriptions in the same frame causes recovery to truncate
     * the entire incomplete frame back to its opening boundary (preventing partial-frame watermark
     * gaps).
     */
    default void beginPendingFrame() {}

    /**
     * Appends the checksummed {@code FRAME_COMMIT} record sealing the currently open
     * multi-subscription {@code PENDING} frame transaction prior to
     * {@link #forcePendingDurability()}.
     */
    default void commitPendingFrame() {}

    /** Aborts an open un-committed frame transaction in memory when staging throws mid-frame. */
    default void abortPendingFrame() {}

    /**
     * Phase-1 batched WAL durability barrier: flushes and durably forces (e.g., via
     * {@link FileChannel#force(boolean)}) all buffered {@code PENDING} intent and received
     * watermark records for the current incoming RVV frame strictly BEFORE releasing
     * {@code OrderedIngressBarrier} or invoking any {@link EffectHandler} callback.
     */
    default void forcePendingDurability() {}

    /**
     * Phase-2 batched WAL durability barrier: flushes and durably forces (e.g., via
     * {@link FileChannel#force(boolean)}) all buffered {@code APPLIED} ledger records (and on
     * recovery/heartbeat paths, committed watermark records) strictly BEFORE retiring
     * {@code PENDING} intents or releasing ACK-eligible watermarks.
     */
    default void forceAppliedAndWatermarkDurability() {}
  }

  /** Thread-safe in-memory durable-store implementation surviving simulated client restarts. */
  public static class InMemoryDurableDeliveryStore implements DurableDeliveryStore {
    private static final class StreamCoords {
      final String subscriptionId;
      final int bucketId;
      final String memberId;

      StreamCoords(String subscriptionId, int bucketId, String memberId) {
        this.subscriptionId = subscriptionId;
        this.bucketId = bucketId;
        this.memberId = memberId;
      }

      @Override
      public boolean equals(Object o) {
        if (this == o) {
          return true;
        }
        if (!(o instanceof StreamCoords)) {
          return false;
        }
        StreamCoords that = (StreamCoords) o;
        return bucketId == that.bucketId
            && Objects.equals(subscriptionId, that.subscriptionId)
            && Objects.equals(memberId, that.memberId);
      }

      @Override
      public int hashCode() {
        return Objects.hash(subscriptionId, bucketId, memberId);
      }
    }

    private final ConcurrentHashMap<EventDeliveryId, ContinuousVectorEvent> pendingIntents =
        new ConcurrentHashMap<>();
    private final Set<EventDeliveryId> appliedLedger = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<StreamCoords, Long> receivedWatermarks =
        new ConcurrentHashMap<>();
    private final ConcurrentHashMap<StreamCoords, Long> committedWatermarks =
        new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> coveringWatermarks = new ConcurrentHashMap<>();

    @Override
    public void stagePendingIntent(ContinuousVectorEvent event, EventDeliveryId id) {
      pendingIntents.putIfAbsent(id, event);
    }

    @Override
    public boolean stagePendingIntentIfAbsent(ContinuousVectorEvent event, EventDeliveryId id) {
      return pendingIntents.putIfAbsent(id, event) == null;
    }

    @Override
    public boolean isPendingIntent(EventDeliveryId id) {
      return pendingIntents.containsKey(id);
    }

    @Override
    public void markPendingCompleted(EventDeliveryId id) {
      pendingIntents.remove(id);
    }

    @Override
    public List<ContinuousVectorEvent> getPendingIntentsOrdered() {
      List<Map.Entry<EventDeliveryId, ContinuousVectorEvent>> entries =
          new ArrayList<>(pendingIntents.entrySet());
      entries.sort(Map.Entry.comparingByKey());
      List<ContinuousVectorEvent> result = new ArrayList<>(entries.size());
      for (Map.Entry<EventDeliveryId, ContinuousVectorEvent> entry : entries) {
        result.add(entry.getValue());
      }
      return result;
    }

    @Override
    public boolean isEffectApplied(EventDeliveryId id) {
      return appliedLedger.contains(id);
    }

    @Override
    public boolean markEffectAppliedIfAbsent(EventDeliveryId id) {
      return appliedLedger.add(id);
    }

    @Override
    public void persistReceivedWatermark(String subscriptionId, int bucketId, String memberId,
        long regionVersion) {
      receivedWatermarks.merge(new StreamCoords(subscriptionId, bucketId, memberId), regionVersion,
          Math::max);
    }

    @Override
    public long getReceivedWatermark(String subscriptionId, int bucketId, String memberId) {
      return receivedWatermarks.getOrDefault(new StreamCoords(subscriptionId, bucketId, memberId),
          0L);
    }

    @Override
    public void persistCommittedWatermark(String subscriptionId, int bucketId, String memberId,
        long regionVersion) {
      committedWatermarks.merge(new StreamCoords(subscriptionId, bucketId, memberId), regionVersion,
          Math::max);
    }

    @Override
    public long getCommittedWatermark(String subscriptionId, int bucketId, String memberId) {
      return committedWatermarks.getOrDefault(new StreamCoords(subscriptionId, bucketId, memberId),
          0L);
    }

    @Override
    public Set<String> getTrackedSubscriptions(int bucketId, String memberId) {
      Set<String> subs = new HashSet<>();
      for (StreamCoords coords : committedWatermarks.keySet()) {
        if (coords.bucketId == bucketId && Objects.equals(memberId, coords.memberId)) {
          subs.add(coords.subscriptionId);
        }
      }
      for (StreamCoords coords : receivedWatermarks.keySet()) {
        if (coords.bucketId == bucketId && Objects.equals(memberId, coords.memberId)) {
          subs.add(coords.subscriptionId);
        }
      }
      return subs;
    }

    @Override
    public Map<String, Long> getCommittedHighWaterByMember(int bucketId,
        Collection<String> activeSubscriptionIds) {
      Set<String> members = new HashSet<>();
      for (StreamCoords coords : committedWatermarks.keySet()) {
        if (coords.bucketId == bucketId) {
          members.add(coords.memberId);
        }
      }
      Map<String, Long> result = new HashMap<>();
      for (String memberId : members) {
        long minWatermark = Long.MAX_VALUE;
        boolean found = false;
        if (activeSubscriptionIds != null && !activeSubscriptionIds.isEmpty()) {
          for (String subId : activeSubscriptionIds) {
            long wm = getCommittedWatermark(subId, bucketId, memberId);
            if (wm <= 0L) {
              minWatermark = 0L;
              found = true;
              break;
            }
            found = true;
            if (wm < minWatermark) {
              minWatermark = wm;
            }
          }
        } else {
          for (Map.Entry<StreamCoords, Long> entry : committedWatermarks.entrySet()) {
            StreamCoords k = entry.getKey();
            if (k.bucketId == bucketId && Objects.equals(memberId, k.memberId)
                && entry.getValue() > 0L) {
              found = true;
              minWatermark = Math.min(minWatermark, entry.getValue());
            }
          }
        }
        if (found && minWatermark > 0L && minWatermark != Long.MAX_VALUE) {
          result.put(memberId, minWatermark);
        }
      }
      return Collections.unmodifiableMap(result);
    }

    @Override
    public long getLowestPendingVersion(String subscriptionId, int bucketId, String memberId) {
      long lowest = Long.MAX_VALUE;
      for (EventDeliveryId id : pendingIntents.keySet()) {
        if (id.getBucketId() == bucketId
            && Objects.equals(subscriptionId, id.getSubscriptionId())
            && Objects.equals(memberId, id.getMemberId())) {
          if (id.getRegionVersion() < lowest) {
            lowest = id.getRegionVersion();
          }
        }
      }
      return lowest;
    }

    @Override
    public Map<EventDeliveryId, Long> getCommittedWatermarkSnapshot() {
      Map<EventDeliveryId, Long> snapshot = new HashMap<>(committedWatermarks.size() * 2);
      for (Map.Entry<StreamCoords, Long> entry : committedWatermarks.entrySet()) {
        if (entry.getValue() != null && entry.getValue() > 0L) {
          StreamCoords coords = entry.getKey();
          snapshot.put(new EventDeliveryId(coords.subscriptionId, coords.bucketId, coords.memberId,
              entry.getValue()), entry.getValue());
        }
      }
      return Collections.unmodifiableMap(snapshot);
    }

    @Override
    public void persistCoveringWatermark(int bucketId, String memberId, long regionVersion) {
      if (memberId == null || memberId.isEmpty() || regionVersion <= 0L) {
        return;
      }
      coveringWatermarks.merge(bucketId + "|" + memberId, regionVersion, Math::max);
    }

    @Override
    public long getCoveringWatermark(int bucketId, String memberId) {
      if (memberId == null || memberId.isEmpty()) {
        return 0L;
      }
      return coveringWatermarks.getOrDefault(bucketId + "|" + memberId, 0L);
    }
  }

  /**
   * Append-only, CRC32-framed file-backed {@link DurableDeliveryStore} executing real
   * {@link FileChannel#force(boolean) FileChannel.force(true)} fsyncs at both Theorem 3(5)
   * durability boundaries:
   * <ol>
   * <li><b>Phase-1 batched {@code PENDING} boundary ({@link #forcePendingDurability()})</b>:
   * flushes and forces all buffered {@code PENDING} intents and received watermarks for an
   * incoming multi-subscription RVV frame strictly BEFORE releasing {@code OrderedIngressBarrier}
   * or invoking any {@link EffectHandler} callback.</li>
   * <li><b>Phase-2 batched {@code APPLIED} boundary
   * ({@link #forceAppliedAndWatermarkDurability()})</b>: flushes and forces all buffered
   * {@code APPLIED} ledger records strictly BEFORE retiring {@code PENDING} intents or advancing
   * ACK-eligible committed watermarks.</li>
   * </ol>
   * On restart, {@link #open(Path)} replays every valid CRC32-checked record from offset {@code 0}
   * and truncates any torn/incomplete tail (or uncommitted {@code OP_FRAME_BEGIN} transaction) left
   * by an abrupt mid-write crash.
   *
   * <p>
   * <b>Crash-prefix classification for {@code OP_COVERING_WM(v_h)}</b>:
   * <ul>
   * <li><b>Absent</b> (buffered only in memory prior to crash): {@code W_cov} remains at its prior
   * durable value; subsequent reconnect replay and trailing {@code HB(v_h)} advance
   * {@code V_client}
   * cleanly.</li>
   * <li><b>Torn / CRC32-invalid</b> (partial bytes or corrupt payload at EOF): truncated cleanly on
   * {@link #open(Path)} back to the last valid record boundary ({@code W_cov} unchanged;
   * {@link #getTruncatedTailBytesOnOpen()} {@code > 0}).</li>
   * <li><b>Intact checksum-valid unforced</b> (complete CRC32-valid {@code OP_COVERING_WM(v_h)}
   * landed on disk via OS writeback prior to {@code force(true)}): recovered as
   * {@code W_cov = v_h},
   * but NEVER advances {@code committedWatermark} past any recovered durable {@code PENDING}
   * blocker because {@code V_client = min(max(V_comp, W_cov), lowPend - 1)} holds unconditionally
   * both before and during {@link #recover()}, emitting deferred {@code ACK(v_h)} strictly AFTER
   * every blocker {@code <= v_h} retires and forces durability.</li>
   * </ul>
   */
  public static class FileBackedDurableDeliveryStore extends InMemoryDurableDeliveryStore
      implements AutoCloseable {
    private static final byte OP_PENDING = 1;
    private static final byte OP_APPLIED = 2;
    private static final byte OP_RETIRED = 3;
    private static final byte OP_RECEIVED_WM = 4;
    private static final byte OP_COMMITTED_WM = 5;
    private static final byte OP_COVERING_WM = 6;
    private static final byte OP_FRAME_BEGIN = 7;
    private static final byte OP_FRAME_COMMIT = 8;

    private static final byte KEY_NULL = 0;
    private static final byte KEY_STRING = 1;
    private static final byte KEY_INTEGER = 2;
    private static final byte KEY_LONG = 3;

    private final Path walPath;
    private final Object walLock = new Object();
    private final ByteArrayOutputStream walBuffer = new ByteArrayOutputStream(8192);
    private FileChannel channel;
    private boolean openFrameActive;
    private int openFramePendingRecords;
    private final AtomicLong pendingForceCount = new AtomicLong();
    private final AtomicLong appliedForceCount = new AtomicLong();
    private final AtomicLong walBytesWritten = new AtomicLong();
    private final AtomicLong recordsReplayedOnOpen = new AtomicLong();
    private final AtomicLong truncatedTailBytesOnOpen = new AtomicLong();
    private final AtomicLong incompleteFramesTruncatedOnOpen = new AtomicLong();
    private volatile boolean closed;

    private FileBackedDurableDeliveryStore(Path walPath, FileChannel channel,
        long initialBytes, long replayedRecords) {
      this.walPath = Objects.requireNonNull(walPath, "walPath must not be null");
      this.channel = Objects.requireNonNull(channel, "channel must not be null");
      this.walBytesWritten.set(initialBytes);
      this.recordsReplayedOnOpen.set(replayedRecords);
    }

    /**
     * Opens (or creates) a file-backed WAL at {@code walPath}, replaying all CRC32-valid records
     * into memory and truncating any torn tail bytes left by a crash before the last force.
     */
    public static FileBackedDurableDeliveryStore open(Path walPath) throws IOException {
      Objects.requireNonNull(walPath, "walPath must not be null");
      FileChannel ch = FileChannel.open(walPath, StandardOpenOption.CREATE, StandardOpenOption.READ,
          StandardOpenOption.WRITE);
      FileBackedDurableDeliveryStore store =
          new FileBackedDurableDeliveryStore(walPath, ch, 0L, 0L);
      try {
        store.replayFromChannelLocked();
      } catch (IOException e) {
        try {
          ch.close();
        } catch (IOException ignored) {
        }
        throw e;
      }
      return store;
    }

    private void replayFromChannelLocked() throws IOException {
      long fileSize = channel.size();
      long pos = 0L;
      long replayed = 0L;
      boolean inFrame = false;
      long frameStartPos = -1L;
      List<byte[]> stagedFramePayloads = new ArrayList<>();
      int stagedFramePendingCount = 0;
      ByteBuffer header = ByteBuffer.allocate(8);
      while (pos + 8L <= fileSize) {
        header.clear();
        int read = readFully(channel, header, pos);
        if (read < 8) {
          break;
        }
        header.flip();
        int payloadLen = header.getInt();
        int expectedCrc = header.getInt();
        if (payloadLen <= 0 || pos + 8L + payloadLen > fileSize) {
          break;
        }
        ByteBuffer payloadBuf = ByteBuffer.allocate(payloadLen);
        int payloadRead = readFully(channel, payloadBuf, pos + 8L);
        if (payloadRead < payloadLen) {
          break;
        }
        byte[] payload = payloadBuf.array();
        CRC32 crc = new CRC32();
        crc.update(payload);
        if ((int) crc.getValue() != expectedCrc) {
          break;
        }
        byte op = payload[0];
        if (op == OP_FRAME_BEGIN) {
          if (inFrame) {
            // Nested un-committed frame -> truncate back to outer frameStartPos
            break;
          }
          inFrame = true;
          frameStartPos = pos;
          stagedFramePayloads.clear();
          stagedFramePendingCount = 0;
        } else if (op == OP_FRAME_COMMIT) {
          if (!inFrame) {
            break;
          }
          int expectedPending;
          try {
            DataInputStream commitIn = new DataInputStream(new ByteArrayInputStream(payload));
            commitIn.readByte();
            commitIn.readUTF();
            expectedPending = commitIn.readInt();
          } catch (EOFException | IllegalArgumentException malformed) {
            break;
          }
          if (stagedFramePendingCount != expectedPending) {
            break;
          }
          boolean frameOk = true;
          for (byte[] stagedPayload : stagedFramePayloads) {
            try {
              applyReplayedRecord(stagedPayload);
            } catch (EOFException | IllegalArgumentException malformed) {
              frameOk = false;
              break;
            }
          }
          if (!frameOk) {
            break;
          }
          stagedFramePayloads.clear();
          stagedFramePendingCount = 0;
          inFrame = false;
          frameStartPos = -1L;
        } else if (inFrame) {
          stagedFramePayloads.add(payload);
          if (op == OP_PENDING) {
            stagedFramePendingCount++;
          }
        } else {
          try {
            applyReplayedRecord(payload);
          } catch (EOFException | IllegalArgumentException malformed) {
            break;
          }
        }
        pos += 8L + payloadLen;
        replayed++;
      }
      long validEndPos = inFrame ? frameStartPos : pos;
      if (inFrame) {
        incompleteFramesTruncatedOnOpen.incrementAndGet();
      }
      if (validEndPos < fileSize) {
        truncatedTailBytesOnOpen.set(fileSize - validEndPos);
        channel.truncate(validEndPos);
        channel.force(true);
      }
      channel.position(validEndPos);
      walBytesWritten.set(validEndPos);
      recordsReplayedOnOpen.set(replayed);
    }

    private static int readFully(FileChannel ch, ByteBuffer dst, long startPos) throws IOException {
      int total = 0;
      long offset = startPos;
      while (dst.hasRemaining()) {
        int n = ch.read(dst, offset);
        if (n < 0) {
          break;
        }
        total += n;
        offset += n;
      }
      return total;
    }

    private void applyReplayedRecord(byte[] payload) throws IOException {
      DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
      byte op = in.readByte();
      String subId = in.readUTF();
      int bucketId = in.readInt();
      String memberId = in.readUTF();
      long regionVersion = in.readLong();
      if (op == OP_PENDING) {
        int entryVersion = in.readInt();
        float score = in.readFloat();
        long timestamp = in.readLong();
        boolean replayedFlag = in.readBoolean();
        Object key = readKey(in);
        EventDeliveryId id = new EventDeliveryId(subId, bucketId, memberId, regionVersion);
        ContinuousVectorEvent event = new ContinuousVectorEvent(subId, key, score, bucketId,
            memberId, regionVersion, entryVersion, timestamp, replayedFlag);
        super.stagePendingIntentIfAbsent(event, id);
      } else if (op == OP_APPLIED) {
        EventDeliveryId id = new EventDeliveryId(subId, bucketId, memberId, regionVersion);
        super.markEffectAppliedIfAbsent(id);
      } else if (op == OP_RETIRED) {
        EventDeliveryId id = new EventDeliveryId(subId, bucketId, memberId, regionVersion);
        super.markPendingCompleted(id);
      } else if (op == OP_RECEIVED_WM) {
        super.persistReceivedWatermark(subId, bucketId, memberId, regionVersion);
      } else if (op == OP_COMMITTED_WM) {
        super.persistCommittedWatermark(subId, bucketId, memberId, regionVersion);
      } else if (op == OP_COVERING_WM) {
        super.persistCoveringWatermark(bucketId, memberId, regionVersion);
      } else {
        throw new IllegalArgumentException("Unknown WAL op: " + op);
      }
    }

    private static void writeKey(DataOutputStream out, Object key) throws IOException {
      if (key == null) {
        out.writeByte(KEY_NULL);
      } else if (key instanceof Integer) {
        out.writeByte(KEY_INTEGER);
        out.writeInt((Integer) key);
      } else if (key instanceof Long) {
        out.writeByte(KEY_LONG);
        out.writeLong((Long) key);
      } else {
        out.writeByte(KEY_STRING);
        out.writeUTF(key.toString());
      }
    }

    private static Object readKey(DataInputStream in) throws IOException {
      byte tag = in.readByte();
      if (tag == KEY_NULL) {
        return null;
      }
      if (tag == KEY_INTEGER) {
        return in.readInt();
      }
      if (tag == KEY_LONG) {
        return in.readLong();
      }
      if (tag == KEY_STRING) {
        return in.readUTF();
      }
      throw new IllegalArgumentException("Unknown WAL key tag: " + tag);
    }

    private void bufferFramedRecord(byte[] payload) {
      CRC32 crc = new CRC32();
      crc.update(payload);
      int crcVal = (int) crc.getValue();
      synchronized (walLock) {
        if (closed) {
          throw new IllegalStateException("WAL is closed: " + walPath);
        }
        try {
          DataOutputStream hdr = new DataOutputStream(walBuffer);
          hdr.writeInt(payload.length);
          hdr.writeInt(crcVal);
          walBuffer.write(payload);
        } catch (IOException e) {
          throw new UncheckedIOException("WAL buffer write failed: " + walPath, e);
        }
      }
    }

    private void bufferPendingRecord(ContinuousVectorEvent event, EventDeliveryId id) {
      try {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(128);
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(OP_PENDING);
        out.writeUTF(id.getSubscriptionId());
        out.writeInt(id.getBucketId());
        out.writeUTF(id.getMemberId());
        out.writeLong(id.getRegionVersion());
        out.writeInt(event.getEntryVersion());
        out.writeFloat(event.getSimilarityScore());
        out.writeLong(event.getTimestamp());
        out.writeBoolean(event.isReplayed());
        writeKey(out, event.getKey());
        out.flush();
        byte[] payload = baos.toByteArray();
        synchronized (walLock) {
          bufferFramedRecord(payload);
          if (openFrameActive) {
            openFramePendingRecords++;
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed encoding PENDING WAL record", e);
      }
    }

    private void bufferSimpleRecord(byte op, String subId, int bucketId, String memberId,
        long regionVersion) {
      try {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(96);
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(op);
        out.writeUTF(subId);
        out.writeInt(bucketId);
        out.writeUTF(memberId);
        out.writeLong(regionVersion);
        out.flush();
        bufferFramedRecord(baos.toByteArray());
      } catch (IOException e) {
        throw new UncheckedIOException("Failed encoding WAL record op=" + op, e);
      }
    }

    private void flushAndForceLocked() {
      if (closed) {
        throw new IllegalStateException("WAL is closed: " + walPath);
      }
      byte[] bytes = walBuffer.toByteArray();
      if (bytes.length > 0) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        try {
          while (buf.hasRemaining()) {
            channel.write(buf);
          }
          walBytesWritten.addAndGet(bytes.length);
          walBuffer.reset();
        } catch (IOException e) {
          throw new UncheckedIOException("WAL channel write failed: " + walPath, e);
        }
      }
      try {
        channel.force(true);
      } catch (IOException e) {
        throw new UncheckedIOException("WAL FileChannel.force(true) failed: " + walPath, e);
      }
    }

    @Override
    public void stagePendingIntent(ContinuousVectorEvent event, EventDeliveryId id) {
      super.stagePendingIntent(event, id);
      bufferPendingRecord(event, id);
    }

    @Override
    public boolean stagePendingIntentIfAbsent(ContinuousVectorEvent event, EventDeliveryId id) {
      boolean added = super.stagePendingIntentIfAbsent(event, id);
      if (added) {
        bufferPendingRecord(event, id);
      }
      return added;
    }

    @Override
    public boolean markEffectAppliedIfAbsent(EventDeliveryId id) {
      boolean added = super.markEffectAppliedIfAbsent(id);
      if (added) {
        bufferSimpleRecord(OP_APPLIED, id.getSubscriptionId(), id.getBucketId(), id.getMemberId(),
            id.getRegionVersion());
      }
      return added;
    }

    @Override
    public void markPendingCompleted(EventDeliveryId id) {
      boolean wasPending = super.isPendingIntent(id);
      super.markPendingCompleted(id);
      if (wasPending) {
        bufferSimpleRecord(OP_RETIRED, id.getSubscriptionId(), id.getBucketId(), id.getMemberId(),
            id.getRegionVersion());
      }
    }

    @Override
    public void persistReceivedWatermark(String subscriptionId, int bucketId, String memberId,
        long regionVersion) {
      long prev = super.getReceivedWatermark(subscriptionId, bucketId, memberId);
      super.persistReceivedWatermark(subscriptionId, bucketId, memberId, regionVersion);
      if (regionVersion > prev) {
        bufferSimpleRecord(OP_RECEIVED_WM, subscriptionId, bucketId, memberId, regionVersion);
      }
    }

    @Override
    public void persistCommittedWatermark(String subscriptionId, int bucketId, String memberId,
        long regionVersion) {
      long prev = super.getCommittedWatermark(subscriptionId, bucketId, memberId);
      super.persistCommittedWatermark(subscriptionId, bucketId, memberId, regionVersion);
      if (regionVersion > prev) {
        bufferSimpleRecord(OP_COMMITTED_WM, subscriptionId, bucketId, memberId, regionVersion);
      }
    }

    @Override
    public void persistCoveringWatermark(int bucketId, String memberId, long regionVersion) {
      long prev = super.getCoveringWatermark(bucketId, memberId);
      super.persistCoveringWatermark(bucketId, memberId, regionVersion);
      if (regionVersion > prev) {
        bufferSimpleRecord(OP_COVERING_WM, ContinuousVectorEvent.HEARTBEAT_SUBSCRIPTION_ID,
            bucketId, memberId, regionVersion);
      }
    }

    @Override
    public boolean isBatchedDurabilityEnabled() {
      return true;
    }

    @Override
    public void beginPendingFrame() {
      synchronized (walLock) {
        if (!closed) {
          openFrameActive = true;
          openFramePendingRecords = 0;
          bufferSimpleRecord(OP_FRAME_BEGIN, ContinuousVectorEvent.HEARTBEAT_SUBSCRIPTION_ID, 0,
              "*", 0L);
        }
      }
    }

    @Override
    public void commitPendingFrame() {
      synchronized (walLock) {
        if (!closed && openFrameActive) {
          int count = openFramePendingRecords;
          openFrameActive = false;
          openFramePendingRecords = 0;
          bufferSimpleRecord(OP_FRAME_COMMIT, ContinuousVectorEvent.HEARTBEAT_SUBSCRIPTION_ID,
              count, "*", 0L);
        }
      }
    }

    @Override
    public void abortPendingFrame() {
      synchronized (walLock) {
        openFrameActive = false;
        openFramePendingRecords = 0;
      }
    }

    public long getIncompleteFramesTruncatedOnOpen() {
      return incompleteFramesTruncatedOnOpen.get();
    }

    @Override
    public void forcePendingDurability() {
      synchronized (walLock) {
        flushAndForceLocked();
        pendingForceCount.incrementAndGet();
      }
    }

    @Override
    public void forceAppliedAndWatermarkDurability() {
      synchronized (walLock) {
        flushAndForceLocked();
        appliedForceCount.incrementAndGet();
      }
    }

    /**
     * Writes currently buffered unforced WAL records to the OS {@link FileChannel} WITHOUT calling
     * {@code channel.force(true)}, modeling an OS page-cache writeback that lands complete unforced
     * records on disk prior to a process crash.
     */
    public void flushBufferToChannelWithoutForce() throws IOException {
      synchronized (walLock) {
        if (closed) {
          throw new IllegalStateException("WAL is closed: " + walPath);
        }
        byte[] bytes = walBuffer.toByteArray();
        if (bytes.length > 0) {
          ByteBuffer buf = ByteBuffer.wrap(bytes);
          while (buf.hasRemaining()) {
            channel.write(buf);
          }
          walBytesWritten.addAndGet(bytes.length);
          walBuffer.reset();
        }
      }
    }

    /**
     * Simulates an abrupt client crash mid-append: writes at most {@code maxBytesToWrite} bytes of
     * the buffered unforced WAL records to {@link FileChannel} without {@code force(true)} (leaving
     * a torn/partial trailing record at EOF) and closes the channel.
     */
    public void simulateCrashWithPartialUnforcedAppend(int maxBytesToWrite) throws IOException {
      synchronized (walLock) {
        if (!closed) {
          try {
            byte[] bytes = walBuffer.toByteArray();
            int len = Math.max(0, Math.min(maxBytesToWrite, bytes.length));
            if (len > 0) {
              ByteBuffer buf = ByteBuffer.wrap(bytes, 0, len);
              while (buf.hasRemaining()) {
                channel.write(buf);
              }
              walBytesWritten.addAndGet(len);
            }
          } finally {
            closed = true;
            walBuffer.reset();
            channel.close();
          }
        }
      }
    }

    /**
     * Simulates an abrupt client crash ({@code SIGKILL} / power loss): drops all buffered
     * unforced WAL bytes and closes the underlying {@link FileChannel} without flushing or calling
     * {@code force(true)}.
     */
    public void simulateCrashCloseWithoutFlush() throws IOException {
      synchronized (walLock) {
        if (!closed) {
          closed = true;
          walBuffer.reset();
          channel.close();
        }
      }
    }

    public int getBufferedUnforcedBytes() {
      synchronized (walLock) {
        return walBuffer.size();
      }
    }

    public long getTruncatedTailBytesOnOpen() {
      return truncatedTailBytesOnOpen.get();
    }

    @Override
    public void close() throws IOException {
      synchronized (walLock) {
        if (!closed) {
          try {
            if (walBuffer.size() > 0) {
              flushAndForceLocked();
            }
          } finally {
            closed = true;
            channel.close();
          }
        }
      }
    }

    public Path getWalPath() {
      return walPath;
    }

    public long getPendingForceCount() {
      return pendingForceCount.get();
    }

    public long getAppliedForceCount() {
      return appliedForceCount.get();
    }

    public long getTotalForceCount() {
      return pendingForceCount.get() + appliedForceCount.get();
    }

    public long getWalBytesWritten() {
      return walBytesWritten.get();
    }

    public long getRecordsReplayedOnOpen() {
      return recordsReplayedOnOpen.get();
    }
  }

  private final RvvClientGate gate;
  private final DurableDeliveryStore store;
  private final EffectHandler effectHandler;
  private final CrashBoundaryHook crashHook;
  private final ConcurrentHashMap<String, Object> streamStageLocks = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ReentrantLock> streamExecutionFences =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Integer, ReentrantReadWriteLock> sessionEpochLifecycleLocks =
      new ConcurrentHashMap<>();
  private final Set<EventDeliveryId> inFlightExecutions = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<Integer, AtomicLong> activeSessionEpochByBucket =
      new ConcurrentHashMap<>();

  private static final class OrderedIngressBarrier {
    final int bucketId;
    long nextExpectedSeq = 1L;

    OrderedIngressBarrier(int bucketId) {
      this.bucketId = bucketId;
    }
  }

  private static final class ExecutedMatch {
    final ContinuousVectorEvent event;
    final EventDeliveryId id;
    final boolean appliedNow;

    ExecutedMatch(ContinuousVectorEvent event, EventDeliveryId id, boolean appliedNow) {
      this.event = event;
      this.id = id;
      this.appliedNow = appliedNow;
    }
  }

  private final ConcurrentHashMap<String, OrderedIngressBarrier> orderedIngressBarriers =
      new ConcurrentHashMap<>();
  private final AtomicLong effectsExecutedCount = new AtomicLong();
  private final AtomicLong deduplicatedEffectsCount = new AtomicLong();
  private final AtomicLong recoveredPendingCount = new AtomicLong();
  private final AtomicLong durableAdmissionsCount = new AtomicLong();
  private final AtomicLong staleSessionEventsRejectedCount = new AtomicLong();
  private volatile BiConsumer<ContinuousVectorEvent, Long> beforeDurableStageHookForTest;
  private volatile Runnable beforeFrameCommitAndForceHookForTest;
  private volatile BiConsumer<ContinuousVectorEvent, EventDeliveryId> beforeExecutionFenceHookForTest;
  private volatile BiConsumer<ContinuousVectorEvent, EventDeliveryId> afterPhase2EpochCheckHookForTest;
  private volatile BiConsumer<ContinuousVectorEvent, Long> afterHeartbeatEpochCheckHookForTest;
  private final ThreadLocal<Integer> effectHandlerReentrancyDepth =
      ThreadLocal.withInitial(() -> 0);
  private volatile CheckpointAckListener checkpointAckListener;
  private final ConcurrentHashMap<String, AtomicLong> lastEmittedAckByStream =
      new ConcurrentHashMap<>();

  public IdempotentRvvConsumer(RvvClientGate gate, DurableDeliveryStore store,
      EffectHandler effectHandler) {
    this(gate, store, effectHandler, null);
  }

  /**
   * Package/test seam invoked strictly after {@link #processOrderedFrame} claims its monotonic
   * per-stream ingress turn and strictly before entering {@code streamStageLock} for Phase-1
   * durable staging.
   */
  public void setBeforeDurableStageHookForTest(
      BiConsumer<ContinuousVectorEvent, Long> hook) {
    this.beforeDurableStageHookForTest = hook;
  }

  /**
   * Package/test seam invoked inside {@link #stageBatchPhase1} strictly AFTER all {@code PENDING}
   * intents of the frame are buffered in the WAL and strictly BEFORE {@code OP_FRAME_COMMIT} and
   * {@link DurableDeliveryStore#forcePendingDurability()}, while {@code OrderedIngressBarrier}
   * ({@code L1}) still blocks any subsequent frame or covering watermark heartbeat.
   */
  public void setBeforeFrameCommitAndForceHookForTest(Runnable hook) {
    this.beforeFrameCommitAndForceHookForTest = hook;
  }

  private void assertNotReentrantFromEffectHandler() {
    if (effectHandlerReentrancyDepth.get() > 0) {
      throw new IllegalStateException(
          "EffectHandler must not re-enter IdempotentRvvConsumer or acquire L1..L5 locks");
    }
  }

  /**
   * Package/test seam invoked strictly after Phase-1 durable staging releases
   * {@code streamStageLock} and strictly before Phase-2 acquires {@code streamExecutionFences},
   * enabling deterministic verification of old-session epoch+intent revalidation under the fence.
   */
  public void setBeforeExecutionFenceHookForTest(
      BiConsumer<ContinuousVectorEvent, EventDeliveryId> hook) {
    this.beforeExecutionFenceHookForTest = hook;
  }

  /**
   * Package/test seam invoked strictly AFTER Phase-2's final {@link #isStaleSessionEpoch} check
   * under {@code (execFence, sessionEpochLifecycleLock.readLock(), streamStageLock)} and strictly
   * BEFORE {@code effectHandler.apply(...)}, proving strict serialization against concurrent
   * {@link #advanceSessionEpoch(int)}.
   */
  public void setAfterPhase2EpochCheckHookForTest(
      BiConsumer<ContinuousVectorEvent, EventDeliveryId> hook) {
    this.afterPhase2EpochCheckHookForTest = hook;
  }

  /**
   * Package/test seam invoked strictly AFTER a heartbeat's final {@link #isStaleSessionEpoch}
   * check under {@code (sessionEpochLifecycleLock.readLock(), streamStageLock)} and strictly BEFORE
   * watermark persistence / {@code gate.tryAccept(hb)}, proving strict serialization against
   * concurrent {@link #advanceSessionEpoch(int)}.
   */
  public void setAfterHeartbeatEpochCheckHookForTest(
      BiConsumer<ContinuousVectorEvent, Long> hook) {
    this.afterHeartbeatEpochCheckHookForTest = hook;
  }

  /**
   * Registers an optional callback notified strictly monotonically whenever the consumer's safe
   * committed watermark {@code V_client[bucketId, memberId]} advances (on heartbeat receipt,
   * {@code PENDING} retirement unblocking a deferred covering watermark, or crash recovery).
   */
  public void setCheckpointAckListener(CheckpointAckListener listener) {
    this.checkpointAckListener = listener;
  }

  private void emitSafeClientWatermarkAckIfAdvanced(int bucketId, String memberId) {
    CheckpointAckListener listener = this.checkpointAckListener;
    if (listener == null || memberId == null || memberId.isEmpty()) {
      return;
    }
    Long safeHw = getCommittedHighWaterByMember(bucketId).get(memberId);
    if (safeHw == null || safeHw <= 0L) {
      return;
    }
    AtomicLong last = lastEmittedAckByStream.computeIfAbsent(bucketId + "|" + memberId,
        ignored -> new AtomicLong(0L));
    while (true) {
      long prev = last.get();
      if (safeHw <= prev) {
        return;
      }
      if (last.compareAndSet(prev, safeHw)) {
        listener.onWatermarkCommitted(bucketId, memberId, safeHw);
        return;
      }
    }
  }

  public IdempotentRvvConsumer(RvvClientGate gate, DurableDeliveryStore store,
      EffectHandler effectHandler, CrashBoundaryHook crashHook) {
    this.gate = Objects.requireNonNull(gate, "gate must not be null");
    this.store = Objects.requireNonNull(store, "store must not be null");
    this.effectHandler = Objects.requireNonNull(effectHandler, "effectHandler must not be null");
    this.crashHook = crashHook;
  }

  private Object getStreamStageLock(int bucketId, String memberId) {
    return streamStageLocks.computeIfAbsent(bucketId + "|" + memberId, ignored -> new Object());
  }

  private ReentrantReadWriteLock getSessionEpochLifecycleLock(int bucketId) {
    return sessionEpochLifecycleLocks.computeIfAbsent(bucketId,
        ignored -> new ReentrantReadWriteLock(true));
  }

  private static String streamFenceKey(String subscriptionId, int bucketId, String memberId) {
    return subscriptionId + "|" + bucketId + "|" + memberId;
  }

  private ReentrantLock getStreamExecutionFence(String subscriptionId, int bucketId,
      String memberId) {
    return streamExecutionFences.computeIfAbsent(streamFenceKey(subscriptionId, bucketId, memberId),
        ignored -> new ReentrantLock());
  }

  private List<ReentrantLock> acquireSortedExecutionFences(Set<String> keys) {
    if (keys.isEmpty()) {
      return Collections.emptyList();
    }
    TreeSet<String> sorted = new TreeSet<>(keys);
    List<ReentrantLock> acquired = new ArrayList<>(sorted.size());
    for (String key : sorted) {
      ReentrantLock lock =
          streamExecutionFences.computeIfAbsent(key, ignored -> new ReentrantLock());
      lock.lock();
      acquired.add(lock);
    }
    return acquired;
  }

  private static void releaseExecutionFences(List<ReentrantLock> acquired) {
    for (int i = acquired.size() - 1; i >= 0; i--) {
      acquired.get(i).unlock();
    }
  }

  /**
   * Returns the current monotonic receiver session epoch ({@code >= 1}) active for
   * {@code bucketId}. Transport connections bind to this epoch via
   * {@link #createSessionSink(int)} so any delayed heartbeat or match from a disconnected prior
   * session is deterministically rejected before advancing watermarks.
   */
  public long getActiveSessionEpoch(int bucketId) {
    return activeSessionEpochByBucket.computeIfAbsent(bucketId, ignored -> new AtomicLong(1L))
        .get();
  }

  /**
   * Atomically advances the monotonic receiver session epoch for {@code bucketId} under
   * {@code sessionEpochLifecycleLock[bucketId].writeLock()}, strictly serializing the epoch
   * transition against every in-flight Phase-1 staging call, Phase-2 handler invocation + WAL
   * retirement, and heartbeat watermark update (all of which hold
   * {@code sessionEpochLifecycleLock[bucketId].readLock()}). Once this method returns, NO old
   * worker—even one previously paused after its final {@code isStaleSessionEpoch} check—can still
   * invoke {@code effectHandler} or advance {@code V_client}.
   */
  public long advanceSessionEpoch(int bucketId) {
    assertNotReentrantFromEffectHandler();
    ReentrantReadWriteLock.WriteLock writeLock =
        getSessionEpochLifecycleLock(bucketId).writeLock();
    long next;
    writeLock.lock();
    try {
      next = activeSessionEpochByBucket.computeIfAbsent(bucketId, ignored -> new AtomicLong(1L))
          .incrementAndGet();
    } finally {
      writeLock.unlock();
    }
    for (OrderedIngressBarrier barrier : orderedIngressBarriers.values()) {
      if (barrier.bucketId == bucketId) {
        synchronized (barrier) {
          barrier.notifyAll();
        }
      }
    }
    return next;
  }

  /**
   * Invoked on transport/session disconnect for {@code bucketId}; advances the monotonic session
   * epoch so stale heartbeats from the dead session cannot advance {@code V_client} past any
   * dropped match batch.
   */
  public long onSessionDisconnect(int bucketId) {
    return advanceSessionEpoch(bucketId);
  }

  /**
   * Returns a session-scoped {@link ContinuousVectorEventSink} bound to the current active
   * {@code sessionEpoch} for {@code bucketId}.
   */
  public ContinuousVectorEventSink createSessionSink(int bucketId) {
    return createSessionSink(bucketId, getActiveSessionEpoch(bucketId));
  }

  /**
   * Returns a session-scoped {@link ContinuousVectorEventSink} bound to an explicit
   * {@code sessionEpoch} for {@code bucketId}.
   */
  public ContinuousVectorEventSink createSessionSink(int bucketId, long sessionEpoch) {
    if (sessionEpoch <= 0L) {
      throw new IllegalArgumentException("sessionEpoch must be > 0, got: " + sessionEpoch);
    }
    return new ContinuousVectorEventSink() {
      @Override
      public void onEvent(ContinuousVectorEvent event) {
        if (event != null) {
          processEvent(event, sessionEpoch);
        }
      }

      @Override
      public void onEventBatch(List<ContinuousVectorEvent> events) {
        if (events != null) {
          processEventBatch(events, sessionEpoch);
        }
      }
    };
  }

  /**
   * Returns a single-stream ordered-ingress {@link ContinuousVectorEventSink} bound to
   * {@code sessionEpoch} that assigns monotonic per-{@code (bucketId, memberId)} ingress sequence
   * numbers and enforces synchronous Phase-1 durable admission (including batched
   * {@code FileChannel.force(true)} for multi-subscription frames) before any later match or
   * covering heartbeat can enter {@code streamStageLock}.
   */
  public ContinuousVectorEventSink createOrderedSessionSink(int bucketId, long sessionEpoch) {
    if (sessionEpoch <= 0L) {
      throw new IllegalArgumentException("sessionEpoch must be > 0, got: " + sessionEpoch);
    }
    Map<String, AtomicLong> seqByMember = new ConcurrentHashMap<>();
    return new ContinuousVectorEventSink() {
      @Override
      public synchronized void onEvent(ContinuousVectorEvent event) {
        if (event != null) {
          long seq = seqByMember.computeIfAbsent(event.getMemberId(), ignored -> new AtomicLong(0L))
              .incrementAndGet();
          processOrderedFrame(event, sessionEpoch, seq);
        }
      }

      @Override
      public synchronized void onEventBatch(List<ContinuousVectorEvent> events) {
        if (events == null || events.isEmpty()) {
          return;
        }
        String commonMember = null;
        int commonBucket = -1;
        boolean singleStreamFrame = true;
        int nonNullCount = 0;
        for (ContinuousVectorEvent event : events) {
          if (event == null) {
            continue;
          }
          nonNullCount++;
          if (commonMember == null) {
            commonMember = event.getMemberId();
            commonBucket = event.getBucketId();
          } else if (commonBucket != event.getBucketId()
              || !commonMember.equals(event.getMemberId())) {
            singleStreamFrame = false;
            break;
          }
        }
        if (nonNullCount == 0) {
          return;
        }
        if (singleStreamFrame && nonNullCount > 1) {
          long seq = seqByMember.computeIfAbsent(commonMember, ignored -> new AtomicLong(0L))
              .incrementAndGet();
          processOrderedFrameBatch(events, sessionEpoch, seq);
          return;
        }
        for (ContinuousVectorEvent event : events) {
          if (event != null) {
            onEvent(event);
          }
        }
      }
    };
  }

  /**
   * Processes a single wire frame carrying a monotonic per-{@code (bucketId, memberId,
   * sessionEpoch)} ingress sequence {@code ingressSeq >= 1}, enforcing the client ordered-ingress
   * durable admission invariant: frame {@code k + 1} (whether a later match {@code v + 1} or a
   * covering watermark heartbeat {@code HB(v_h)}) cannot enter {@code streamStageLock}, durably
   * stage, execute Phase 2, or advance {@code V_client} until frame {@code k} has completed Phase-1
   * durable {@code PENDING} staging + {@link DurableDeliveryStore#forcePendingDurability()} (or the
   * session epoch has been invalidated by disconnect).
   */
  public boolean processOrderedFrame(ContinuousVectorEvent event, long sessionEpoch,
      long ingressSeq) {
    assertNotReentrantFromEffectHandler();
    Objects.requireNonNull(event, "event must not be null");
    if (ingressSeq <= 0L) {
      throw new IllegalArgumentException("ingressSeq must be > 0, got: " + ingressSeq);
    }
    int bucketId = event.getBucketId();
    String memberId = event.getMemberId();
    String barrierKey = bucketId + "|" + memberId + "|" + sessionEpoch;
    OrderedIngressBarrier barrier = orderedIngressBarriers.computeIfAbsent(barrierKey,
        ignored -> new OrderedIngressBarrier(bucketId));

    synchronized (barrier) {
      while (barrier.nextExpectedSeq < ingressSeq && !isStaleSessionEpoch(bucketId, sessionEpoch)) {
        try {
          barrier.wait();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
        staleSessionEventsRejectedCount.incrementAndGet();
        return false;
      }
      if (barrier.nextExpectedSeq > ingressSeq) {
        deduplicatedEffectsCount.incrementAndGet();
        return false;
      }
    }

    BiConsumer<ContinuousVectorEvent, Long> preStageHook = this.beforeDurableStageHookForTest;
    if (preStageHook != null) {
      preStageHook.accept(event, ingressSeq);
    }

    if (event.isHeartbeat()) {
      boolean accepted = processEvent(event, sessionEpoch);
      synchronized (barrier) {
        if (barrier.nextExpectedSeq == ingressSeq) {
          barrier.nextExpectedSeq = ingressSeq + 1L;
          barrier.notifyAll();
        }
      }
      return accepted;
    }

    // Complete Phase-1 durable PENDING staging + WAL force strictly BEFORE releasing the ingress
    // turn for frame ingressSeq + 1; if staging throws (e.g., pre-stage crash), do NOT advance the
    // ingress turn so no later match or heartbeat can overtake the unstaged frame!
    EventDeliveryId staged = stagePendingIntent(event, sessionEpoch);
    if (staged != null) {
      store.forcePendingDurability();
    }
    synchronized (barrier) {
      if (barrier.nextExpectedSeq == ingressSeq) {
        barrier.nextExpectedSeq = ingressSeq + 1L;
        barrier.notifyAll();
      }
    }
    if (staged == null) {
      return false;
    }
    return executeStagedPhase2(event, staged, sessionEpoch);
  }

  /**
   * Processes a multi-subscription wire frame (up to {@code M} matching subscriptions for a
   * single {@code (bucketId, memberId)} mutation plus optional trailing watermark heartbeat) under
   * {@code OrderedIngressBarrier}: stages all non-heartbeat {@code PENDING} intents in the frame,
   * executes ONE batched {@link DurableDeliveryStore#forcePendingDurability()} fsync strictly
   * BEFORE releasing {@code OrderedIngressBarrier} or invoking any callback, executes effects, and
   * executes ONE batched {@link DurableDeliveryStore#forceAppliedAndWatermarkDurability()} fsync
   * strictly BEFORE retiring {@code PENDING} intents or advancing committed watermarks.
   */
  public int processOrderedFrameBatch(List<ContinuousVectorEvent> events, long sessionEpoch,
      long ingressSeq) {
    assertNotReentrantFromEffectHandler();
    Objects.requireNonNull(events, "events must not be null");
    if (ingressSeq <= 0L) {
      throw new IllegalArgumentException("ingressSeq must be > 0, got: " + ingressSeq);
    }
    ContinuousVectorEvent firstNonNull = null;
    for (ContinuousVectorEvent ev : events) {
      if (ev != null) {
        firstNonNull = ev;
        break;
      }
    }
    if (firstNonNull == null) {
      return 0;
    }
    int bucketId = firstNonNull.getBucketId();
    String memberId = firstNonNull.getMemberId();
    String barrierKey = bucketId + "|" + memberId + "|" + sessionEpoch;
    OrderedIngressBarrier barrier = orderedIngressBarriers.computeIfAbsent(barrierKey,
        ignored -> new OrderedIngressBarrier(bucketId));

    synchronized (barrier) {
      while (barrier.nextExpectedSeq < ingressSeq && !isStaleSessionEpoch(bucketId, sessionEpoch)) {
        try {
          barrier.wait();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return 0;
        }
      }
      if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
        staleSessionEventsRejectedCount.incrementAndGet();
        return 0;
      }
      if (barrier.nextExpectedSeq > ingressSeq) {
        deduplicatedEffectsCount.incrementAndGet();
        return 0;
      }
    }

    BiConsumer<ContinuousVectorEvent, Long> preStageHook = this.beforeDurableStageHookForTest;
    if (preStageHook != null) {
      preStageHook.accept(firstNonNull, ingressSeq);
    }

    // Phase 1: Stage every match in the frame inside an atomic FRAME_BEGIN..FRAME_COMMIT WAL
    // transaction and execute ONE batched PENDING WAL force strictly BEFORE releasing
    // OrderedIngressBarrier or executing any callback.
    List<ContinuousVectorEvent> eligible = stageBatchPhase1(events, sessionEpoch);

    synchronized (barrier) {
      if (barrier.nextExpectedSeq == ingressSeq) {
        barrier.nextExpectedSeq = ingressSeq + 1L;
        barrier.notifyAll();
      }
    }

    return executeStagedBatchPhase2(eligible, sessionEpoch);
  }

  private boolean isStaleSessionEpoch(int bucketId, long sessionEpoch) {
    return sessionEpoch > 0L && sessionEpoch != getActiveSessionEpoch(bucketId);
  }

  @Override
  public void onEvent(ContinuousVectorEvent event) {
    processEvent(event);
  }

  @Override
  public void onEventBatch(List<ContinuousVectorEvent> events) {
    processEventBatch(events);
  }

  /**
   * Sequentially stages an incoming match event into the durable pending-intent log after
   * atomically verifying it has not already been committed, applied, or staged under the stream
   * admission lock.
   */
  public EventDeliveryId stagePendingIntent(ContinuousVectorEvent event) {
    return stagePendingIntent(event, 0L);
  }

  /**
   * Session-epoch fenced variant of {@link #stagePendingIntent(ContinuousVectorEvent)}; acquires
   * {@code sessionEpochLifecycleLock[bucketId].readLock()} then {@code streamStageLock} and rejects
   * events tagged with a stale {@code sessionEpoch != activeSessionEpoch(bucketId)} before staging.
   */
  public EventDeliveryId stagePendingIntent(ContinuousVectorEvent event, long sessionEpoch) {
    assertNotReentrantFromEffectHandler();
    Objects.requireNonNull(event, "event must not be null");
    if (event.isHeartbeat()) {
      return null;
    }
    EventDeliveryId id = EventDeliveryId.fromEvent(event);
    String subId = event.getSubscriptionId();
    int bucketId = event.getBucketId();
    String memberId = event.getMemberId();
    long ver = event.getRegionVersion();
    ReentrantReadWriteLock.ReadLock epochReadLock =
        getSessionEpochLifecycleLock(bucketId).readLock();
    epochReadLock.lock();
    try {
      synchronized (getStreamStageLock(bucketId, memberId)) {
        if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
          staleSessionEventsRejectedCount.incrementAndGet();
          return null;
        }
        long committed = store.getCommittedWatermark(subId, bucketId, memberId);
        if (ver <= committed || store.isEffectApplied(id) || store.isPendingIntent(id)) {
          return id;
        }
        if (crashHook != null) {
          crashHook.onBoundary(CrashPhase.BEFORE_DURABLE_PENDING_STAGE, event, id);
        }
        if (store.stagePendingIntentIfAbsent(event, id)) {
          durableAdmissionsCount.incrementAndGet();
        }
        store.persistReceivedWatermark(subId, bucketId, memberId, ver);
      }
      return id;
    } finally {
      epochReadLock.unlock();
    }
  }

  /**
   * Processes a FIFO batch of received {@link ContinuousVectorEvent}s by sequentially staging every
   * non-heartbeat match intent into durable {@code PENDING} state, executing ONE batched
   * {@link DurableDeliveryStore#forcePendingDurability()} fsync before invoking any side effect or
   * trailing heartbeat, executing side effects, and executing ONE batched
   * {@link DurableDeliveryStore#forceAppliedAndWatermarkDurability()} fsync before retiring
   * {@code PENDING} intents and advancing committed watermarks.
   *
   * @return number of first-time match effects / heartbeats processed.
   */
  public int processEventBatch(List<ContinuousVectorEvent> events) {
    return processEventBatch(events, 0L);
  }

  /**
   * Session-epoch fenced variant of {@link #processEventBatch(List)}; rejects any event belonging
   * to a stale {@code sessionEpoch} before staging or advancing watermarks.
   */
  public int processEventBatch(List<ContinuousVectorEvent> events, long sessionEpoch) {
    assertNotReentrantFromEffectHandler();
    Objects.requireNonNull(events, "events must not be null");
    List<ContinuousVectorEvent> eligible = stageBatchPhase1(events, sessionEpoch);
    return executeStagedBatchPhase2(eligible, sessionEpoch);
  }

  private List<ContinuousVectorEvent> stageBatchPhase1(List<ContinuousVectorEvent> events,
      long sessionEpoch) {
    List<ContinuousVectorEvent> eligible = new ArrayList<>(events.size());
    boolean hasMatch = false;
    for (ContinuousVectorEvent event : events) {
      if (event != null && !event.isHeartbeat()) {
        hasMatch = true;
        break;
      }
    }
    boolean transactionalFrame = hasMatch && store.isBatchedDurabilityEnabled();
    if (transactionalFrame) {
      store.beginPendingFrame();
    }
    boolean stagedAnyMatch = false;
    try {
      for (ContinuousVectorEvent event : events) {
        if (event == null) {
          continue;
        }
        if (isStaleSessionEpoch(event.getBucketId(), sessionEpoch)) {
          staleSessionEventsRejectedCount.incrementAndGet();
          continue;
        }
        if (!event.isHeartbeat()) {
          if (stagePendingIntent(event, sessionEpoch) == null) {
            continue;
          }
          stagedAnyMatch = true;
        }
        eligible.add(event);
      }
      if (transactionalFrame) {
        Runnable preCommitHook = this.beforeFrameCommitAndForceHookForTest;
        if (preCommitHook != null) {
          preCommitHook.run();
        }
        store.commitPendingFrame();
      }
      if (stagedAnyMatch) {
        store.forcePendingDurability();
      }
      return eligible;
    } catch (RuntimeException | Error t) {
      if (transactionalFrame) {
        store.abortPendingFrame();
      }
      throw t;
    }
  }

  private int executeStagedBatchPhase2(List<ContinuousVectorEvent> eligible, long sessionEpoch) {
    if (!store.isBatchedDurabilityEnabled()) {
      int processed = 0;
      for (ContinuousVectorEvent event : eligible) {
        if (event.isHeartbeat()) {
          if (processEvent(event, sessionEpoch)) {
            processed++;
          }
        } else if (executeStagedPhase2(event, EventDeliveryId.fromEvent(event), sessionEpoch)) {
          processed++;
        }
      }
      return processed;
    }
    int processed = 0;
    List<ExecutedMatch> executedRun = new ArrayList<>(Math.min(eligible.size(), 64));
    Set<String> seenStreamsInRun = new HashSet<>();
    for (ContinuousVectorEvent event : eligible) {
      if (event.isHeartbeat()) {
        flushExecutedMatchRun(executedRun);
        seenStreamsInRun.clear();
        if (processEvent(event, sessionEpoch)) {
          processed++;
        }
        continue;
      }
      String streamKey =
          streamFenceKey(event.getSubscriptionId(), event.getBucketId(), event.getMemberId());
      if (!seenStreamsInRun.add(streamKey)) {
        flushExecutedMatchRun(executedRun);
        seenStreamsInRun.clear();
        seenStreamsInRun.add(streamKey);
      }
      EventDeliveryId id = EventDeliveryId.fromEvent(event);
      ExecutedMatch exec = executeStagedPhase2BeforeForce(event, id, sessionEpoch);
      if (exec != null) {
        executedRun.add(exec);
        if (exec.appliedNow) {
          processed++;
        }
      }
    }
    flushExecutedMatchRun(executedRun);
    return processed;
  }

  private void flushExecutedMatchRun(List<ExecutedMatch> executedRun) {
    if (executedRun.isEmpty()) {
      return;
    }
    // Phase-2 batched durability barrier: ONE FileChannel.force(true) making ALL APPLIED records
    // in this multi-subscription frame durable strictly BEFORE Window B / PENDING retirement /
    // committed watermark advance / server ACK.
    store.forceAppliedAndWatermarkDurability();
    try {
      Set<String> ackCandidates = new HashSet<>();
      for (ExecutedMatch exec : executedRun) {
        if (crashHook != null) {
          crashHook.onBoundary(CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT, exec.event,
              exec.id);
        }
        String subId = exec.event.getSubscriptionId();
        int bucketId = exec.event.getBucketId();
        String memberId = exec.event.getMemberId();
        long ver = exec.event.getRegionVersion();
        ReentrantLock execFence = getStreamExecutionFence(subId, bucketId, memberId);
        execFence.lock();
        try {
          synchronized (getStreamStageLock(bucketId, memberId)) {
            store.markPendingCompleted(exec.id);
            long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
            if (lowestPending > ver) {
              long committed =
                  advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId, ver);
              gate.tryAccept(exec.event);
              if (committed > ver) {
                gate.restoreHighWaterVersion(subId, bucketId, memberId, committed);
              }
              ackCandidates.add(bucketId + "|" + memberId);
            }
          }
        } finally {
          execFence.unlock();
        }
      }
      for (String stream : ackCandidates) {
        int sep = stream.indexOf('|');
        emitSafeClientWatermarkAckIfAdvanced(Integer.parseInt(stream.substring(0, sep)),
            stream.substring(sep + 1));
      }
    } finally {
      executedRun.clear();
    }
  }

  /**
   * Processes an incoming {@link ContinuousVectorEvent} through sequential per-stream durable
   * pending-intent staging, idempotent {@link EventDeliveryId} ledger checking, effect execution,
   * and contiguous prefix watermark commitment below any unfinished {@code PENDING} intent.
   *
   * @return {@code true} if the event effect was executed (or heartbeat processed) for the first
   *         time, or {@code false} if deterministically suppressed as an already-applied duplicate.
   */
  public boolean processEvent(ContinuousVectorEvent event) {
    return processEvent(event, 0L);
  }

  /**
   * Session-epoch fenced variant of {@link #processEvent(ContinuousVectorEvent)}; holds
   * {@code sessionEpochLifecycleLock[bucketId].readLock()} across epoch verification and watermark
   * / staging operations so concurrent {@link #advanceSessionEpoch(int)} strictly serializes with
   * both heartbeat admission and Phase-2 handler invocation.
   */
  public boolean processEvent(ContinuousVectorEvent event, long sessionEpoch) {
    assertNotReentrantFromEffectHandler();
    Objects.requireNonNull(event, "event must not be null");
    if (event.isHeartbeat()) {
      return processCoveringWatermark(event, sessionEpoch);
    }
    int bucketId = event.getBucketId();
    String memberId = event.getMemberId();
    long ver = event.getRegionVersion();
    Object streamLock = getStreamStageLock(bucketId, memberId);

    EventDeliveryId id = EventDeliveryId.fromEvent(event);
    String subId = event.getSubscriptionId();
    // Phase 1: Atomic durable admission check over sessionEpoch + committed + applied + pending
    // state AND WAL staging inside (sessionEpochLifecycleLock.readLock(), streamStageLock).
    boolean stagedNow = false;
    ReentrantReadWriteLock.ReadLock epochReadLock =
        getSessionEpochLifecycleLock(bucketId).readLock();
    epochReadLock.lock();
    try {
      synchronized (streamLock) {
        if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
          staleSessionEventsRejectedCount.incrementAndGet();
          return false;
        }
        long committed = store.getCommittedWatermark(subId, bucketId, memberId);
        if (ver <= committed || store.isEffectApplied(id)) {
          deduplicatedEffectsCount.incrementAndGet();
          store.markPendingCompleted(id);
          long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
          if (lowestPending > ver) {
            long updated = advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId,
                ver);
            gate.restoreHighWaterVersion(subId, bucketId, memberId, updated);
          }
          return false;
        }

        if (store.isPendingIntent(id)) {
          if (inFlightExecutions.contains(id)) {
            deduplicatedEffectsCount.incrementAndGet();
            return false;
          }
        } else {
          if (crashHook != null) {
            crashHook.onBoundary(CrashPhase.BEFORE_DURABLE_PENDING_STAGE, event, id);
          }
          if (store.stagePendingIntentIfAbsent(event, id)) {
            durableAdmissionsCount.incrementAndGet();
            stagedNow = true;
          }
        }
        store.persistReceivedWatermark(subId, bucketId, memberId, ver);
      }
      if (stagedNow) {
        store.forcePendingDurability();
      }
    } finally {
      epochReadLock.unlock();
    }

    return executeStagedPhase2(event, id, sessionEpoch);
  }

  /**
   * Processes a covering watermark heartbeat {@code HB(v_h)} under
   * {@code (L3.readLock -> L4 -> L5)}, recording {@code OP_COVERING_WM(v_h)} and advancing each
   * subscription's committed watermark strictly up to {@code min(v_h, lowestPending - 1)} so
   * {@code V_client} never overtakes any unfinished durable {@code PENDING} intent.
   */
  private boolean processCoveringWatermark(ContinuousVectorEvent event, long sessionEpoch) {
    int bucketId = event.getBucketId();
    String memberId = event.getMemberId();
    long ver = event.getRegionVersion();
    Object streamLock = getStreamStageLock(bucketId, memberId);
    boolean committedAdvanced = false;
    boolean result;
    ReentrantReadWriteLock.ReadLock epochReadLock =
        getSessionEpochLifecycleLock(bucketId).readLock();
    epochReadLock.lock();
    try {
      boolean coveringAdvanced = false;
      synchronized (streamLock) {
        if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
          staleSessionEventsRejectedCount.incrementAndGet();
          return false;
        }
        BiConsumer<ContinuousVectorEvent, Long> postCheckHbHook =
            this.afterHeartbeatEpochCheckHookForTest;
        if (postCheckHbHook != null) {
          postCheckHbHook.accept(event, sessionEpoch);
        }
        if (ver > store.getCoveringWatermark(bucketId, memberId)) {
          store.persistCoveringWatermark(bucketId, memberId, ver);
          coveringAdvanced = true;
        }
        Collection<String> subs = gate.getActiveSubscriptionIds();
        if (subs.isEmpty()) {
          subs = store.getTrackedSubscriptions(bucketId, memberId);
        }
        boolean blockedByPending = false;
        Map<String, Long> safeGateAdvances = null;
        for (String subId : subs) {
          store.persistReceivedWatermark(subId, bucketId, memberId, ver);
          long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
          long safeCommit =
              (lowestPending == Long.MAX_VALUE) ? ver : Math.min(ver, lowestPending - 1L);
          if (safeCommit > store.getCommittedWatermark(subId, bucketId, memberId)) {
            store.persistCommittedWatermark(subId, bucketId, memberId, safeCommit);
            committedAdvanced = true;
          }
          if (lowestPending <= ver) {
            blockedByPending = true;
          }
          if (safeCommit > 0L) {
            if (safeGateAdvances == null) {
              safeGateAdvances = new HashMap<>();
            }
            safeGateAdvances.put(subId, safeCommit);
          }
        }
        if (blockedByPending) {
          if (safeGateAdvances != null) {
            for (Map.Entry<String, Long> e : safeGateAdvances.entrySet()) {
              gate.restoreHighWaterVersion(e.getKey(), bucketId, memberId, e.getValue());
            }
          }
          result = true;
        } else {
          result = gate.tryAccept(event);
        }
      }
      if (committedAdvanced || coveringAdvanced) {
        store.forceAppliedAndWatermarkDurability();
      }
    } finally {
      epochReadLock.unlock();
    }
    if (committedAdvanced) {
      emitSafeClientWatermarkAckIfAdvanced(bucketId, memberId);
    }
    return result;
  }

  /**
   * Phase 2 execution under the strict lock hierarchy {@code streamExecutionFences ->
   * sessionEpochLifecycleLock[bucketId].readLock() -> streamStageLock}: serializes handler
   * execution against both later versions on the same stream, reconnect/restart recovery, AND
   * concurrent {@link #advanceSessionEpoch(int)} (which requires
   * {@code sessionEpochLifecycleLock[bucketId].writeLock()}), drains any earlier unapplied
   * {@code PENDING} intents in ascending {@link EventDeliveryId} order, and explicitly rechecks
   * BOTH {@link #isStaleSessionEpoch(int, long)} AND
   * {@link #isAppliedOrRetiredLocked(String, int, String, long, EventDeliveryId)} before invoking
   * {@code effectHandler}.
   */
  private boolean executeStagedPhase2(ContinuousVectorEvent event, EventDeliveryId id,
      long sessionEpoch) {
    String subId = event.getSubscriptionId();
    int bucketId = event.getBucketId();
    String memberId = event.getMemberId();
    long ver = event.getRegionVersion();
    Object streamLock = getStreamStageLock(bucketId, memberId);

    BiConsumer<ContinuousVectorEvent, EventDeliveryId> preFenceHook =
        this.beforeExecutionFenceHookForTest;
    if (preFenceHook != null) {
      preFenceHook.accept(event, id);
    }
    boolean appliedNow;
    boolean committedMayHaveAdvanced = false;
    ReentrantLock execFence = getStreamExecutionFence(subId, bucketId, memberId);
    execFence.lock();
    try {
      ReentrantReadWriteLock.ReadLock epochReadLock =
          getSessionEpochLifecycleLock(bucketId).readLock();
      epochReadLock.lock();
      try {
        // Enforce strictly ascending per-stream handler execution order inside
        // (streamExecutionFences, sessionEpochLifecycleLock.readLock()): drain any earlier
        // unapplied PENDING intents (< ver) in ascending EventDeliveryId order BEFORE executing
        // this intent so a racing staged v+1 can never invoke effectHandler ahead of pending v.
        if (!drainPendingBeforeLocked(streamLock, subId, bucketId, memberId, ver, sessionEpoch)) {
          return false;
        }
        synchronized (streamLock) {
          if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
            staleSessionEventsRejectedCount.incrementAndGet();
            return false;
          }
          if (isAppliedOrRetiredLocked(subId, bucketId, memberId, ver, id)) {
            deduplicatedEffectsCount.incrementAndGet();
            if (ver <= store.getCommittedWatermark(subId, bucketId, memberId)
                || store.isEffectApplied(id)) {
              store.markPendingCompleted(id);
              long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
              if (lowestPending > ver) {
                long updated =
                    advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId, ver);
                gate.restoreHighWaterVersion(subId, bucketId, memberId, updated);
                committedMayHaveAdvanced = true;
              }
            }
            return false;
          }
          inFlightExecutions.add(id);
        }

        try {
          BiConsumer<ContinuousVectorEvent, EventDeliveryId> postCheckHook =
              this.afterPhase2EpochCheckHookForTest;
          if (postCheckHook != null) {
            postCheckHook.accept(event, id);
          }
          if (crashHook != null) {
            crashHook.onBoundary(CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT, event, id);
          }

          appliedNow = executeIdempotentlyLocked(event, id);

          // Phase-2 durability boundary: force APPLIED ledger record strictly BEFORE Window B /
          // PENDING retirement / committed watermark advancement.
          store.forceAppliedAndWatermarkDurability();

          // Window B: crash-hook point right after effect+ledger force, BEFORE committed watermark
          if (crashHook != null) {
            crashHook.onBoundary(CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT, event, id);
          }
        } finally {
          inFlightExecutions.remove(id);
        }

        synchronized (streamLock) {
          store.markPendingCompleted(id);
          long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
          if (lowestPending > ver) {
            long committed =
                advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId, ver);
            gate.tryAccept(event);
            if (committed > ver) {
              gate.restoreHighWaterVersion(subId, bucketId, memberId, committed);
            }
            committedMayHaveAdvanced = true;
          }
        }
      } finally {
        epochReadLock.unlock();
      }
    } finally {
      execFence.unlock();
      if (committedMayHaveAdvanced) {
        emitSafeClientWatermarkAckIfAdvanced(bucketId, memberId);
      }
    }
    return appliedNow;
  }

  /**
   * Batched Phase-2 execution helper: executes {@code effectHandler} and appends {@code APPLIED}
   * under {@code (execFence, sessionEpochLifecycleLock.readLock())}, deferring the single batched
   * {@link DurableDeliveryStore#forceAppliedAndWatermarkDurability()} and {@code PENDING}
   * retirement to {@link #flushExecutedMatchRun(List)} across all distinct-stream matches in the
   * frame.
   */
  private ExecutedMatch executeStagedPhase2BeforeForce(ContinuousVectorEvent event,
      EventDeliveryId id, long sessionEpoch) {
    String subId = event.getSubscriptionId();
    int bucketId = event.getBucketId();
    String memberId = event.getMemberId();
    long ver = event.getRegionVersion();
    Object streamLock = getStreamStageLock(bucketId, memberId);

    BiConsumer<ContinuousVectorEvent, EventDeliveryId> preFenceHook =
        this.beforeExecutionFenceHookForTest;
    if (preFenceHook != null) {
      preFenceHook.accept(event, id);
    }
    ReentrantLock execFence = getStreamExecutionFence(subId, bucketId, memberId);
    execFence.lock();
    try {
      ReentrantReadWriteLock.ReadLock epochReadLock =
          getSessionEpochLifecycleLock(bucketId).readLock();
      epochReadLock.lock();
      try {
        if (!drainPendingBeforeLocked(streamLock, subId, bucketId, memberId, ver, sessionEpoch)) {
          return null;
        }
        synchronized (streamLock) {
          if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
            staleSessionEventsRejectedCount.incrementAndGet();
            return null;
          }
          if (isAppliedOrRetiredLocked(subId, bucketId, memberId, ver, id)) {
            deduplicatedEffectsCount.incrementAndGet();
            if (ver <= store.getCommittedWatermark(subId, bucketId, memberId)
                || store.isEffectApplied(id)) {
              store.markPendingCompleted(id);
              long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
              if (lowestPending > ver) {
                long updated =
                    advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId, ver);
                gate.restoreHighWaterVersion(subId, bucketId, memberId, updated);
              }
            }
            return null;
          }
          inFlightExecutions.add(id);
        }

        boolean appliedNow;
        try {
          BiConsumer<ContinuousVectorEvent, EventDeliveryId> postCheckHook =
              this.afterPhase2EpochCheckHookForTest;
          if (postCheckHook != null) {
            postCheckHook.accept(event, id);
          }
          if (crashHook != null) {
            crashHook.onBoundary(CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT, event, id);
          }

          appliedNow = executeIdempotentlyLocked(event, id);
        } finally {
          inFlightExecutions.remove(id);
        }
        return new ExecutedMatch(event, id, appliedNow);
      } finally {
        epochReadLock.unlock();
      }
    } finally {
      execFence.unlock();
    }
  }

  private boolean isAppliedOrRetiredLocked(String subId, int bucketId, String memberId, long ver,
      EventDeliveryId id) {
    long committed = store.getCommittedWatermark(subId, bucketId, memberId);
    return ver <= committed || store.isEffectApplied(id) || !store.isPendingIntent(id);
  }

  /**
   * Executes and retires every earlier durable {@code PENDING} intent
   * ({@code pendingVersion < targetVersion}) on {@code (subId, bucketId, memberId)} in strictly
   * ascending {@link EventDeliveryId} order while holding the stream's execution fence and
   * {@code sessionEpochLifecycleLock[bucketId].readLock()}, ensuring handler invocations never
   * occur out of version order when a later staged intent acquires {@code execFence} ahead of an
   * earlier pending intent.
   *
   * @return {@code true} if the current {@code sessionEpoch} remains active and the caller may
   *         proceed to execute {@code targetVersion}; {@code false} if the session became stale.
   */
  private boolean drainPendingBeforeLocked(Object streamLock, String subId, int bucketId,
      String memberId, long targetVersion, long sessionEpoch) {
    List<ContinuousVectorEvent> earlierPending = null;
    synchronized (streamLock) {
      if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
        staleSessionEventsRejectedCount.incrementAndGet();
        return false;
      }
      long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
      if (lowestPending >= targetVersion) {
        return true;
      }
      for (ContinuousVectorEvent pendingEv : store.getPendingIntentsOrdered()) {
        if (pendingEv.getBucketId() == bucketId
            && subId.equals(pendingEv.getSubscriptionId())
            && memberId.equals(pendingEv.getMemberId())
            && pendingEv.getRegionVersion() < targetVersion) {
          if (earlierPending == null) {
            earlierPending = new ArrayList<>(4);
          }
          earlierPending.add(pendingEv);
        }
      }
    }
    if (earlierPending == null) {
      return true;
    }
    for (ContinuousVectorEvent prevEv : earlierPending) {
      EventDeliveryId prevId = EventDeliveryId.fromEvent(prevEv);
      long prevVer = prevEv.getRegionVersion();
      synchronized (streamLock) {
        if (isStaleSessionEpoch(bucketId, sessionEpoch)) {
          staleSessionEventsRejectedCount.incrementAndGet();
          return false;
        }
        long committed = store.getCommittedWatermark(subId, bucketId, memberId);
        if (prevVer <= committed || store.isEffectApplied(prevId)) {
          deduplicatedEffectsCount.incrementAndGet();
          store.markPendingCompleted(prevId);
          long lp = store.getLowestPendingVersion(subId, bucketId, memberId);
          if (lp > prevVer) {
            long updated =
                advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId, prevVer);
            gate.restoreHighWaterVersion(subId, bucketId, memberId, updated);
          }
          continue;
        }
        if (!store.isPendingIntent(prevId)) {
          continue;
        }
        inFlightExecutions.add(prevId);
      }
      try {
        if (crashHook != null) {
          crashHook.onBoundary(CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT, prevEv, prevId);
        }
        executeIdempotentlyLocked(prevEv, prevId);
        store.forceAppliedAndWatermarkDurability();
        if (crashHook != null) {
          crashHook.onBoundary(CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT, prevEv, prevId);
        }
      } finally {
        inFlightExecutions.remove(prevId);
      }
      synchronized (streamLock) {
        store.markPendingCompleted(prevId);
        long lp = store.getLowestPendingVersion(subId, bucketId, memberId);
        if (lp > prevVer) {
          long prevCommitted = store.getCommittedWatermark(subId, bucketId, memberId);
          long committed =
              advanceContiguousCommittedWatermarkLocked(subId, bucketId, memberId, prevVer);
          gate.tryAccept(prevEv);
          if (committed > prevCommitted && committed > prevVer) {
            gate.restoreHighWaterVersion(subId, bucketId, memberId, committed);
          }
        }
      }
    }
    return true;
  }

  /**
   * Executes client crash recovery on restart or ordinary reconnect: acquires per-stream
   * execution/recovery fences so no in-flight handler can overlap recovery, drains every
   * uncompleted durable pending intent in ascending {@link EventDeliveryId} order, advances
   * committed watermarks, and restores {@link RvvClientGate}'s in-memory state.
   *
   * @return number of durable pending intents recovered and closed.
   */
  public int recover() {
    assertNotReentrantFromEffectHandler();
    Set<String> recoveredStreams = new HashSet<>();
    int totalRecovered = 0;
    while (true) {
      Set<String> fenceKeys = new HashSet<>(streamExecutionFences.keySet());
      for (ContinuousVectorEvent ev : store.getPendingIntentsOrdered()) {
        fenceKeys.add(streamFenceKey(ev.getSubscriptionId(), ev.getBucketId(), ev.getMemberId()));
      }
      for (EventDeliveryId key : store.getCommittedWatermarkSnapshot().keySet()) {
        fenceKeys.add(
            streamFenceKey(key.getSubscriptionId(), key.getBucketId(), key.getMemberId()));
      }
      boolean[] needsRetryForNewFenceKey = new boolean[] {false};
      List<ReentrantLock> acquired = acquireSortedExecutionFences(fenceKeys);
      try {
        totalRecovered += recoverUnderFencesLocked(null, fenceKeys, recoveredStreams,
            needsRetryForNewFenceKey);
      } finally {
        releaseExecutionFences(acquired);
      }
      if (!needsRetryForNewFenceKey[0]) {
        break;
      }
    }
    for (String stream : recoveredStreams) {
      int sep = stream.indexOf('|');
      emitSafeClientWatermarkAckIfAdvanced(Integer.parseInt(stream.substring(0, sep)),
          stream.substring(sep + 1));
    }
    return totalRecovered;
  }

  private int recoverUnderFencesLocked(Integer bucketFilter, Set<String> heldFenceKeys,
      Set<String> recoveredStreamsOut, boolean[] missingFenceKeyOut) {
    List<ContinuousVectorEvent> pending = store.getPendingIntentsOrdered();
    int recovered = 0;
    for (ContinuousVectorEvent event : pending) {
      if (bucketFilter != null && event.getBucketId() != bucketFilter) {
        continue;
      }
      String fenceKey =
          streamFenceKey(event.getSubscriptionId(), event.getBucketId(), event.getMemberId());
      if (!heldFenceKeys.contains(fenceKey)) {
        // Strict global L2 lock order: NEVER acquire an un-held L2 fence while holding higher-keyed
        // L2 fences; defer to the outer sorted re-acquisition loop so lock order is never inverted.
        if (missingFenceKeyOut != null) {
          missingFenceKeyOut[0] = true;
        }
        continue;
      }
      EventDeliveryId id = EventDeliveryId.fromEvent(event);
      if (!store.isPendingIntent(id)) {
        continue;
      }
      executeIdempotentlyLocked(event, id);
      synchronized (getStreamStageLock(event.getBucketId(), event.getMemberId())) {
        store.markPendingCompleted(id);
        long committed = advanceContiguousCommittedWatermarkLocked(event.getSubscriptionId(),
            event.getBucketId(), event.getMemberId(), event.getRegionVersion());
        gate.restoreHighWaterVersion(event.getSubscriptionId(), event.getBucketId(),
            event.getMemberId(), committed);
        if (recoveredStreamsOut != null) {
          recoveredStreamsOut.add(event.getBucketId() + "|" + event.getMemberId());
        }
        recovered++;
      }
    }
    if (recovered > 0) {
      recoveredPendingCount.addAndGet(recovered);
      store.forceAppliedAndWatermarkDurability();
    }

    // Also restore committed watermarks for streams with no remaining pending intents (including
    // 0%-match subscribers updated via heartbeats) so gate.getSafeHighWaterByMember stays exact.
    boolean extraWatermarkAdvanced = false;
    for (Map.Entry<EventDeliveryId, Long> entry : store.getCommittedWatermarkSnapshot()
        .entrySet()) {
      EventDeliveryId key = entry.getKey();
      if (bucketFilter != null && key.getBucketId() != bucketFilter) {
        continue;
      }
      synchronized (getStreamStageLock(key.getBucketId(), key.getMemberId())) {
        long prevCommitted = store.getCommittedWatermark(key.getSubscriptionId(), key.getBucketId(),
            key.getMemberId());
        long committed = advanceContiguousCommittedWatermarkLocked(key.getSubscriptionId(),
            key.getBucketId(), key.getMemberId(), entry.getValue());
        if (committed > prevCommitted) {
          extraWatermarkAdvanced = true;
        }
        gate.restoreHighWaterVersion(key.getSubscriptionId(), key.getBucketId(),
            key.getMemberId(), committed);
        if (recoveredStreamsOut != null && committed > 0L) {
          recoveredStreamsOut.add(key.getBucketId() + "|" + key.getMemberId());
        }
      }
    }
    if (extraWatermarkAdvanced) {
      store.forceAppliedAndWatermarkDurability();
    }
    return recovered;
  }

  /**
   * Advances {@code committedWatermark[subId, bucketId, memberId]} enforcing the exact Theorem 3
   * client watermark invariant:
   * {@code V_client = min(max(completedVersion, highestReceivedCoveringWatermark),
   * lowestPendingVersion - 1)} (or {@code max(completedVersion, highestReceivedCoveringWatermark)}
   * when {@code pendingSet} is empty), extended monotonically through any already-applied
   * contiguous effects strictly below {@code lowestPendingVersion}. Consequently, retiring any
   * {@code PENDING} intent immediately advances {@code V_client} through any previously deferred
   * covering heartbeat without waiting for any further server frame.
   */
  private long advanceContiguousCommittedWatermarkLocked(String subId, int bucketId,
      String memberId, long completedVersion) {
    long prevCommitted = store.getCommittedWatermark(subId, bucketId, memberId);
    long lowestPending = store.getLowestPendingVersion(subId, bucketId, memberId);
    long covering = store.getCoveringWatermark(bucketId, memberId);
    long target = Math.max(Math.max(prevCommitted, completedVersion), covering);
    long safe = (lowestPending == Long.MAX_VALUE) ? target : Math.min(target, lowestPending - 1L);
    safe = Math.max(prevCommitted, safe);
    while (safe + 1L < lowestPending
        && store.isEffectApplied(new EventDeliveryId(subId, bucketId, memberId, safe + 1L))) {
      safe++;
    }
    if (safe > prevCommitted) {
      store.persistCommittedWatermark(subId, bucketId, memberId, safe);
    }
    return safe;
  }

  private boolean executeIdempotentlyLocked(ContinuousVectorEvent event, EventDeliveryId id) {
    if (!store.isEffectApplied(id)) {
      int prevDepth = effectHandlerReentrancyDepth.get();
      effectHandlerReentrancyDepth.set(prevDepth + 1);
      try {
        effectHandler.apply(event, id);
      } finally {
        if (prevDepth == 0) {
          effectHandlerReentrancyDepth.remove();
        } else {
          effectHandlerReentrancyDepth.set(prevDepth);
        }
      }
      if (store.markEffectAppliedIfAbsent(id)) {
        effectsExecutedCount.incrementAndGet();
        return true;
      }
    }
    deduplicatedEffectsCount.incrementAndGet();
    return false;
  }

  /**
   * Prepares an ordinary client reconnect (without process restart) by first advancing the
   * monotonic {@code sessionEpoch} for {@code bucketId} (fencing out any delayed covering heartbeat
   * or unadmitted match from the disconnected session), then fencing every in-flight handler on
   * {@code bucketId}, draining every unfinished durable {@code PENDING} intent whose effect has not
   * yet retired, committing watermarks, and returning the safe {@code V_client} high-water map by
   * member for {@code bucketId} while fenced.
   */
  public Map<String, Long> prepareForReconnect(int bucketId) {
    assertNotReentrantFromEffectHandler();
    advanceSessionEpoch(bucketId);
    Set<String> recoveredStreams = new HashSet<>();
    Map<String, Long> result;
    String bucketToken = "|" + bucketId + "|";
    while (true) {
      Set<String> fenceKeys = new HashSet<>();
      for (String existingKey : streamExecutionFences.keySet()) {
        if (existingKey.contains(bucketToken)) {
          fenceKeys.add(existingKey);
        }
      }
      for (ContinuousVectorEvent ev : store.getPendingIntentsOrdered()) {
        if (ev.getBucketId() == bucketId) {
          fenceKeys.add(
              streamFenceKey(ev.getSubscriptionId(), ev.getBucketId(), ev.getMemberId()));
        }
      }
      for (EventDeliveryId key : store.getCommittedWatermarkSnapshot().keySet()) {
        if (key.getBucketId() == bucketId) {
          fenceKeys.add(
              streamFenceKey(key.getSubscriptionId(), key.getBucketId(), key.getMemberId()));
        }
      }
      boolean[] needsRetryForNewFenceKey = new boolean[] {false};
      List<ReentrantLock> acquired = acquireSortedExecutionFences(fenceKeys);
      try {
        recoverUnderFencesLocked(bucketId, fenceKeys, recoveredStreams, needsRetryForNewFenceKey);
        result = getCommittedHighWaterByMember(bucketId);
      } finally {
        releaseExecutionFences(acquired);
      }
      if (!needsRetryForNewFenceKey[0]) {
        break;
      }
    }
    for (String stream : recoveredStreams) {
      int sep = stream.indexOf('|');
      emitSafeClientWatermarkAckIfAdvanced(Integer.parseInt(stream.substring(0, sep)),
          stream.substring(sep + 1));
    }
    return result;
  }

  /**
   * Executes client-side pending intent retirement via {@link #prepareForReconnect(int)} before
   * issuing server-side reconnect replay for {@code bucketId}, ensuring notifications already
   * staged in durable {@code PENDING} WAL prior to connection loss are never re-delivered twice.
   */
  public List<ContinuousVectorEvent> reconnectAndReplay(ContinuousVectorQueryService service,
      int bucketId) {
    return reconnectAndReplay(service, bucketId, null, null);
  }

  public List<ContinuousVectorEvent> reconnectAndReplay(ContinuousVectorQueryService service,
      int bucketId, ContinuousVectorEventSink targetSink, Runnable onReplayedUnderLock) {
    Objects.requireNonNull(service, "service must not be null");
    Map<String, Long> clientHw = prepareForReconnect(bucketId);
    return service.replayUncheckpointedForReconnect(bucketId, clientHw, targetSink,
        onReplayedUnderLock);
  }

  /**
   * Executes client-side pending intent retirement via {@link #prepareForReconnect(int)}, then
   * atomically validates {@code V_client >= V_floor}, enrolls {@code subscriberId} in
   * {@code S_healthy}, and replays {@code (V_client, V_S]} under server locks.
   */
  public List<ContinuousVectorEvent> admitAndReconnectReplay(ContinuousVectorQueryService service,
      String subscriberId, int bucketId, ContinuousVectorEventSink targetSink,
      Runnable onReplayedUnderLock) {
    Objects.requireNonNull(service, "service must not be null");
    Map<String, Long> clientHw = prepareForReconnect(bucketId);
    return service.admitAndReplayForReconnect(subscriberId, bucketId, clientHw, targetSink,
        onReplayedUnderLock);
  }

  /**
   * Returns safe committed high-water marks keyed by {@code memberId} for passing to
   * {@link RvvMonotonicVectorDispatcher#replayUncheckpointedForReconnect} after recovery.
   */
  public Map<String, Long> getCommittedHighWaterByMember(int bucketId) {
    return store.getCommittedHighWaterByMember(bucketId, gate.getActiveSubscriptionIds());
  }

  public RvvClientGate getGate() {
    return gate;
  }

  public DurableDeliveryStore getStore() {
    return store;
  }

  public long getEffectsExecutedCount() {
    return effectsExecutedCount.get();
  }

  public long getDeduplicatedEffectsCount() {
    return deduplicatedEffectsCount.get();
  }

  public long getRecoveredPendingCount() {
    return recoveredPendingCount.get();
  }

  public long getDurableAdmissionsCount() {
    return durableAdmissionsCount.get();
  }

  public long getStaleSessionEventsRejectedCount() {
    return staleSessionEventsRejectedCount.get();
  }
}
