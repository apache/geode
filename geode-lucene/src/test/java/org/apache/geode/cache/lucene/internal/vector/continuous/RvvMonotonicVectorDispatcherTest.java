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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.cache.partition.PartitionListener;
import org.apache.geode.test.junit.categories.LuceneTest;

@Category({LuceneTest.class})
public class RvvMonotonicVectorDispatcherTest {

  @Test
  public void theorem3FailoverReplayDeliversExactlyOnceInStrictMonotonicOrder() {
    float[] subVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] matchingVec = new float[] {0.98f, 0.20f, 0.0f, 0.0f};
    float[] nonMatchingVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};

    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService secondary = new ContinuousVectorQueryService(4);
    primary.registerSubscription("sub-alpha", subVec, 0.90f);
    secondary.registerSubscription("sub-alpha", subVec, 0.90f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    clientGate.addListener(accepted::add);

    // Primary delivers events for v <= 12; v = 13..20 are dropped mid-flight due to crash
    primary.addEventSink(event -> {
      if (event.getRegionVersion() <= 12L) {
        clientGate.tryAccept(event);
      }
    });
    secondary.addEventSink(clientGate::tryAccept);

    int bucketId = 5;
    String primaryMember = "server1(id:1)";
    Set<String> expectedMatchingKeys = new HashSet<>();

    for (long v = 1L; v <= 20L; v++) {
      boolean shouldMatch = (v % 2L == 1L); // odd versions match: 1,3,5,7,9,11,13,15,17,19
      float[] vec = shouldMatch ? matchingVec : nonMatchingVec;
      String key = "doc-" + v;
      if (shouldMatch) {
        expectedMatchingKeys.add(key);
      }
      primary.onBucketMutation(bucketId, primaryMember, v, key, vec, true);
      secondary.onBucketMutation(bucketId, primaryMember, v, key, vec, false);
    }

    // Client received v = 1, 3, 5, 7, 9, 11 (V_client = 11); checkpoint lags at V_ckpt = 6 <= 11
    assertThat(clientGate.getHighWaterVersion("sub-alpha", bucketId, primaryMember)).isEqualTo(11L);
    assertThat(accepted).hasSize(6);
    secondary.acknowledgeCheckpoint(bucketId, primaryMember, 6L);

    // Primary crashes! Secondary promotes to primary and replays tail > V_ckpt (v = 7..20)
    List<ContinuousVectorEvent> replayed = secondary.onPrimaryPromotion(bucketId);
    assertThat(replayed).isNotEmpty();
    assertThat(replayed).allMatch(ContinuousVectorEvent::isReplayed);

    // Post-failover writes arrive on newly promoted primary (distinct memberId = server2)
    String promotedMember = "server2(id:2)";
    for (long v = 1L; v <= 6L; v++) {
      String key = "post-failover-" + v;
      expectedMatchingKeys.add(key);
      secondary.onBucketMutation(bucketId, promotedMember, v, key, matchingVec, true);
    }

    // Verify Theorem 3 guarantees:
    // 1. Zero missed notifications
    Set<Object> deliveredKeys = new HashSet<>();
    for (ContinuousVectorEvent e : accepted) {
      deliveredKeys.add(e.getKey());
    }
    assertThat(deliveredKeys).containsExactlyInAnyOrderElementsOf(expectedMatchingKeys);

    // 2. Zero duplicate accepted deliveries (replayed v=7,9,11 were deterministically dropped)
    assertThat(accepted).hasSize(expectedMatchingKeys.size());
    assertThat(clientGate.getDiscardedCount()).isEqualTo(3L);

    // 3. Strict per-(subscriptionId, bucketId, memberId) monotonicity
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
  }

  @Test
  public void clientGateEnforcesStrictMonotonicityUnderOutOfOrderAndMultiSubscriptionStreams() {
    RvvClientGate gate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    gate.addListener(accepted::add);

    String[] subs = new String[] {"sub-1", "sub-2", "sub-3"};
    String[] members = new String[] {"m1", "m2"};

    // Create monotonic baseline events plus duplicates and out-of-order replays
    List<ContinuousVectorEvent> rawStream = new ArrayList<>();
    for (int bucket = 0; bucket < 3; bucket++) {
      for (String member : members) {
        for (long v = 1L; v <= 10L; v++) {
          for (String sub : subs) {
            rawStream.add(new ContinuousVectorEvent(sub, "k-" + bucket + "-" + member + "-" + v,
                0.95f, bucket, member, v, 1, 1000L + v, false));
          }
        }
      }
    }

    // Inject duplicate replayed copies and out-of-order stale versions
    List<ContinuousVectorEvent> noisyStream = new ArrayList<>(rawStream);
    Random rng = new Random(1234L);
    for (int i = 0; i < 60; i++) {
      ContinuousVectorEvent sample = rawStream.get(rng.nextInt(rawStream.size()));
      noisyStream.add(new ContinuousVectorEvent(sample.getSubscriptionId(), sample.getKey(),
          sample.getSimilarityScore(), sample.getBucketId(), sample.getMemberId(),
          sample.getRegionVersion(), sample.getEntryVersion(), sample.getTimestamp(), true));
    }

    // Feed ascending base interleaved with duplicates, then shuffled replay wave
    for (ContinuousVectorEvent event : rawStream) {
      assertThat(gate.tryAccept(event)).isTrue();
    }
    Collections.shuffle(noisyStream, rng);
    for (ContinuousVectorEvent replay : noisyStream) {
      // Every replayed or stale event must be deterministically rejected
      assertThat(gate.tryAccept(replay)).isFalse();
    }

    assertThat(accepted).hasSize(rawStream.size());
    assertThat(gate.getAcceptedCount()).isEqualTo(rawStream.size());
    assertThat(gate.getDiscardedCount()).isEqualTo(noisyStream.size());
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();

    // Verify safe checkpoint reflects min across all subscriptions for each (bucket, member)
    for (int bucket = 0; bucket < 3; bucket++) {
      for (String member : members) {
        assertThat(gate.getSafeCheckpointVersion(bucket, member)).isEqualTo(10L);
      }
    }
  }

  @Test
  public void checkpointCompactionEvictsAcknowledgedTailAndIgnoresRegressiveAcks() {
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.registerSubscription("sub-1", new float[] {1, 0, 0, 0}, 0.5f);

    int bucketId = 2;
    String member = "member-A";
    for (long v = 1L; v <= 10L; v++) {
      service.onBucketMutation(bucketId, member, v, "k-" + v, new float[] {1, 0, 0, 0}, false);
    }
    assertThat(service.getDispatcher().getTailSize(bucketId)).isEqualTo(10);

    // Advance checkpoint to 6 -> evicts v = 1..6, retains v = 7..10
    service.acknowledgeCheckpoint(bucketId, member, 6L);
    assertThat(service.getDispatcher().getCheckpointVersion(bucketId, member)).isEqualTo(6L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isEqualTo(4);

    // Regressive checkpoint ack (4 < 6) must be ignored
    service.acknowledgeCheckpoint(bucketId, member, 4L);
    assertThat(service.getDispatcher().getCheckpointVersion(bucketId, member)).isEqualTo(6L);

    // Promotion replays strictly v = 7, 8, 9, 10
    List<ContinuousVectorEvent> replayed = service.onPrimaryPromotion(bucketId);
    assertThat(replayed).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(7L, 8L, 9L, 10L);
  }

  @Test
  public void continuousVectorQueryServiceFacadeTracksLifecycleAndTelemetry() {
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(8);
    List<ContinuousVectorEvent> sinkEvents = new ArrayList<>();
    service.addEventSink(sinkEvents::add);

    float[] q = new float[] {1, 0, 0, 0, 0, 0, 0, 0};
    service.registerSubscription("sub-facade", q, 0.9f);
    assertThat(service.getActiveSubscriptionCount()).isEqualTo(1);

    List<ContinuousVectorEvent> emitted =
        service.onBucketMutation(0, "srv1", 1L, "k1", q, true);
    assertThat(emitted).hasSize(1);
    assertThat(sinkEvents).hasSize(1);
    assertThat(service.getTelemetry().getTotalRoutedVectors()).isEqualTo(1L);
    assertThat(service.getDispatcher().getTotalEventsDispatched()).isEqualTo(1L);

    assertThat(service.unregisterSubscription("sub-facade")).isTrue();
    assertThat(service.getActiveSubscriptionCount()).isZero();
    assertThat(service.onBucketMutation(0, "srv1", 2L, "k2", q, true)).isEmpty();
  }

  @Test
  public void asyncReplayExecutorPromotionGatesLiveWritesUntilTailReplayCompletes() {
    float[] vec = new float[] {1, 0, 0, 0};
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.registerSubscription("sub-async", vec, 0.9f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    clientGate.addListener(accepted::add);
    service.addEventSink(clientGate::tryAccept);

    int bucketId = 7;
    String memberId = "member-promote";

    // Pre-failover: v=1,2 delivered to client; v=3,4,5 replicated to secondary tail only
    for (long v = 1L; v <= 5L; v++) {
      boolean alreadyDelivered = (v <= 2L);
      service.onBucketMutation(bucketId, memberId, v, "doc-" + v, vec, false);
      if (alreadyDelivered) {
        clientGate.tryAccept(new ContinuousVectorEvent("sub-async", "doc-" + v, 1.0f, bucketId,
            memberId, v, 1, 100L + v, false));
      }
    }
    service.acknowledgeCheckpoint(bucketId, memberId, 2L);
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(1L, 2L);

    // Deterministic manual queued Executor simulating delayed async promotion replay
    Queue<Runnable> queuedReplayTasks = new ArrayDeque<>();
    Executor manualExecutor = queuedReplayTasks::add;
    PartitionListener partitionListener =
        service.createPartitionListener(val -> (float[]) val, manualExecutor);

    // Trigger afterPrimary(bucketId) -> opens promotion barrier and queues async replay
    partitionListener.afterPrimary(bucketId);
    assertThat(queuedReplayTasks).hasSize(1);

    // Live writes v=6, v=7 arrive on the newly promoted primary BEFORE async replay runs!
    List<ContinuousVectorEvent> live6 =
        service.onBucketMutation(bucketId, memberId, 6L, "doc-6", vec, true);
    List<ContinuousVectorEvent> live7 =
        service.onBucketMutation(bucketId, memberId, 7L, "doc-7", vec, true);
    assertThat(live6).isEmpty();
    assertThat(live7).isEmpty();
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(1L, 2L);

    // Drain the queued replay task -> replays v=3,4,5 first, then drains buffered live v=6,7
    queuedReplayTasks.poll().run();

    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L);
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
    assertThat(clientGate.getDiscardedCount()).isZero();

    // Verify RejectedExecutionException cleanly releases the barrier instead of wedging bucketId
    PartitionListener rejectingListener = service.createPartitionListener(val -> (float[]) val,
        task -> {
          throw new RejectedExecutionException("shutting down");
        });
    rejectingListener.afterPrimary(bucketId);
    List<ContinuousVectorEvent> afterReject =
        service.onBucketMutation(bucketId, memberId, 8L, "doc-8", vec, true);
    assertThat(afterReject).hasSize(1);
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
  }

  @Test
  public void unregisteringSubscriptionRemovesClientGateStateAndAllowsTailCompaction() {
    float[] vec = new float[] {1, 0, 0, 0};
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    RvvClientGate clientGate = new RvvClientGate();
    service.attachClientGate(clientGate);
    service.addEventSink(clientGate::tryAccept);

    service.registerSubscription("sub-1", vec, 0.9f);
    service.registerSubscription("sub-2", vec, 0.9f);

    int bucketId = 3;
    String memberId = "member-compact";

    for (long v = 1L; v <= 5L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "doc-" + v, vec, true);
    }
    assertThat(clientGate.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(5L);
    assertThat(clientGate.getHighWaterVersion("sub-2", bucketId, memberId)).isEqualTo(5L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(5L);

    // Unregister sub-1 -> must purge sub-1 from clientGate so it does not pin V_ckpt at 5
    assertThat(service.unregisterSubscription("sub-1")).isTrue();
    assertThat(clientGate.getHighWaterVersion("sub-1", bucketId, memberId)).isZero();

    for (long v = 6L; v <= 10L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "doc-" + v, vec, true);
    }
    assertThat(clientGate.getHighWaterVersion("sub-2", bucketId, memberId)).isEqualTo(10L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(10L);

    // Compact dispatcher tail using safe checkpoint -> reclaims all sub-1 and sub-2 tail entries
    service.compactUpTo(bucketId, memberId,
        clientGate.getSafeCheckpointVersion(bucketId, memberId));
    assertThat(service.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(10L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isZero();
  }

  @Test
  public void concurrentTryAcceptOnSameStreamSerializesListenerDeliveryStrictlyMonotonically()
      throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      for (int round = 0; round < 200; round++) {
        RvvClientGate gate = new RvvClientGate();
        List<ContinuousVectorEvent> received = new CopyOnWriteArrayList<>();
        gate.addListener(event -> {
          if (event.getRegionVersion() == 5L) {
            // Widen concurrency window to expose unsynchronized listener races
            Thread.yield();
          }
          received.add(event);
        });

        ContinuousVectorEvent v5 = new ContinuousVectorEvent("sub-race", "k5", 0.99f, 1, "m1", 5L,
            1, 1005L, false);
        ContinuousVectorEvent v6 = new ContinuousVectorEvent("sub-race", "k6", 0.99f, 1, "m1", 6L,
            1, 1006L, false);

        CyclicBarrier barrier = new CyclicBarrier(2);
        Future<Boolean> f1 = pool.submit(() -> {
          barrier.await(5, TimeUnit.SECONDS);
          return gate.tryAccept(v5);
        });
        Future<Boolean> f2 = pool.submit(() -> {
          barrier.await(5, TimeUnit.SECONDS);
          return gate.tryAccept(v6);
        });

        boolean a5 = f1.get(5, TimeUnit.SECONDS);
        boolean a6 = f2.get(5, TimeUnit.SECONDS);

        assertThat(a6).isTrue();
        assertThat(RvvClientGate.verifyStrictMonotonicity(received))
            .as("Round %d produced out-of-order concurrent callback delivery", round)
            .isEmpty();
        if (a5) {
          assertThat(received).extracting(ContinuousVectorEvent::getRegionVersion)
              .containsExactly(5L, 6L);
        } else {
          assertThat(received).extracting(ContinuousVectorEvent::getRegionVersion)
              .containsExactly(6L);
        }
      }
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void tailBufferOverflowEmitsCounterResyncSignalAndOverflowCallback() {
    ChordalVoronoiRouter router = new ChordalVoronoiRouter(4);
    router.addSubscription(new VectorSubscription("sub-ovf", new float[] {1, 0, 0, 0}, 0.8f));
    RvvMonotonicVectorDispatcher dispatcher = new RvvMonotonicVectorDispatcher(router, 4);

    List<Long> evictedVersions = new ArrayList<>();
    dispatcher.addTailOverflowListener((bucketId, memberId, evictedVersion, ckpt, maxTail) -> {
      assertThat(bucketId).isEqualTo(3);
      assertThat(memberId).isEqualTo("srv-overflow");
      assertThat(ckpt).isGreaterThanOrEqualTo(0L);
      assertThat(maxTail).isEqualTo(4);
      evictedVersions.add(evictedVersion);
    });

    for (long v = 1L; v <= 7L; v++) {
      dispatcher.onBucketMutation(3, "srv-overflow", v, 1, "k-" + v, new float[] {1, 0, 0, 0},
          false);
      assertThat(dispatcher.getReplayFloorVersion(3, "srv-overflow"))
          .isLessThanOrEqualTo(dispatcher.getCheckpointVersion(3, "srv-overflow"));
    }

    assertThat(dispatcher.getTailSize(3)).isEqualTo(4);
    assertThat(dispatcher.getTailOverflowCount()).isEqualTo(3L);
    assertThat(evictedVersions).containsExactly(1L, 2L, 3L);
    assertThat(dispatcher.getReplayFloorVersion(3, "srv-overflow")).isEqualTo(3L);
    assertThat(dispatcher.getCheckpointVersion(3, "srv-overflow")).isEqualTo(7L);
    assertThat(dispatcher.isResyncRequired(3, "srv-overflow")).isTrue();
    assertThat(dispatcher.getResyncRequiredStreams())
        .containsExactly(new RvvStreamKey(3, "srv-overflow"));

    dispatcher.clearResyncRequired(3, "srv-overflow");
    assertThat(dispatcher.isResyncRequired(3, "srv-overflow")).isFalse();
  }

  @Test
  public void coalescedBatchAndAsyncPerBucketDispatchPreservesStrictRvvMonotonicityAcrossFailover()
      throws Exception {
    int dim = 4;
    float[] vec = new float[] {1, 0, 0, 0};
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(dim);

    // Register 64 matching subscriptions so each mutation produces a 64-event coalesced batch
    int numSubs = 64;
    for (int m = 0; m < numSubs; m++) {
      service.registerSubscription("batch-sub-" + m, vec, 0.85f);
    }

    ExecutorService asyncDispatchPool = Executors.newFixedThreadPool(4);
    try {
      service.setAsyncDispatchExecutor(asyncDispatchPool);

      RvvClientGate clientGate = new RvvClientGate();
      List<ContinuousVectorEvent> accepted = new CopyOnWriteArrayList<>();
      clientGate.addListener(accepted::add);

      AtomicInteger batchCalls = new AtomicInteger(0);
      AtomicInteger heartbeatBatches = new AtomicInteger(0);
      AtomicInteger singleEventFallbackCalls = new AtomicInteger(0);
      service.addEventSink(new ContinuousVectorEventSink() {
        @Override
        public void onEvent(ContinuousVectorEvent event) {
          singleEventFallbackCalls.incrementAndGet();
          clientGate.tryAccept(event);
        }

        @Override
        public void onEventBatch(List<ContinuousVectorEvent> events) {
          if (events.size() == 1 && events.get(0).isHeartbeat()) {
            heartbeatBatches.incrementAndGet();
            clientGate.tryAcceptBatch(events);
            return;
          }
          batchCalls.incrementAndGet();
          assertThat(events).hasSize(numSubs);
          clientGate.tryAcceptBatch(events);
        }
      });

      int bucketId = 5;
      String memberId = "member-async";

      // 1. Live primary mutations v=1..10 -> each mutation emits 1 coalesced batch of 64 events
      for (long v = 1L; v <= 10L; v++) {
        service.onBucketMutation(bucketId, memberId, v, "doc-" + v, vec, true);
      }
      assertThat(service.awaitPendingDispatches(5_000L)).isTrue();
      assertThat(batchCalls.get()).isEqualTo(10);
      assertThat(singleEventFallbackCalls.get()).isZero();
      assertThat(accepted).hasSize(10 * numSubs);
      assertThat(service.getDispatcher().getTotalBatchesDispatched()).isEqualTo(10L);

      // Advance checkpoint to v=6, simulate secondary recording v=7..15 (uncertain tail)
      service.acknowledgeCheckpoint(bucketId, memberId, 6L);
      for (long v = 11L; v <= 15L; v++) {
        service.onBucketMutation(bucketId, memberId, v, "doc-" + v, vec, false);
      }

      // 2. Primary failover promotion + concurrent live mutations v=16..20 under async dispatch
      service.getDispatcher().beginAsyncPromotion(bucketId);
      for (long v = 16L; v <= 20L; v++) {
        service.onBucketMutation(bucketId, memberId, v, "doc-" + v, vec, true);
      }
      service.getDispatcher().completeAsyncPromotion(bucketId, Collections.emptyList());

      assertThat(service.awaitPendingDispatches(5_000L)).isTrue();

      // Strictly 20 unique versions * 64 subs = 1,280 accepted events; replayed v=7..10 deduped!
      assertThat(accepted).hasSize(20 * numSubs);
      assertThat(heartbeatBatches.get()).isEqualTo(1);
      assertThat(clientGate.getDiscardedCount()).isEqualTo(4L * numSubs);
      assertThat(RvvClientGate.verifyStrictMonotonicity(accepted))
          .as("Async per-bucket coalesced dispatch must preserve strict Theorem 3 RVV monotonicity")
          .isEmpty();
      for (int m = 0; m < numSubs; m++) {
        assertThat(clientGate.getHighWaterVersion("batch-sub-" + m, bucketId, memberId))
            .isEqualTo(20L);
      }
    } finally {
      asyncDispatchPool.shutdownNow();
    }
  }

  @Test
  public void zeroMatchSubscriberAdvancesCheckpointViaHeartbeatsWithoutTailOverflowOrFailoverLoss() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};
    int maxTail = 32;
    int heartbeatInterval = 8;

    ChordalVoronoiRouter primaryRouter = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher primaryDispatcher =
        new RvvMonotonicVectorDispatcher(primaryRouter, maxTail, null, heartbeatInterval);
    ContinuousVectorQueryService primary =
        new ContinuousVectorQueryService(primaryRouter, primaryDispatcher);

    ChordalVoronoiRouter secondaryRouter = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher secondaryDispatcher =
        new RvvMonotonicVectorDispatcher(secondaryRouter, maxTail, null, heartbeatInterval);
    ContinuousVectorQueryService secondary =
        new ContinuousVectorQueryService(secondaryRouter, secondaryDispatcher);

    RvvClientGate clientGate = new RvvClientGate();
    AtomicInteger matchingCallbacks = new AtomicInteger();
    AtomicInteger zeroMatchCallbacks = new AtomicInteger();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    clientGate.addListener(ev -> {
      accepted.add(ev);
      if ("sub-matching".equals(ev.getSubscriptionId())) {
        matchingCallbacks.incrementAndGet();
      } else if ("sub-zero-match".equals(ev.getSubscriptionId())) {
        zeroMatchCallbacks.incrementAndGet();
      }
    });

    primary.attachClientGate(clientGate);
    primary.registerSubscription("sub-matching", matchVec, 0.85f);
    primary.registerSubscription("sub-zero-match", zeroMatchQuery, 0.99f);
    secondary.registerSubscription("sub-matching", matchVec, 0.85f);
    secondary.registerSubscription("sub-zero-match", zeroMatchQuery, 0.99f);

    primary.addEventSink(clientGate::tryAccept);
    secondary.addEventSink(clientGate::tryAccept);

    int bucketId = 2;
    String memberId = "srv-heartbeat";
    int totalLive = 5 * maxTail; // 160 mutations >> maxTail (32)

    for (long v = 1L; v <= totalLive; v++) {
      List<ContinuousVectorEvent> emitted =
          primary.onBucketMutation(bucketId, memberId, v, "k-" + v, matchVec, true);
      secondary.onBucketMutation(bucketId, memberId, v, "k-" + v, matchVec, false);
      // Returned list contains strictly match events (no heartbeats leaking into caller result)
      assertThat(emitted).hasSize(1);
      assertThat(emitted.get(0).isHeartbeat()).isFalse();

      // Advance server checkpoints strictly from safe client checkpoint across ALL active subs
      long safeCkpt = clientGate.getSafeCheckpointVersion(bucketId, memberId);
      if (v < heartbeatInterval) {
        // Before first heartbeat, 0%-match subscriber is at 0 -> safe checkpoint must be 0
        assertThat(safeCkpt).isZero();
      }
      primary.acknowledgeCheckpoint(bucketId, memberId, safeCkpt);
      secondary.acknowledgeCheckpoint(bucketId, memberId, safeCkpt);
    }

    assertThat(primaryDispatcher.getTailOverflowCount()).isZero();
    assertThat(primaryDispatcher.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(secondaryDispatcher.getTailOverflowCount()).isZero();
    assertThat(primaryDispatcher.getTotalHeartbeatsDispatched())
        .isEqualTo(totalLive / heartbeatInterval);
    assertThat(clientGate.getHeartbeatsAcceptedCount())
        .isEqualTo(totalLive / heartbeatInterval);
    assertThat(clientGate.getHighWaterVersion("sub-zero-match", bucketId, memberId))
        .isEqualTo(totalLive);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(totalLive);
    assertThat(primaryDispatcher.getTailSize(bucketId)).isZero();
    assertThat(zeroMatchCallbacks.get()).isZero();
    assertThat(matchingCallbacks.get()).isEqualTo(totalLive);

    // Failover phase: primary crashes after replicating v=161..175 to secondary without delivering
    for (long v = totalLive + 1L; v <= totalLive + 15L; v++) {
      secondary.onBucketMutation(bucketId, memberId, v, "k-" + v, matchVec, false);
    }
    List<ContinuousVectorEvent> replayed = secondary.onPrimaryPromotion(bucketId);
    assertThat(replayed).hasSize(15);
    assertThat(replayed).allMatch(ContinuousVectorEvent::isReplayed);

    // Trailing promotion watermark heartbeat advances even the 0%-match subscriber to v=175!
    assertThat(clientGate.getHighWaterVersion("sub-zero-match", bucketId, memberId))
        .isEqualTo(totalLive + 15L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId))
        .isEqualTo(totalLive + 15L);
    assertThat(zeroMatchCallbacks.get()).isZero();
    assertThat(matchingCallbacks.get()).isEqualTo(totalLive + 15);
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
  }

  @Test
  public void slowReconnectReplaysBothPreCrashAndPostPromotionStreamsWithWatermarksAndConcurrency()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService secondary = new ContinuousVectorQueryService(4);
    primary.setHeartbeatIntervalEvents(4);
    secondary.setHeartbeatIntervalEvents(4);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new CopyOnWriteArrayList<>();
    AtomicInteger zeroMatchCallbacks = new AtomicInteger();
    clientGate.addListener(ev -> {
      accepted.add(ev);
      if ("sub-zero".equals(ev.getSubscriptionId())) {
        zeroMatchCallbacks.incrementAndGet();
      }
    });
    primary.attachClientGate(clientGate);
    primary.registerSubscription("sub-match", matchVec, 0.90f);
    primary.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);
    secondary.registerSubscription("sub-match", matchVec, 0.90f);
    secondary.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    // Phase 1: Pre-crash primary delivers v = 1..12; v = 13..20 are dropped before crash
    ContinuousVectorEventSink primarySink = event -> {
      if (event.getRegionVersion() <= 12L) {
        clientGate.tryAccept(event);
      }
    };
    primary.addEventSink(primarySink);

    int bucketId = 9;
    String memberP = "server1(id:1)";
    String memberS = "server2(id:2)";
    Set<String> expectedKeys = new HashSet<>();

    for (long v = 1L; v <= 20L; v++) {
      boolean isMatch = (v % 2L == 1L); // odd versions match
      float[] vec = isMatch ? matchVec : nonMatchVec;
      String key = "pre-" + v;
      if (isMatch) {
        expectedKeys.add(key);
      }
      primary.onBucketMutation(bucketId, memberP, v, key, vec, true);
      secondary.onBucketMutation(bucketId, memberP, v, key, vec, false);
    }
    // Client saw up to v=12 (periodic heartbeat at 12, match at 11 -> safe high-water is 12)
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(12L);
    secondary.acknowledgeCheckpoint(bucketId, memberP, 4L);

    // Phase 2: Primary crashes & secondary promotes while client is DISCONNECTED (sink detached)
    List<ContinuousVectorEvent> promotionEmitted = secondary.onPrimaryPromotion(bucketId);
    assertThat(promotionEmitted).isNotEmpty();

    // During slow disconnect window, post-promotion m_S writes v = 1..15 arrive while client is
    // still disconnected (events dropped on dead pre-reconnect socket)
    for (long v = 1L; v <= 15L; v++) {
      boolean isMatch = (v % 3L != 0L); // v = 1,2,4,5,7,8,10,11,13,14 match
      float[] vec = isMatch ? matchVec : nonMatchVec;
      String key = "post-disconn-" + v;
      if (isMatch) {
        expectedKeys.add(key);
      }
      secondary.onBucketMutation(bucketId, memberS, v, key, vec, true);
    }

    // Phase 3: Client reconnects while concurrent live m_S writes (16..40) run on another thread
    Set<Integer> liveEnabledBuckets = Collections.synchronizedSet(new HashSet<>());
    ContinuousVectorEventSink reconnectSink = new ContinuousVectorEventSink() {
      @Override
      public void onEvent(ContinuousVectorEvent event) {
        if (event.isReplayed() || liveEnabledBuckets.contains(event.getBucketId())) {
          clientGate.tryAccept(event);
        }
      }
    };
    secondary.addEventSink(reconnectSink);

    Map<String, Long> clientHighWater = clientGate.getSafeHighWaterByMember(bucketId);
    assertThat(clientHighWater).containsEntry(memberP, 12L).doesNotContainKey(memberS);

    for (long v = 16L; v <= 40L; v++) {
      expectedKeys.add("post-conc-" + v);
    }

    ExecutorService writerPool = Executors.newSingleThreadExecutor();
    try {
      CountDownLatch writerStarted = new CountDownLatch(1);
      Future<?> writerFuture = writerPool.submit(() -> {
        writerStarted.countDown();
        for (long v = 16L; v <= 40L; v++) {
          secondary.onBucketMutation(bucketId, memberS, v, "post-conc-" + v, matchVec, true);
          if (v == 20L || v == 28L) {
            Thread.yield();
          }
        }
      });
      writerStarted.await(5, TimeUnit.SECONDS);

      List<ContinuousVectorEvent> replayed = secondary.replayUncheckpointedForReconnect(bucketId,
          clientHighWater, () -> liveEnabledBuckets.add(bucketId));
      // Must skip pre-1..12 (already delivered to client) and replay strictly > 12 for m_P plus
      // uncheckpointed m_S tail!
      assertThat(replayed).isNotEmpty();
      assertThat(replayed).allMatch(ContinuousVectorEvent::isReplayed);
      assertThat(replayed)
          .filteredOn(e -> memberP.equals(e.getMemberId()))
          .extracting(ContinuousVectorEvent::getRegionVersion)
          .containsExactly(13L, 15L, 17L, 19L);

      writerFuture.get(10, TimeUnit.SECONDS);
    } finally {
      writerPool.shutdownNow();
    }

    // Verify 0 missed events, 0 duplicates, strict monotonicity, and trailing watermarks for 0%-sub
    Set<Object> deliveredKeys = new HashSet<>();
    for (ContinuousVectorEvent ev : accepted) {
      deliveredKeys.add(ev.getKey());
    }
    assertThat(deliveredKeys).containsExactlyInAnyOrderElementsOf(expectedKeys);
    assertThat(accepted).hasSize(expectedKeys.size());
    assertThat(clientGate.getDiscardedCount()).isZero();
    assertThat(zeroMatchCallbacks.get()).isZero();
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(20L);
    assertThat(clientGate.getHighWaterVersion("sub-match", bucketId, memberS)).isEqualTo(40L);
    long safeMemberS = clientGate.getSafeCheckpointVersion(bucketId, memberS);
    assertThat(safeMemberS).isBetween(36L, 40L);

    // Null map / unpopulated bucket and post-checkpoint compaction edge cases must remain safe
    assertThat(secondary.replayUncheckpointedForReconnect(9999, null)).isEmpty();
    secondary.acknowledgeCheckpoint(bucketId, memberP,
        clientGate.getSafeCheckpointVersion(bucketId, memberP));
    if (safeMemberS < 40L) {
      secondary.acknowledgeCheckpoint(bucketId, memberS, safeMemberS);
      secondary.replayUncheckpointedForReconnect(bucketId, null);
      assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberS)).isEqualTo(40L);
      assertThat(accepted).hasSize(expectedKeys.size());
      assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
    }
    secondary.acknowledgeCheckpoint(bucketId, memberS, 40L);
    assertThat(secondary.getDispatcher().getTailSize(bucketId)).isZero();
    assertThat(secondary.replayUncheckpointedForReconnect(bucketId, null)).isEmpty();
    assertThat(secondary.getDispatcher().getTotalReconnectReplaysHandled())
        .isGreaterThanOrEqualTo(3L);
  }

  @Test
  public void matchExactlyOnHeartbeatMutation64DeliversMatchStrictlyBeforeWatermarkAndAdvancesZeroMatchClient()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ExecutorService exec4T = Executors.newFixedThreadPool(4);
    try {
      ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
      // Verify default stride is H = 64
      assertThat(service.getHeartbeatIntervalEvents())
          .isEqualTo(RvvMonotonicVectorDispatcher.DEFAULT_HEARTBEAT_INTERVAL_EVENTS)
          .isEqualTo(64);
      service.setAsyncDispatchExecutor(exec4T);
      service.registerSubscription("sub-match", matchVec, 0.90f);
      service.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

      RvvClientGate clientGate = new RvvClientGate();
      List<ContinuousVectorEvent> acceptedMatches = new CopyOnWriteArrayList<>();
      AtomicInteger zeroCallbacks = new AtomicInteger();
      clientGate.addListener(ev -> {
        acceptedMatches.add(ev);
        if ("sub-zero".equals(ev.getSubscriptionId())) {
          zeroCallbacks.incrementAndGet();
        }
      });
      service.attachClientGate(clientGate);

      List<List<ContinuousVectorEvent>> observedBatches = new CopyOnWriteArrayList<>();
      List<ContinuousVectorEvent> flattenedDelivered = new CopyOnWriteArrayList<>();
      service.addEventSink(new ContinuousVectorEventSink() {
        @Override
        public void onEvent(ContinuousVectorEvent event) {
          flattenedDelivered.add(event);
          clientGate.tryAccept(event);
        }

        @Override
        public void onEventBatch(List<ContinuousVectorEvent> events) {
          observedBatches.add(events);
          for (ContinuousVectorEvent ev : events) {
            onEvent(ev);
          }
        }
      });

      int bucketId = 5;
      String memberId = "server1(id:1)";
      for (long v = 1L; v <= 63L; v++) {
        service.onBucketMutation(bucketId, memberId, v, "nomatch-" + v, nonMatchVec, true);
      }
      assertThat(service.awaitPendingDispatches(5_000L)).isTrue();
      assertThat(observedBatches).isEmpty();
      assertThat(acceptedMatches).isEmpty();
      assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isZero();

      // Mutation #64 (v_h = 64) triggers BOTH a match and the periodic #64 watermark heartbeat!
      service.onBucketMutation(bucketId, memberId, 64L, "match-64", matchVec, true);
      assertThat(service.awaitPendingDispatches(5_000L)).isTrue();

      assertThat(observedBatches).hasSize(1);
      List<ContinuousVectorEvent> boundaryBatch = observedBatches.get(0);
      assertThat(boundaryBatch).hasSize(2);
      // Equal-version v_h ordering: match alert MUST precede watermarkHeartbeat(v_h)
      assertThat(boundaryBatch.get(0).isHeartbeat()).isFalse();
      assertThat(boundaryBatch.get(0).getRegionVersion()).isEqualTo(64L);
      assertThat(boundaryBatch.get(0).getKey()).isEqualTo("match-64");
      assertThat(boundaryBatch.get(1).isHeartbeat()).isTrue();
      assertThat(boundaryBatch.get(1).getRegionVersion()).isEqualTo(64L);

      assertThat(flattenedDelivered).hasSize(2);
      assertThat(flattenedDelivered.get(0).isHeartbeat()).isFalse();
      assertThat(flattenedDelivered.get(1).isHeartbeat()).isTrue();

      assertThat(acceptedMatches).hasSize(1);
      assertThat(acceptedMatches.get(0).getKey()).isEqualTo("match-64");
      assertThat(clientGate.getDiscardedCount()).isZero();
      assertThat(clientGate.getHeartbeatsAcceptedCount()).isEqualTo(1L);
      assertThat(clientGate.getHighWaterVersion("sub-zero", bucketId, memberId)).isEqualTo(64L);
      assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(64L);
      assertThat(zeroCallbacks.get()).isZero();
      assertThat(RvvClientGate.verifyStrictMonotonicity(acceptedMatches)).isEmpty();
    } finally {
      exec4T.shutdownNow();
    }
  }

  @Test
  public void slowReconnectWithFourThreadExecutorConcurrentWritesAndTwoClientsAtDifferentWatermarks()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ExecutorService exec4TPrimary = Executors.newFixedThreadPool(4);
    ExecutorService exec4TSecondary = Executors.newFixedThreadPool(4);
    ExecutorService writerPool = Executors.newSingleThreadExecutor();
    try {
      ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
      ContinuousVectorQueryService secondary = new ContinuousVectorQueryService(4);
      primary.setHeartbeatIntervalEvents(4);
      secondary.setHeartbeatIntervalEvents(4);
      primary.setAsyncDispatchExecutor(exec4TPrimary);
      secondary.setAsyncDispatchExecutor(exec4TSecondary);

      RvvClientGate gateA = new RvvClientGate();
      RvvClientGate gateB = new RvvClientGate();
      List<ContinuousVectorEvent> acceptedA = new CopyOnWriteArrayList<>();
      List<ContinuousVectorEvent> acceptedB = new CopyOnWriteArrayList<>();
      gateA.addListener(acceptedA::add);
      gateB.addListener(acceptedB::add);
      primary.attachClientGate(gateA);
      primary.attachClientGate(gateB);
      primary.registerSubscription("sub-match", matchVec, 0.90f);
      primary.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);
      secondary.registerSubscription("sub-match", matchVec, 0.90f);
      secondary.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

      // Client B disconnects after v=4; Client A disconnects after v=12 (V_client_A != V_client_B)
      primary.addEventSink(event -> {
        if (event.getRegionVersion() <= 12L) {
          gateA.tryAccept(event);
        }
        if (event.getRegionVersion() <= 4L) {
          gateB.tryAccept(event);
        }
      });

      int bucketId = 11;
      String memberP = "server1(id:1)";
      String memberS = "server2(id:2)";
      Set<String> expectedKeys = new HashSet<>();

      for (long v = 1L; v <= 20L; v++) {
        boolean isMatch = (v % 2L == 1L);
        float[] vec = isMatch ? matchVec : nonMatchVec;
        String key = "pre-" + v;
        if (isMatch) {
          expectedKeys.add(key);
        }
        primary.onBucketMutation(bucketId, memberP, v, key, vec, true);
        secondary.onBucketMutation(bucketId, memberP, v, key, vec, false);
      }
      assertThat(primary.awaitPendingDispatches(5_000L)).isTrue();
      assertThat(gateA.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(12L);
      assertThat(gateB.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(4L);

      // Safe checkpoint cannot exceed min(V_client_A, V_client_B) = 4
      secondary.acknowledgeCheckpoint(bucketId, memberP, 4L);

      // Primary crashes; secondary promotes & ingests post-promotion m_S 1..20 while BOTH clients
      // remain disconnected
      secondary.onPrimaryPromotion(bucketId);
      assertThat(secondary.awaitPendingDispatches(5_000L)).isTrue();
      for (long v = 1L; v <= 20L; v++) {
        boolean isMatch = (v % 2L == 0L); // includes heartbeat boundaries 4, 8, 12, 16, 20
        float[] vec = isMatch ? matchVec : nonMatchVec;
        String key = "post-disconn-" + v;
        if (isMatch) {
          expectedKeys.add(key);
        }
        secondary.onBucketMutation(bucketId, memberS, v, key, vec, true);
      }
      assertThat(secondary.awaitPendingDispatches(5_000L)).isTrue();

      // Reconnect both clients with per-client sinks while concurrent m_S writes 21..80 blast
      // through the 4-thread async executor
      Set<Integer> liveA = Collections.synchronizedSet(new HashSet<>());
      Set<Integer> liveB = Collections.synchronizedSet(new HashSet<>());
      List<ContinuousVectorEvent> wireA = new CopyOnWriteArrayList<>();
      List<ContinuousVectorEvent> wireB = new CopyOnWriteArrayList<>();

      ContinuousVectorEventSink sinkA = new ContinuousVectorEventSink() {
        @Override
        public void onEvent(ContinuousVectorEvent event) {
          if (event.isReplayed() || liveA.contains(event.getBucketId())) {
            wireA.add(event);
            gateA.tryAccept(event);
          }
        }
      };
      ContinuousVectorEventSink sinkB = new ContinuousVectorEventSink() {
        @Override
        public void onEvent(ContinuousVectorEvent event) {
          if (event.isReplayed() || liveB.contains(event.getBucketId())) {
            wireB.add(event);
            gateB.tryAccept(event);
          }
        }
      };
      secondary.addEventSink(sinkA);
      secondary.addEventSink(sinkB);

      for (long v = 21L; v <= 80L; v++) {
        expectedKeys.add("post-conc-" + v);
      }

      Map<String, Long> hwA = gateA.getSafeHighWaterByMember(bucketId);
      Map<String, Long> hwB = gateB.getSafeHighWaterByMember(bucketId);
      assertThat(hwA).containsEntry(memberP, 12L);
      assertThat(hwB).containsEntry(memberP, 4L);

      CountDownLatch writerStarted = new CountDownLatch(1);
      Future<?> writerFuture = writerPool.submit(() -> {
        writerStarted.countDown();
        for (long v = 21L; v <= 80L; v++) {
          secondary.onBucketMutation(bucketId, memberS, v, "post-conc-" + v, matchVec, true);
          if (v % 10L == 0L) {
            Thread.yield();
          }
        }
      });
      writerStarted.await(5, TimeUnit.SECONDS);

      List<ContinuousVectorEvent> replayA =
          secondary.replayUncheckpointedForReconnect(bucketId, hwA, sinkA,
              () -> liveA.add(bucketId));
      List<ContinuousVectorEvent> replayB =
          secondary.replayUncheckpointedForReconnect(bucketId, hwB, sinkB,
              () -> liveB.add(bucketId));

      writerFuture.get(10, TimeUnit.SECONDS);
      assertThat(secondary.awaitPendingDispatches(10_000L)).isTrue();

      // Client A only needed m_P > 12 (versions 13, 15, 17, 19); Client B needed m_P > 4 (5..19)
      assertThat(replayA)
          .filteredOn(e -> memberP.equals(e.getMemberId()))
          .extracting(ContinuousVectorEvent::getRegionVersion)
          .containsExactly(13L, 15L, 17L, 19L);
      assertThat(replayB)
          .filteredOn(e -> memberP.equals(e.getMemberId()))
          .extracting(ContinuousVectorEvent::getRegionVersion)
          .containsExactly(5L, 7L, 9L, 11L, 13L, 15L, 17L, 19L);

      for (List<ContinuousVectorEvent> accepted : java.util.Arrays.asList(acceptedA, acceptedB)) {
        Set<Object> deliveredKeys = new HashSet<>();
        for (ContinuousVectorEvent ev : accepted) {
          deliveredKeys.add(ev.getKey());
        }
        assertThat(deliveredKeys).containsExactlyInAnyOrderElementsOf(expectedKeys);
        assertThat(accepted).hasSize(expectedKeys.size());
        assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
      }
      assertThat(gateA.getDiscardedCount()).isZero();
      assertThat(gateB.getDiscardedCount()).isZero();
      assertThat(gateA.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(20L);
      assertThat(gateB.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(20L);
      assertThat(gateA.getSafeCheckpointVersion(bucketId, memberS)).isEqualTo(80L);
      assertThat(gateB.getSafeCheckpointVersion(bucketId, memberS)).isEqualTo(80L);
      assertDataStrictlyBeforeEqualVersionHeartbeat(wireA);
      assertDataStrictlyBeforeEqualVersionHeartbeat(wireB);
    } finally {
      writerPool.shutdownNow();
      exec4TPrimary.shutdownNow();
      exec4TSecondary.shutdownNow();
    }
  }

  @Test
  public void outOfOrderHoldbackOrders65And66StrictlyBehindDelayed64PlusNonVectorGapWithoutDrops() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    assertThat(service.isEnforceContiguousVersions()).isTrue();
    service.registerSubscription("sub-match", matchVec, 0.90f);
    service.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    clientGate.addListener(accepted::add);
    service.attachClientGate(clientGate);
    service.addEventSink(clientGate::tryAccept);

    int bucketId = 4;
    String memberId = "server1(id:1)";

    // Feed contiguous prefix 1..63 (non-matching so no callbacks, 63 events toward H=64)
    for (long v = 1L; v <= 63L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k-" + v, nonMatchVec, true);
    }
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isZero();
    assertThat(accepted).isEmpty();

    // Concurrent thread reordering: v=65 and v=66 arrive BEFORE v=64
    assertThat(service.onBucketMutation(bucketId, memberId, 65L, "k-65", matchVec, true)).isEmpty();
    assertThat(service.onBucketMutation(bucketId, memberId, 66L, "k-66", matchVec, true)).isEmpty();
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(2);
    assertThat(accepted).isEmpty();
    assertThat(clientGate.getDiscardedCount()).isZero();

    // Delayed v=64 arrives (right on H=64 boundary!): drains 64 -> 65 -> 66 strictly in order
    service.onBucketMutation(bucketId, memberId, 64L, "k-64", matchVec, true);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isZero();
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L);
    assertThat(clientGate.getDiscardedCount()).isZero();
    assertThat(clientGate.getHighWaterVersion("sub-zero", bucketId, memberId)).isEqualTo(64L);
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();

    // Destroy/invalidate/non-vector gap at v=67 while v=68 arrives first
    assertThat(service.onBucketMutation(bucketId, memberId, 68L, "k-68", matchVec, true)).isEmpty();
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(1);
    service.onNonMatchingBucketVersion(bucketId, memberId, 67L);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isZero();
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 68L);
    assertThat(clientGate.getDiscardedCount()).isZero();

    // Bounded maxHoldbackGap escape prevents permanent deadlock if an operation aborts past gap
    service.setMaxHoldbackGap(3);
    service.onBucketMutation(bucketId, memberId, 70L, "k-70", matchVec, true);
    service.onBucketMutation(bucketId, memberId, 71L, "k-71", matchVec, true);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(2);
    // Skipping 69, arriving 73 gives span 73 - 69 = 4 > 3 -> drains 70, 71 cleanly (73 held)
    service.onBucketMutation(bucketId, memberId, 73L, "k-73", matchVec, true);
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 68L, 70L, 71L);
    assertThat(clientGate.getDiscardedCount()).isZero();
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();
  }

  @Test
  public void timedIdleTailHeartbeatFlushAdvancesCheckpointForSubIntervalZeroMatchStream()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    assertThat(service.getHeartbeatIntervalEvents()).isEqualTo(64);
    service.registerSubscription("sub-match", matchVec, 0.90f);
    service.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    AtomicInteger matchCallbacks = new AtomicInteger();
    AtomicInteger zeroCallbacks = new AtomicInteger();
    clientGate.addListener(ev -> {
      accepted.add(ev);
      if ("sub-match".equals(ev.getSubscriptionId())) {
        matchCallbacks.incrementAndGet();
      } else {
        zeroCallbacks.incrementAndGet();
      }
    });
    service.attachClientGate(clientGate);
    service.addEventSink(clientGate::tryAccept);

    int bucketId = 3;
    String memberId = "srv-idle";

    // Send 63 zero-match mutations (1..63 < H=64) and then go permanently idle
    for (long v = 1L; v <= 63L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "idle-doc-" + v, nonMatchVec, true);
    }
    assertThat(matchCallbacks.get()).isZero();
    assertThat(zeroCallbacks.get()).isZero();
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isZero();

    long baseNow = System.currentTimeMillis();
    // Before idle window expires -> no flush
    assertThat(service.flushIdleHeartbeats(baseNow, 60_000L)).isZero();
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isZero();

    // After idle window expires -> emits trailing watermarkHeartbeat(63) & resets pending counter
    assertThat(service.flushIdleHeartbeats(baseNow + 65_000L, 60_000L)).isEqualTo(1);
    assertThat(clientGate.getHighWaterVersion("sub-zero", bucketId, memberId)).isEqualTo(63L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(63L);
    assertThat(matchCallbacks.get()).isZero();
    assertThat(zeroCallbacks.get()).isZero();
    assertThat(service.getDispatcher().getTotalIdleHeartbeatsFlushed()).isEqualTo(1L);

    // Repeating immediately must not emit redundant heartbeat since eventsSinceHeartbeat reset to 0
    assertThat(service.flushIdleHeartbeats(baseNow + 120_000L, 60_000L)).isZero();

    // Verify background idle scheduler also flushes a subsequent sub-H tail (64..68 -> 68)
    service.startIdleHeartbeatScheduler(25L, 15L);
    try {
      for (long v = 64L; v <= 68L; v++) {
        service.onBucketMutation(bucketId, memberId, v, "idle-doc-" + v, nonMatchVec, true);
      }
      long deadline = System.currentTimeMillis() + 5_000L;
      while (clientGate.getSafeCheckpointVersion(bucketId, memberId) < 68L
          && System.currentTimeMillis() < deadline) {
        Thread.sleep(20L);
      }
      assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(68L);
      assertThat(matchCallbacks.get()).isZero();
      assertThat(zeroCallbacks.get()).isZero();
    } finally {
      service.stopIdleHeartbeatScheduler();
    }
  }

  @Test
  public void idempotentRvvConsumerSurvivesBothClientCrashBoundariesWithZeroLossAndZeroDuplicates() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(4);
    server.registerSubscription("sub-match", matchVec, 0.90f);
    server.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new ArrayList<>();
    Set<IdempotentRvvConsumer.EventDeliveryId> idempotentExternalSink = new HashSet<>();

    int bucketId = 6;
    String memberId = "srv-crash-test";

    class SimulatedClientCrashException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    // --- Process Instance 1: Crash Boundary A (after watermark/intent persist, BEFORE effect) ---
    RvvClientGate gate1 = new RvvClientGate();
    server.attachClientGate(gate1);
    IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        },
        (phase, ev, id) -> {
          if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
              && ev.getRegionVersion() == 3L) {
            throw new SimulatedClientCrashException();
          }
        });
    server.addEventSink(consumer1);

    server.onBucketMutation(bucketId, memberId, 1L, "k1", matchVec, true);
    server.onBucketMutation(bucketId, memberId, 2L, "k2", matchVec, true);
    boolean crashedAtBoundaryA = false;
    try {
      server.onBucketMutation(bucketId, memberId, 3L, "k3", matchVec, true);
    } catch (SimulatedClientCrashException expected) {
      crashedAtBoundaryA = true;
    }
    assertThat(crashedAtBoundaryA).isTrue();
    // Pre-effect crash left receivedWatermark at 3, committedWatermark at 2, and v=3 in pending
    // WAL!
    assertThat(durableStore.getReceivedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(2L);
    assertThat(appliedEffectLog).hasSize(2);

    // --- Process Instance 2: Recover Boundary A & trigger Boundary B (after effect, BEFORE
    // committed watermark persist) ---
    server.removeEventSink(consumer1);
    server.detachClientGate(gate1);

    RvvClientGate gate2 = new RvvClientGate();
    server.attachClientGate(gate2);
    IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        },
        (phase, ev, id) -> {
          if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT
              && ev.getRegionVersion() == 4L) {
            throw new SimulatedClientCrashException();
          }
        });
    int recoveredA = consumer2.recover();
    assertThat(recoveredA).isEqualTo(1);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);

    server.addEventSink(consumer2);
    boolean crashedAtBoundaryB = false;
    try {
      server.onBucketMutation(bucketId, memberId, 4L, "k4", matchVec, true);
    } catch (SimulatedClientCrashException expected) {
      crashedAtBoundaryB = true;
    }
    assertThat(crashedAtBoundaryB).isTrue();
    // Boundary B executed effect #4 & marked applied ledger, BEFORE committed watermark updated!
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);

    // --- Process Instance 3: Crash recovery + server reconnect replay + continued live writes ---
    server.removeEventSink(consumer2);
    server.detachClientGate(gate2);

    RvvClientGate gate3 = new RvvClientGate();
    server.attachClientGate(gate3);
    IdempotentRvvConsumer consumer3 = new IdempotentRvvConsumer(gate3, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        });

    // Test server reconnect replay from committedWatermark=3 (replays v=4) -> ledger deduplicates!
    server.addEventSink(consumer3);
    Map<String, Long> reconnectHw = consumer3.getCommittedHighWaterByMember(bucketId);
    // 0%-match sub had heartbeat at v=4 skipped during crash B -> committed safe HW is 0 -> replays
    // v=1..4 safely while applied ledger suppresses duplicates 1..4!
    server.replayUncheckpointedForReconnect(bucketId, reconnectHw);
    int recoveredB = consumer3.recover();
    assertThat(recoveredB).isZero();
    assertThat(consumer3.getDeduplicatedEffectsCount()).isGreaterThanOrEqualTo(4L);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L);

    // Continue live mutations 5..8 -> zero losses, zero duplicates, committed watermarks advance
    for (long v = 5L; v <= 8L; v++) {
      server.onBucketMutation(bucketId, memberId, v, "k" + v, matchVec, true);
    }
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
    assertThat(appliedEffectLog).doesNotHaveDuplicates();
    assertThat(durableStore.getCommittedHighWaterByMember(bucketId,
        gate3.getActiveSubscriptionIds())).containsEntry(memberId, 8L);
    assertThat(gate3.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(8L);
  }

  @Test
  public void steadyTrickleZeroMatchStreamFiresAgeBoundedHeartbeatsWithoutStarvation()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    assertThat(service.getHeartbeatIntervalEvents()).isEqualTo(64);
    service.registerSubscription("sub-match", matchVec, 0.90f);
    service.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    RvvClientGate clientGate = new RvvClientGate();
    AtomicInteger callbacks = new AtomicInteger();
    clientGate.addListener(ev -> callbacks.incrementAndGet());
    service.attachClientGate(clientGate);
    service.addEventSink(clientGate::tryAccept);

    int bucketId = 2;
    String memberId = "srv-trickle";

    // H=64, maxAge=100 ms, checkPeriod=20 ms while writing every 40 ms (< 100 ms): an inactivity
    // timer would reset on every write and starve for 64 * 40ms = 2.56 s; oldest-uncovered age
    // must fire periodically ~every 100-120 ms!
    service.startIdleHeartbeatScheduler(100L, 20L);
    try {
      for (long v = 1L; v <= 15L; v++) {
        service.onBucketMutation(bucketId, memberId, v, "trickle-" + v, nonMatchVec, true);
        Thread.sleep(40L);
      }
      long deadline = System.currentTimeMillis() + 3_000L;
      while (clientGate.getSafeCheckpointVersion(bucketId, memberId) < 15L
          && System.currentTimeMillis() < deadline) {
        Thread.sleep(20L);
      }
      assertThat(clientGate.getHeartbeatsAcceptedCount()).isGreaterThanOrEqualTo(3L);
      assertThat(clientGate.getHighWaterVersion("sub-zero", bucketId, memberId)).isEqualTo(15L);
      assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(15L);
      assertThat(callbacks.get()).isZero();
    } finally {
      service.stopIdleHeartbeatScheduler();
    }
  }

  @Test
  public void clientCrashBoundaryA_AfterWatermarkPersistBeforeEffectAndHeartbeatPendingGuard() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(4);
    server.registerSubscription("sub-match", matchVec, 0.90f);
    server.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new ArrayList<>();
    Set<IdempotentRvvConsumer.EventDeliveryId> idempotentExternalSink = new HashSet<>();

    int bucketId = 8;
    String memberId = "srv-crash-a";

    class CrashAException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    RvvClientGate gate1 = new RvvClientGate();
    server.attachClientGate(gate1);
    IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        },
        (phase, ev, id) -> {
          if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
              && ev.getRegionVersion() == 3L) {
            throw new CrashAException();
          }
        });
    server.addEventSink(consumer1);

    server.onBucketMutation(bucketId, memberId, 1L, "k1", matchVec, true);
    server.onBucketMutation(bucketId, memberId, 2L, "k2", matchVec, true);
    boolean crashed = false;
    try {
      server.onBucketMutation(bucketId, memberId, 3L, "k3", matchVec, true);
    } catch (CrashAException expected) {
      crashed = true;
    }
    assertThat(crashed).isTrue();
    assertThat(durableStore.getReceivedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(2L);
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId)).isEqualTo(3L);

    // A heartbeat at v=4 arriving while v=3 is STILL PENDING must NEVER advance committedWatermark
    // past 2 for sub-match (while sub-zero with no pending intents safely advances to 4)!
    consumer1.processEvent(
        ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 4L,
            System.currentTimeMillis()));
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(2L);
    assertThat(durableStore.getCommittedWatermark("sub-zero", bucketId, memberId)).isEqualTo(4L);

    // Recover process instance 2 -> drains pending v=3 cleanly (0 lost, 0 duplicates)
    server.removeEventSink(consumer1);
    server.detachClientGate(gate1);
    RvvClientGate gate2 = new RvvClientGate();
    server.attachClientGate(gate2);
    IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, durableStore, (ev, id) -> {
      if (idempotentExternalSink.add(id)) {
        appliedEffectLog.add(id);
      }
    });
    assertThat(consumer2.recover()).isEqualTo(1);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L);
    // R1 M2: retiring PENDING(3) immediately advances V_client through previously received HB(4)
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(4L);
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId))
        .isEqualTo(Long.MAX_VALUE);
  }

  @Test
  public void clientCrashBoundaryB_AfterEffectBeforeWatermarkCommitDeduplicatesOnReconnect() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(4);
    server.registerSubscription("sub-match", matchVec, 0.90f);
    server.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new ArrayList<>();
    Set<IdempotentRvvConsumer.EventDeliveryId> idempotentExternalSink = new HashSet<>();

    int bucketId = 9;
    String memberId = "srv-crash-b";

    class CrashBException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    RvvClientGate gate1 = new RvvClientGate();
    server.attachClientGate(gate1);
    IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        },
        (phase, ev, id) -> {
          if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT
              && ev.getRegionVersion() == 4L) {
            throw new CrashBException();
          }
        });
    server.addEventSink(consumer1);

    for (long v = 1L; v <= 3L; v++) {
      server.onBucketMutation(bucketId, memberId, v, "k" + v, matchVec, true);
    }
    boolean crashed = false;
    try {
      server.onBucketMutation(bucketId, memberId, 4L, "k4", matchVec, true);
    } catch (CrashBException expected) {
      crashed = true;
    }
    assertThat(crashed).isTrue();
    // Effect v=4 ran and was durably recorded in applied ledger, while committedWatermark lags at 3
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);

    // Restart client -> reconnect replay re-sends v=4 -> applied ledger suppresses duplicate!
    server.removeEventSink(consumer1);
    server.detachClientGate(gate1);
    RvvClientGate gate2 = new RvvClientGate();
    server.attachClientGate(gate2);
    IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, durableStore, (ev, id) -> {
      if (idempotentExternalSink.add(id)) {
        appliedEffectLog.add(id);
      }
    });
    server.addEventSink(consumer2);

    Map<String, Long> reconnectHw = consumer2.getCommittedHighWaterByMember(bucketId);
    server.replayUncheckpointedForReconnect(bucketId, reconnectHw);
    assertThat(consumer2.recover()).isZero();
    assertThat(consumer2.getDeduplicatedEffectsCount()).isGreaterThanOrEqualTo(4L);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L);

    for (long v = 5L; v <= 8L; v++) {
      server.onBucketMutation(bucketId, memberId, v, "k" + v, matchVec, true);
    }
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
    assertThat(gate2.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(8L);
  }

  @Test
  public void delayedPredecessorExceedingMaxHoldbackAgeClosesGapEmitsResyncNotificationAndUnblocksZeroMatchCheckpoints() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.setHeartbeatIntervalEvents(64);
    service.setMaxHoldbackAgeMillis(100L);
    service.registerSubscription("sub-match", matchVec, 0.90f);
    service.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    clientGate.addListener(accepted::add);
    service.attachClientGate(clientGate);
    service.addEventSink(clientGate::tryAccept);

    List<String> gapNotifications = new ArrayList<>();
    service.addHoldbackGapListener(
        (bId, mId, expectedVer, resumedVer, reason) -> gapNotifications
            .add(bId + "|" + mId + "|" + expectedVer + "->" + resumedVer + "|" + reason));

    int bucketId = 10;
    String memberId = "srv-holdback-age";

    // Contiguous prefix 1..2 (non-matching)
    service.onBucketMutation(bucketId, memberId, 1L, "k1", nonMatchVec, true);
    service.onBucketMutation(bucketId, memberId, 2L, "k2", nonMatchVec, true);
    long t0 = System.currentTimeMillis();

    // Out-of-order arrivals v=4 (match) and v=5 (non-match) leaving predecessor v=3 missing
    assertThat(service.onBucketMutation(bucketId, memberId, 4L, "k4", matchVec, true)).isEmpty();
    service.onBucketMutation(bucketId, memberId, 5L, "k5", nonMatchVec, true);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(2);
    assertThat(accepted).isEmpty();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();

    // Before maxHoldbackAgeMillis=100ms expires, holdback must remain intact (no premature skip)
    service.flushIdleHeartbeats(t0 + 40L, 20L);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(2);
    assertThat(service.getHoldbackGapClosedCount()).isZero();
    assertThat(accepted).isEmpty();

    // Once age reaches maxHoldbackAgeMillis=100ms, holdback gap 3 closes deterministically,
    // emits resync notification, dispatches v=4, and emits trailing heartbeat for v=5!
    int flushedHb = service.flushIdleHeartbeats(t0 + 150L, 100L);
    assertThat(flushedHb).isGreaterThanOrEqualTo(1);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isZero();
    assertThat(service.getHoldbackGapClosedCount()).isEqualTo(1L);
    assertThat(service.isResyncRequired(bucketId, memberId)).isTrue();
    assertThat(gapNotifications)
        .containsExactly("10|srv-holdback-age|3->4|MAX_HOLDBACK_AGE_EXCEEDED");
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(4L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(5L);

    // Late aborted predecessor v=3 arriving after closure is safely ignored without regressing
    assertThat(service.onBucketMutation(bucketId, memberId, 3L, "k3-late", matchVec, true))
        .isEmpty();
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(4L);
    service.getDispatcher().clearResyncRequired(bucketId, memberId);
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
  }

  @Test
  public void outOfOrderMatchCommitCannotAdvanceCommittedWatermarkPastEarlierPendingIntent() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(8);
    server.registerSubscription("sub-match", matchVec, 0.90f);
    server.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new ArrayList<>();
    Set<IdempotentRvvConsumer.EventDeliveryId> idempotentExternalSink = new HashSet<>();

    int bucketId = 11;
    String memberId = "srv-ooo-commit";

    class PreEffectCrashException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    RvvClientGate gate1 = new RvvClientGate();
    server.attachClientGate(gate1);
    IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        },
        (phase, ev, id) -> {
          if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
              && ev.getRegionVersion() == 3L) {
            throw new PreEffectCrashException();
          }
        });
    server.addEventSink(consumer1);

    server.onBucketMutation(bucketId, memberId, 1L, "k1", matchVec, true);
    server.onBucketMutation(bucketId, memberId, 2L, "k2", matchVec, true);
    boolean crashed = false;
    try {
      server.onBucketMutation(bucketId, memberId, 3L, "k3", matchVec, true);
    } catch (PreEffectCrashException expected) {
      crashed = true;
    }
    assertThat(crashed).isTrue();
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(2L);

    // While pending v=3 remains unexecuted, a covering heartbeat at v=5 MUST NOT advance
    // committedWatermark or gate high-water past 2; then when v=4 and v=5 arrive on healthy
    // consumer2, ordered Phase-2 execution inside streamExecutionFences drains pending v=3 FIRST
    // so effects execute strictly in ascending order [1, 2, 3, 4, 5] (never [1, 2, 4, 5, 3])!
    server.removeEventSink(consumer1);
    server.detachClientGate(gate1);
    RvvClientGate gate2 = new RvvClientGate();
    server.attachClientGate(gate2);
    IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, durableStore, (ev, id) -> {
      if (idempotentExternalSink.add(id)) {
        appliedEffectLog.add(id);
      }
    });
    gate2.restoreHighWaterVersion("sub-match", bucketId, memberId, 2L);

    long now = System.currentTimeMillis();
    // Covering HB(3) (Data-Before-Watermark: all matches <= 3 already staged) MUST NOT advance
    // committedWatermark or gate high-water past 2 while PENDING(3) remains unexecuted.
    consumer2.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 3L, now));
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(2L);
    assertThat(gate2.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(2L);
    assertThat(durableStore.getCommittedHighWaterByMember(bucketId,
        Collections.singletonList("sub-match"))).containsEntry(memberId, 2L);

    consumer2.processEvent(new ContinuousVectorEvent("sub-match", "k4", 1.0f, bucketId, memberId,
        4L, 1, now, false));
    consumer2.processEvent(new ContinuousVectorEvent("sub-match", "k5", 1.0f, bucketId, memberId,
        5L, 1, now, false));
    consumer2.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 5L, now));

    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(consumer2.recover()).isZero();
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId))
        .isEqualTo(Long.MAX_VALUE);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(5L);
    assertThat(gate2.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(5L);

    // Duplicate replay from server for v=3..5 executes zero extra effects
    server.addEventSink(consumer2);
    server.replayUncheckpointedForReconnect(bucketId,
        consumer2.getCommittedHighWaterByMember(bucketId));
    assertThat(appliedEffectLog).hasSize(5).doesNotHaveDuplicates();
  }

  @Test
  public void delayedPendingIntentBlocksLaterMatchAndHeartbeatThroughRestartRecovery()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(8);
    server.registerSubscription("sub-match", matchVec, 0.90f);
    server.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new CopyOnWriteArrayList<>();
    Set<IdempotentRvvConsumer.EventDeliveryId> idempotentExternalSink =
        java.util.concurrent.ConcurrentHashMap.newKeySet();

    int bucketId = 12;
    String memberId = "srv-delayed-pending";

    CountDownLatch v2EnteredEffect = new CountDownLatch(1);
    CountDownLatch allowV2Abort = new CountDownLatch(1);
    class DelayedAbortException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    RvvClientGate gate1 = new RvvClientGate();
    server.attachClientGate(gate1);
    IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, durableStore, (ev, id) -> {
      if (ev.getRegionVersion() == 2L && id.getMemberId().equals(memberId)) {
        v2EnteredEffect.countDown();
        try {
          allowV2Abort.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        throw new DelayedAbortException();
      }
      if (idempotentExternalSink.add(id)) {
        appliedEffectLog.add(id);
      }
    });

    long now = System.currentTimeMillis();
    consumer1.processEvent(new ContinuousVectorEvent("sub-match", "k1", 1.0f, bucketId, memberId,
        1L, 1, now, false));
    consumer1.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 1L, now));
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(1L);
    assertThat(durableStore.getCommittedWatermark("sub-zero", bucketId, memberId)).isEqualTo(1L);

    // Concurrent thread receives earlier match v1=2, stages it in PENDING, and delays inside effect
    AtomicInteger delayedThreadAbortCount = new AtomicInteger();
    Thread delayedThread = new Thread(() -> {
      try {
        consumer1.processEvent(new ContinuousVectorEvent("sub-match", "k2", 1.0f, bucketId,
            memberId, 2L, 1, now + 1L, false));
      } catch (DelayedAbortException expected) {
        delayedThreadAbortCount.incrementAndGet();
      }
    }, "delayed-intent-v2");
    delayedThread.start();
    assertThat(v2EnteredEffect.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId)).isEqualTo(2L);

    // While earlier intent v1=2 is delayed in PENDING inside its per-stream execution fence:
    // (a) staging v2=3 succeeds without blocking and heartbeat v=4 leaves sub-match at 1 (while
    // unblocked sub-zero advances to 4), and (b) executing v2=3 is strictly fenced behind in-flight
    // v1=2 until v1=2 exits the execution fence!
    consumer1.stagePendingIntent(new ContinuousVectorEvent("sub-match", "k3", 1.0f, bucketId,
        memberId, 3L, 1, now + 2L, false));
    consumer1.processEvent(
        ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 4L, now + 3L));
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(1L);
    assertThat(gate1.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(1L);
    assertThat(durableStore.getCommittedWatermark("sub-zero", bucketId, memberId)).isEqualTo(4L);

    CountDownLatch v3Done = new CountDownLatch(1);
    AtomicInteger v3BlockedByEarlierAbort = new AtomicInteger();
    Thread laterMatchThread = new Thread(() -> {
      try {
        consumer1.processEvent(new ContinuousVectorEvent("sub-match", "k3", 1.0f, bucketId,
            memberId, 3L, 1, now + 2L, false));
      } catch (DelayedAbortException expected) {
        // Ordered Phase-2 execution tries to drain earlier pending v=2 FIRST -> refuses to run
        // v=3 out of order ahead of failing v=2!
        v3BlockedByEarlierAbort.incrementAndGet();
      } finally {
        v3Done.countDown();
      }
    }, "later-match-v3");
    laterMatchThread.start();
    // While v1=2 remains in flight, v2=3 cannot execute out-of-order ahead of it
    assertThat(v3Done.await(100L, TimeUnit.MILLISECONDS)).isFalse();
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L);

    // Abort/crash instance 1 while v1=2 stays PENDING -> ordered Phase-2 execution refuses to
    // run v=3 ahead of failed v=2, keeping committedWatermark & gate at 1 and BOTH v=2,3 PENDING!
    allowV2Abort.countDown();
    delayedThread.join(10_000L);
    assertThat(v3Done.await(10, TimeUnit.SECONDS)).isTrue();
    laterMatchThread.join(10_000L);
    assertThat(delayedThreadAbortCount.get()).isEqualTo(1);
    assertThat(v3BlockedByEarlierAbort.get()).isEqualTo(1);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(1L);
    assertThat(gate1.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(1L);
    assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 1L);

    server.detachClientGate(gate1);
    RvvClientGate gate2 = new RvvClientGate();
    server.attachClientGate(gate2);
    IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, durableStore, (ev, id) -> {
      if (idempotentExternalSink.add(id)) {
        appliedEffectLog.add(id);
      }
    });

    assertThat(consumer2.recover()).isEqualTo(2);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L);
    assertThat(durableStore.getLowestPendingVersion("sub-match", bucketId, memberId))
        .isEqualTo(Long.MAX_VALUE);
    // R1 M2: retiring PENDING(2,3) immediately advances V_client through previously received HB(4)
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(4L);
    assertThat(gate2.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(4L);
    assertThat(gate2.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(4L);
  }

  @Test
  public void temporaryPredecessorGapRepairedBeforeExpiryPreservesContiguousDeliveryWithoutResync() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.setHeartbeatIntervalEvents(64);
    service.setMaxHoldbackAgeMillis(200L);
    service.registerSubscription("sub-match", matchVec, 0.90f);
    service.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> accepted = new ArrayList<>();
    clientGate.addListener(accepted::add);
    service.attachClientGate(clientGate);
    service.addEventSink(clientGate::tryAccept);

    int bucketId = 13;
    String memberId = "srv-repaired-before-expiry";

    service.onBucketMutation(bucketId, memberId, 1L, "k1", nonMatchVec, true);
    service.onBucketMutation(bucketId, memberId, 2L, "k2", nonMatchVec, true);
    long t0 = System.currentTimeMillis();

    // Hold v=4 (match) and v=5 (non-match) behind missing predecessor v=3
    assertThat(service.onBucketMutation(bucketId, memberId, 4L, "k4", matchVec, true)).isEmpty();
    service.onBucketMutation(bucketId, memberId, 5L, "k5", nonMatchVec, true);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(2);

    // Flush BEFORE expiry (t0 + 100ms < 200ms) -> gap remains intact, zero resync triggered
    service.flushIdleHeartbeats(t0 + 100L, 40L);
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(service.getHoldbackGapClosedCount()).isZero();
    assertThat(accepted).isEmpty();

    // Delayed predecessor v=3 arrives BEFORE expiry -> drains 3 -> 4 contiguously with no resync
    service.onBucketMutation(bucketId, memberId, 3L, "k3", matchVec, true);
    assertThat(service.getDispatcher().getHoldbackSize(bucketId)).isZero();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(service.getHoldbackGapClosedCount()).isZero();
    assertThat(accepted).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(3L,
        4L);
    assertThat(RvvClientGate.verifyStrictMonotonicity(accepted)).isEmpty();

    // Subsequent idle flush advances 0%-match checkpoint smoothly to v=5 without resync
    service.flushIdleHeartbeats(t0 + 300L, 50L);
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(5L);
  }

  @Test
  public void connectionLossAfterDurablePendingStagingBeforeEffectRetires() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] zeroMatchQuery = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(8);
    server.registerSubscription("sub-match", matchVec, 0.90f);
    server.registerSubscription("sub-zero", zeroMatchQuery, 0.99f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new CopyOnWriteArrayList<>();
    Set<IdempotentRvvConsumer.EventDeliveryId> idempotentExternalSink =
        java.util.concurrent.ConcurrentHashMap.newKeySet();
    List<ContinuousVectorEvent> gateAccepted = new CopyOnWriteArrayList<>();

    int bucketId = 14;
    String memberId = "srv-conn-loss";

    class PreStageDisconnectException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }
    class PostStageConnectionLossException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    RvvClientGate gate = new RvvClientGate();
    gate.addListener(gateAccepted::add);
    server.attachClientGate(gate);

    // Phase selector: 1 = fail BEFORE durable PENDING stage; 2 = fail AFTER PENDING stage before
    // effect; 0 = healthy delivery on ordinary reconnect using the same live consumer instance.
    AtomicInteger faultPhase = new AtomicInteger(1);
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, durableStore,
        (ev, id) -> {
          if (idempotentExternalSink.add(id)) {
            appliedEffectLog.add(id);
          }
        },
        (phase, ev, id) -> {
          int mode = faultPhase.get();
          if (mode == 1
              && phase == IdempotentRvvConsumer.CrashPhase.BEFORE_DURABLE_PENDING_STAGE
              && ev.getRegionVersion() == 4L) {
            throw new PreStageDisconnectException();
          }
          if (mode == 2
              && phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
              && ev.getRegionVersion() == 4L) {
            throw new PostStageConnectionLossException();
          }
        });
    server.addEventSink(consumer);

    // 1. Gate-to-staging boundary test: abort strictly BEFORE durable PENDING WAL commit
    for (long v = 1L; v <= 3L; v++) {
      server.onBucketMutation(bucketId, memberId, v, "k" + v, matchVec, true);
    }
    boolean abortedBeforeStage = false;
    try {
      server.onBucketMutation(bucketId, memberId, 4L, "k4", matchVec, true);
    } catch (PreStageDisconnectException expected) {
      abortedBeforeStage = true;
    }
    assertThat(abortedBeforeStage).isTrue();
    IdempotentRvvConsumer.EventDeliveryId id4 =
        new IdempotentRvvConsumer.EventDeliveryId("sub-match", bucketId, memberId, 4L);
    assertThat(durableStore.isPendingIntent(id4)).isFalse();
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(3L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(gate.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(gateAccepted).hasSize(3);

    // 2. Reconnect delivers k4 -> durably stages PENDING WAL (durableAdmissionsCount=4), then loses
    // connection BEFORE effect retires and BEFORE V_client advances!
    faultPhase.set(2);
    boolean droppedAfterStage = false;
    try {
      server.replayUncheckpointedForReconnect(bucketId,
          consumer.getCommittedHighWaterByMember(bucketId));
    } catch (PostStageConnectionLossException expected) {
      droppedAfterStage = true;
    }
    assertThat(droppedAfterStage).isTrue();
    assertThat(durableStore.isPendingIntent(id4)).isTrue();
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(4L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(gate.getHighWaterVersion("sub-match", bucketId, memberId)).isEqualTo(3L);
    assertThat(appliedEffectLog).hasSize(3);

    // Heartbeat v=4 during disconnect advances unblocked sub-zero to 4 while PENDING v=4 holds
    // sub-match at 3; once reconnect retires PENDING v=4, V_client becomes 4!
    consumer.processEvent(
        ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 4L,
            System.currentTimeMillis()));
    assertThat(durableStore.getCommittedWatermark("sub-zero", bucketId, memberId)).isEqualTo(4L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(3L);

    // Simulate network disconnect while server ingests k5
    server.removeEventSink(consumer);
    server.onBucketMutation(bucketId, memberId, 5L, "k5", matchVec, true);

    // 3. Ordinary reconnect WITHOUT process restart on the SAME consumer instance: retires durable
    // PENDING v=4 BEFORE replayUncheckpointedForReconnect so v=4 is never delivered a second time!
    faultPhase.set(0);
    server.addEventSink(consumer);
    List<ContinuousVectorEvent> replayed = consumer.reconnectAndReplay(server, bucketId);

    // Server replay only emitted k5 (>4), never re-sending already-staged k4!
    assertThat(replayed).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(5L);
    assertThat(durableStore.isPendingIntent(id4)).isFalse();
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L, 5L)
        .doesNotHaveDuplicates();
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(5L);
    assertThat(durableStore.getCommittedWatermark("sub-match", bucketId, memberId)).isEqualTo(5L);
    assertThat(gate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(5L);
  }

  @Test
  public void staggeredAcksFromMultipleHealthySubscribersAdvanceCheckpointToMinimumOnIdleTail() {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.registerSubscription("sub-stagger", matchVec, 0.90f);
    service.registerSubscriberForCheckpoint("sub-A");
    service.registerSubscriberForCheckpoint("sub-B");
    service.registerSubscriberForCheckpoint("sub-C");

    int bucketId = 15;
    String memberId = "srv-stagger-acks";
    for (long v = 1L; v <= 10L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "doc-" + v, matchVec, false);
    }
    assertThat(service.getDispatcher().getTailSize(bucketId)).isEqualTo(10);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isZero();

    // Idle tail (no further mutations): staggered ACKs advance V_ckpt unconditionally to min_i
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-A", bucketId, memberId, 10L))
        .isZero();
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-B", bucketId, memberId, 4L)).isZero();
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-C", bucketId, memberId, 6L))
        .isEqualTo(4L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isEqualTo(6);

    // Reordered stale ACK from sub-A must not regress ACK or V_ckpt
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-A", bucketId, memberId, 2L))
        .isEqualTo(4L);
    assertThat(service.getSubscriberCheckpointAck("sub-A", bucketId, memberId)).isEqualTo(10L);

    // Catching up lagging subscribers advances V_ckpt immediately to new minimum (4 -> 6 -> 8 ->
    // 10)
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-B", bucketId, memberId, 10L))
        .isEqualTo(6L);
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-C", bucketId, memberId, 8L))
        .isEqualTo(8L);
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-C", bucketId, memberId, 10L))
        .isEqualTo(10L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isZero();

    // Unregistering a lagging subscriber on an idle tail immediately unblocks V_ckpt to remaining
    // min
    for (long v = 11L; v <= 15L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "doc-" + v, matchVec, false);
    }
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-A", bucketId, memberId, 15L))
        .isEqualTo(10L);
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-B", bucketId, memberId, 15L))
        .isEqualTo(10L);
    assertThat(service.acknowledgeSubscriberCheckpoint("sub-C", bucketId, memberId, 12L))
        .isEqualTo(12L);
    assertThat(service.unregisterSubscriberForCheckpoint("sub-C")).isTrue();
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isEqualTo(15L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isZero();
  }

  @Test
  public void emptySubscriptionIntervalMaintainsVersionContinuityAndAvoidsTailOverflow() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ChordalVoronoiRouter router = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dispatcher = new RvvMonotonicVectorDispatcher(router, 4);
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(router, dispatcher);

    List<ContinuousVectorEvent> dispatched = new ArrayList<>();
    service.addEventSink(dispatched::add);

    int bucketId = 16;
    String memberId = "srv-empty-s";

    // Phase 1: Initial |S| = 0 with out-of-order arrival v=4 before v=3 -> contiguous sequencing!
    service.onBucketMutation(bucketId, memberId, 1L, "k1", vec, true);
    service.onBucketMutation(bucketId, memberId, 2L, "k2", vec, true);
    service.onBucketMutation(bucketId, memberId, 4L, "k4", vec, true);
    assertThat(dispatcher.getHoldbackSize(bucketId)).isEqualTo(1);
    service.onBucketMutation(bucketId, memberId, 3L, "k3", vec, true);
    service.onBucketMutation(bucketId, memberId, 5L, "k5", vec, true);

    assertThat(service.getLastDispatchedVersion(bucketId, memberId)).isEqualTo(5L);
    assertThat(service.getNextExpectedVersion(bucketId, memberId)).isEqualTo(6L);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isEqualTo(5L);
    assertThat(dispatcher.getTailSize(bucketId)).isZero();
    assertThat(dispatcher.getTailOverflowCount()).isZero();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();

    // Phase 2: |S| = 1 interval v=6..8, ack & unregister sub-1 -> |S| returns to 0
    service.registerSubscription("sub-1", vec, 0.90f);
    for (long v = 6L; v <= 8L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k" + v, vec, true);
    }
    assertThat(dispatched).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(6L,
        7L, 8L);
    service.acknowledgeCheckpoint(bucketId, memberId, 8L);
    assertThat(service.unregisterSubscription("sub-1")).isTrue();
    assertThat(service.getActiveSubscriptionCount()).isZero();

    // Phase 3: Middle |S| = 0 exceeding maxTailPerStream=4 (20 mutations v=9..28) -> zero overflow
    for (long v = 9L; v <= 28L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k" + v, vec, true);
    }
    assertThat(service.getLastDispatchedVersion(bucketId, memberId)).isEqualTo(28L);
    assertThat(service.getNextExpectedVersion(bucketId, memberId)).isEqualTo(29L);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isEqualTo(28L);
    assertThat(dispatcher.getTailSize(bucketId)).isZero();
    assertThat(dispatcher.getTailOverflowCount()).isZero();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();

    // Phase 4: New subscriber joins -> contiguous versions v=29..31 flow & replay cleanly
    dispatched.clear();
    service.registerSubscription("sub-2", vec, 0.90f);
    for (long v = 29L; v <= 31L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k" + v, vec, true);
    }
    assertThat(dispatched).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(29L,
        30L, 31L);
    assertThat(dispatcher.getTailSize(bucketId)).isEqualTo(3);
    assertThat(service.onPrimaryPromotion(bucketId))
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(29L, 30L, 31L);
  }

  @Test
  public void ordinaryReconnectFencesInFlightHandlerAndPreventsDuplicateAdmissionOrOverlap()
      throws Exception {
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(8);
    server.registerSubscription("sub-fence", matchVec, 0.90f);

    IdempotentRvvConsumer.InMemoryDurableDeliveryStore durableStore =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> appliedEffectLog = new CopyOnWriteArrayList<>();
    java.util.concurrent.ConcurrentHashMap<Long, AtomicInteger> handlerInvocationsByVer =
        new java.util.concurrent.ConcurrentHashMap<>();
    AtomicInteger activeHandlers = new AtomicInteger();
    AtomicInteger maxConcurrentHandlers = new AtomicInteger();

    CountDownLatch v3InFlight = new CountDownLatch(1);
    CountDownLatch allowV3Finish = new CountDownLatch(1);

    int bucketId = 17;
    String memberId = "srv-fence";

    RvvClientGate gate = new RvvClientGate();
    server.attachClientGate(gate);
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, durableStore, (ev, id) -> {
      int concurrent = activeHandlers.incrementAndGet();
      maxConcurrentHandlers.accumulateAndGet(concurrent, Math::max);
      handlerInvocationsByVer.computeIfAbsent(ev.getRegionVersion(), ignored -> new AtomicInteger())
          .incrementAndGet();
      try {
        if (ev.getRegionVersion() == 3L) {
          v3InFlight.countDown();
          try {
            allowV3Finish.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        appliedEffectLog.add(id);
      } finally {
        activeHandlers.decrementAndGet();
      }
    });
    server.addEventSink(consumer);

    server.onBucketMutation(bucketId, memberId, 1L, "k1", matchVec, true);
    server.onBucketMutation(bucketId, memberId, 2L, "k2", matchVec, true);
    assertThat(durableStore.getCommittedWatermark("sub-fence", bucketId, memberId)).isEqualTo(2L);
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(2L);

    // Trigger v=3 on background thread so its handler remains actively in flight
    Thread inFlightThread = new Thread(
        () -> server.onBucketMutation(bucketId, memberId, 3L, "k3", matchVec, true),
        "in-flight-handler-v3");
    inFlightThread.start();
    assertThat(v3InFlight.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(3L);

    // Concurrent duplicate of in-flight v=3 is rejected atomically without overlap or re-admission
    ContinuousVectorEvent dupV3 = new ContinuousVectorEvent("sub-fence", "k3", 1.0f, bucketId,
        memberId, 3L, 1, System.currentTimeMillis(), true);
    assertThat(consumer.processEvent(dupV3)).isFalse();
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(3L);
    assertThat(maxConcurrentHandlers.get()).isEqualTo(1);

    // Ordinary reconnect calls prepareForReconnect(bucketId) WHILE v=3 handler is still in flight;
    // the per-stream execution/recovery fence must block reconnect until v=3 completes cleanly!
    server.removeEventSink(consumer);

    CountDownLatch reconnectCompleted = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicReference<Map<String, Long>> reconnectHwRef =
        new java.util.concurrent.atomic.AtomicReference<>();
    Thread reconnectThread = new Thread(() -> {
      reconnectHwRef.set(consumer.prepareForReconnect(bucketId));
      reconnectCompleted.countDown();
    }, "ordinary-reconnect-fenced");
    reconnectThread.start();
    assertThat(reconnectCompleted.await(120L, TimeUnit.MILLISECONDS)).isFalse();
    assertThat(maxConcurrentHandlers.get()).isEqualTo(1);

    // Release in-flight handler v=3 -> completes, unblocks reconnect with V_client=3, then
    // server records v=4 while consumer is still detached and replays [4] cleanly on reconnect
    allowV3Finish.countDown();
    inFlightThread.join(10_000L);
    assertThat(reconnectCompleted.await(10, TimeUnit.SECONDS)).isTrue();
    reconnectThread.join(10_000L);

    assertThat(reconnectHwRef.get()).containsEntry(memberId, 3L);
    server.onBucketMutation(bucketId, memberId, 4L, "k4", matchVec, true);
    server.addEventSink(consumer);
    List<ContinuousVectorEvent> replayed =
        server.replayUncheckpointedForReconnect(bucketId, reconnectHwRef.get());
    assertThat(replayed).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(4L);

    assertThat(maxConcurrentHandlers.get()).isEqualTo(1);
    assertThat(handlerInvocationsByVer.get(3L).get()).isEqualTo(1);
    assertThat(consumer.getDurableAdmissionsCount()).isEqualTo(4L);
    assertThat(appliedEffectLog).extracting(IdempotentRvvConsumer.EventDeliveryId::getRegionVersion)
        .containsExactly(1L, 2L, 3L, 4L)
        .doesNotHaveDuplicates();
    assertThat(durableStore.getCommittedWatermark("sub-fence", bucketId, memberId)).isEqualTo(4L);
    assertThat(gate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(4L);
  }

  @Test
  public void subscriberRejoinBelowCompactedReplayFloorImmediatelyFlagsResyncRequired() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.registerSubscription("sub-healthy", vec, 0.90f);
    service.registerSubscriberForCheckpoint("sub-healthy");

    List<String> floorAlerts = new ArrayList<>();
    service.addReplayFloorResyncListener((bId, mId, clientHw, floor) -> floorAlerts
        .add(bId + "|" + mId + "|" + clientHw + "<" + floor));

    int bucketId = 18;
    String memberId = "srv-floor";
    for (long v = 1L; v <= 10L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k" + v, vec, true);
    }
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isZero();

    // Compact tail through v=6 -> V_floor advances to 6
    service.acknowledgeSubscriberCheckpoint("sub-healthy", bucketId, memberId, 6L);
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isEqualTo(6L);
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();

    // (a) Disconnected subscriber rejoining at V_client=4 < V_floor=6 -> immediate resyncRequired
    assertThat(service.admitSubscriberForContinuity("sub-stale", bucketId, memberId, 4L))
        .isFalse();
    assertThat(service.isResyncRequired(bucketId, memberId)).isTrue();
    assertThat(service.getReplayFloorResyncCount()).isEqualTo(1L);
    assertThat(service.getDispatcher().getRegisteredCheckpointSubscribers())
        .doesNotContain("sub-stale");
    assertThat(floorAlerts).containsExactly("18|srv-floor|4<6");

    // Reconnect replay presenting V_client=4 < V_floor=6 refuses misleading partial replay
    service.getDispatcher().clearResyncRequired(bucketId, memberId);
    assertThat(service.replayUncheckpointedForReconnect(bucketId,
        Collections.singletonMap(memberId, 4L))).isEmpty();
    assertThat(service.isResyncRequired(bucketId, memberId)).isTrue();
    assertThat(service.getReplayFloorResyncCount()).isEqualTo(2L);

    // Healthy subscriber at V_client=6 >= V_floor=6 admits cleanly and replays 7..10
    service.getDispatcher().clearResyncRequired(bucketId, memberId);
    assertThat(service.admitSubscriberForContinuity("sub-caught-up", bucketId, memberId, 6L))
        .isTrue();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(service.replayUncheckpointedForReconnect(bucketId,
        Collections.singletonMap(memberId, 6L)))
            .extracting(ContinuousVectorEvent::getRegionVersion)
            .containsExactly(7L, 8L, 9L, 10L);

    // (b) Empty |S|=0 interval advances V_floor cleanly; rejoin below it flags resyncRequired
    assertThat(service.unregisterSubscriberForCheckpoint("sub-healthy")).isTrue();
    assertThat(service.unregisterSubscriberForCheckpoint("sub-caught-up")).isTrue();
    assertThat(service.unregisterSubscription("sub-healthy")).isTrue();
    for (long v = 11L; v <= 15L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k" + v, vec, true);
    }
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isEqualTo(15L);
    assertThat(service.admitSubscriberForContinuity("sub-from-before-empty", bucketId, memberId,
        10L)).isFalse();
    assertThat(service.isResyncRequired(bucketId, memberId)).isTrue();
  }

  @Test
  public void promotionAtTailCapacityMinusOneVsPlusOneWithSlowConsumerAndPendingCheckpoint() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 64;
    int bucketId = 19;
    String memberP = "srv-primary-cap";

    // Case A: C_tail - 1 (63 uncheckpointed entries) with slow consumer at 10 and pending
    // un-replicated checkpoint -> promotion replays all 63 entries cleanly with 0 resync!
    ChordalVoronoiRouter routerA = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher secA = new RvvMonotonicVectorDispatcher(routerA, cTail);
    ContinuousVectorQueryService serviceA = new ContinuousVectorQueryService(routerA, secA);
    serviceA.registerSubscription("sub-cap", vec, 0.90f);
    RvvClientGate slowGateA = new RvvClientGate();
    List<ContinuousVectorEvent> deliveredA = new ArrayList<>();
    slowGateA.addListener(deliveredA::add);
    serviceA.attachClientGate(slowGateA);
    serviceA.addEventSink(slowGateA::tryAccept);

    // Replicated checkpoint baseline V_ckpt = 10 on secondary (v=1..10 already delivered)
    serviceA.acknowledgeCheckpoint(bucketId, memberP, 10L);
    slowGateA.restoreHighWaterVersion("sub-cap", bucketId, memberP, 10L);
    for (long v = 11L; v <= 10L + (cTail - 1); v++) {
      serviceA.onBucketMutation(bucketId, memberP, v, "k-" + v, vec, false);
    }
    assertThat(secA.getTailSize(bucketId)).isEqualTo(cTail - 1);
    assertThat(secA.getTailOverflowCount()).isZero();
    assertThat(secA.isResyncRequired(bucketId, memberP)).isFalse();
    assertThat(secA.getReplayFloorVersion(bucketId, memberP)).isEqualTo(10L);

    List<ContinuousVectorEvent> promoA = serviceA.onPrimaryPromotion(bucketId);
    assertThat(promoA).hasSize(cTail - 1);
    assertThat(deliveredA).hasSize(cTail - 1);
    assertThat(secA.isResyncRequired(bucketId, memberP)).isFalse();
    assertThat(serviceA.admitSubscriberForContinuity("sub-cap", bucketId, memberP, 10L)).isTrue();
    assertThat(RvvClientGate.verifyStrictMonotonicity(deliveredA)).isEmpty();
    assertThat(slowGateA.getHighWaterVersion("sub-cap", bucketId, memberP))
        .isEqualTo(10L + (cTail - 1));

    // Case B: C_tail + 1 (65 uncheckpointed entries) before pending checkpoint replicates ->
    // deterministic eviction of v=11, V_floor=11, resyncRequired=true, slow rejoin rejected!
    ChordalVoronoiRouter routerB = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher secB = new RvvMonotonicVectorDispatcher(routerB, cTail);
    ContinuousVectorQueryService serviceB = new ContinuousVectorQueryService(routerB, secB);
    serviceB.registerSubscription("sub-cap", vec, 0.90f);
    serviceB.acknowledgeCheckpoint(bucketId, memberP, 10L);
    for (long v = 11L; v <= 10L + (cTail + 1); v++) {
      serviceB.onBucketMutation(bucketId, memberP, v, "k-" + v, vec, false);
    }
    assertThat(secB.getTailSize(bucketId)).isEqualTo(cTail);
    assertThat(secB.getTailOverflowCount()).isEqualTo(1L);
    assertThat(secB.isResyncRequired(bucketId, memberP)).isTrue();
    assertThat(secB.getReplayFloorVersion(bucketId, memberP)).isEqualTo(11L);
    assertThat(serviceB.admitSubscriberForContinuity("sub-cap", bucketId, memberP, 10L)).isFalse();

    // Case C: Configured production default C_tail = DEFAULT_MAX_TAIL_PER_STREAM (100,000)
    int defaultCap = RvvMonotonicVectorDispatcher.DEFAULT_MAX_TAIL_PER_STREAM;
    ChordalVoronoiRouter routerDef = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher secDef = new RvvMonotonicVectorDispatcher(routerDef, defaultCap);
    routerDef.addSubscription(new VectorSubscription("sub-def", vec, 0.90f));
    for (long v = 1L; v <= defaultCap - 1L; v++) {
      secDef.onBucketMutation(20, "srv-def", v, 1, "k-" + v, vec, false);
    }
    assertThat(secDef.getTailSize(20)).isEqualTo(defaultCap - 1);
    assertThat(secDef.getTailOverflowCount()).isZero();
    assertThat(secDef.isResyncRequired(20, "srv-def")).isFalse();
    secDef.onBucketMutation(20, "srv-def", defaultCap, 1, "k-" + defaultCap, vec, false);
    assertThat(secDef.getTailOverflowCount()).isZero();
    secDef.onBucketMutation(20, "srv-def", defaultCap + 1L, 1, "k-over", vec, false);
    assertThat(secDef.getTailOverflowCount()).isEqualTo(1L);
    assertThat(secDef.isResyncRequired(20, "srv-def")).isTrue();
    assertThat(secDef.getReplayFloorVersion(20, "srv-def")).isEqualTo(1L);
  }

  @Test
  public void repeatedKeyFailoverPreservesEveryPerVersionNotificationWithoutCoalescingLoss() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService secondary = new ContinuousVectorQueryService(4);
    primary.registerSubscription("sub-hot", vec, 0.90f);
    secondary.registerSubscription("sub-hot", vec, 0.90f);

    RvvClientGate clientGate = new RvvClientGate();
    List<ContinuousVectorEvent> delivered = new ArrayList<>();
    clientGate.addListener(delivered::add);
    primary.attachClientGate(clientGate);
    secondary.attachClientGate(clientGate);
    ContinuousVectorEventSink gateSink = clientGate::tryAccept;
    primary.addEventSink(gateSink);

    int bucketId = 21;
    String memberP = "srv-hot-P";
    String memberS = "srv-hot-S";
    List<String> expectedStreamVersions = new ArrayList<>();

    // Phase 1: 20 mutations repeatedly overwriting the SAME 4 hot keys ("hot-0".."hot-3").
    // Client disconnects after v=12; v=13..20 survive in secondary's per-version tail buffer.
    List<RvvMonotonicVectorDispatcher.TailMutation> coalescedStateSnapshot = new ArrayList<>();
    for (long v = 1L; v <= 20L; v++) {
      String hotKey = "hot-" + (v % 4L);
      expectedStreamVersions.add(bucketId + "|" + memberP + "|" + v);
      if (v == 13L) {
        primary.removeEventSink(gateSink);
      }
      primary.onBucketMutation(bucketId, memberP, v, hotKey, vec, true);
      secondary.onBucketMutation(bucketId, memberP, v, hotKey, vec, false);
      if (v >= 17L) {
        coalescedStateSnapshot.add(new RvvMonotonicVectorDispatcher.TailMutation(hotKey, vec,
            bucketId, memberP, v, (int) v, System.currentTimeMillis()));
      }
    }
    assertThat(coalescedStateSnapshot).hasSize(4); // State store holds only 4 latest key values
    assertThat(delivered).hasSize(12);

    // Phase 2: Primary crashes -> secondary promotes merging 4-key state snapshot with full
    // per-version tail (1..20), then processes 20 more repeated-key updates on m_S
    secondary.addEventSink(gateSink);
    secondary.getDispatcher().onPrimaryPromotion(bucketId, coalescedStateSnapshot);
    for (long v = 1L; v <= 20L; v++) {
      String hotKey = "hot-" + (v % 4L);
      expectedStreamVersions.add(bucketId + "|" + memberS + "|" + v);
      secondary.onBucketMutation(bucketId, memberS, v, hotKey, vec, true);
    }

    // Verify 40/40 per-version (b, m, v) notifications delivered with 0 misses, 0 duplicates,
    // and 0 resyncRequired despite only 4 distinct keys existing in region state!
    List<String> deliveredStreamVersions = new ArrayList<>(delivered.size());
    for (ContinuousVectorEvent ev : delivered) {
      deliveredStreamVersions.add(ev.getBucketId() + "|" + ev.getMemberId() + "|"
          + ev.getRegionVersion());
    }
    assertThat(deliveredStreamVersions).containsExactlyElementsOf(expectedStreamVersions);
    assertThat(deliveredStreamVersions).doesNotHaveDuplicates();
    assertThat(RvvClientGate.verifyStrictMonotonicity(delivered)).isEmpty();
    assertThat(secondary.isResyncRequired(bucketId, memberP)).isFalse();
    assertThat(secondary.isResyncRequired(bucketId, memberS)).isFalse();
  }

  @Test
  public void reconnectBetweenFloorAndCheckpointReplaysIntermediateVersionsAndBelowFloorTriggersResync() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(4);
    service.registerSubscription("sub-fast", vec, 0.90f);
    service.registerSubscription("sub-lagging", vec, 0.90f);
    service.registerSubscriberForCheckpoint("sub-fast");

    int bucketId = 22;
    String memberId = "srv-floor-ckpt";
    for (long v = 1L; v <= 70L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
    }

    // Compact tail through V_floor = 60, then advance logical replicated V_ckpt = 64 without
    // compacting [61..64] yet -> V_floor=60 <= V_client=63 < V_ckpt=64, tail retains [61..70]
    service.acknowledgeCheckpoint(bucketId, memberId, 60L);
    service.recordReplicatedCheckpoint(bucketId, memberId, 64L);
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isEqualTo(60L);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isEqualTo(64L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isEqualTo(10);

    // (a) Returning subscriber at V_client=63 (V_floor=60 <= 63 < V_ckpt=64):
    // MUST pass admission, atomically join S_healthy pinned at 63, and replay [64..70] (NOT skip
    // 64!)
    List<ContinuousVectorEvent> laggingReceived = new ArrayList<>();
    ContinuousVectorEventSink laggingSink = laggingReceived::add;
    List<ContinuousVectorEvent> replayed = service.admitAndReplayForReconnect("sub-lagging",
        bucketId, Collections.singletonMap(memberId, 63L), laggingSink, null);
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(service.getDispatcher().getRegisteredCheckpointSubscribers())
        .contains("sub-lagging");
    assertThat(replayed).filteredOn(e -> "sub-lagging".equals(e.getSubscriptionId()))
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 67L, 68L, 69L, 70L);
    assertThat(laggingReceived)
        .filteredOn(e -> !e.isHeartbeat() && "sub-lagging".equals(e.getSubscriptionId()))
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 67L, 68L, 69L, 70L);

    // Atomic S_healthy membership pin: fast subscriber acking 70 CANNOT advance V_floor past 63
    // while sub-lagging has only acknowledged 63!
    service.acknowledgeSubscriberCheckpoint("sub-fast", bucketId, memberId, 70L);
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isLessThanOrEqualTo(63L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isGreaterThanOrEqualTo(7);

    // Once sub-lagging acks 70, both V_floor and V_ckpt advance cleanly to 70
    service.acknowledgeSubscriberCheckpoint("sub-lagging", bucketId, memberId, 70L);
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isEqualTo(70L);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isEqualTo(70L);
    assertThat(service.getDispatcher().getTailSize(bucketId)).isZero();

    // (b) Stale subscriber below compacted V_floor (V_client=59 < V_floor=60 on fresh stream):
    // IMMEDIATELY rejected with resyncRequired, NOT enrolled in S_healthy, 0 partial replay!
    int bucketId2 = 23;
    for (long v = 1L; v <= 70L; v++) {
      service.onBucketMutation(bucketId2, memberId, v, "k2-" + v, vec, true);
    }
    service.acknowledgeCheckpoint(bucketId2, memberId, 60L);
    service.recordReplicatedCheckpoint(bucketId2, memberId, 64L);

    List<ContinuousVectorEvent> staleSinkEvents = new ArrayList<>();
    List<ContinuousVectorEvent> staleReplayed = service.admitAndReplayForReconnect("sub-stale",
        bucketId2, Collections.singletonMap(memberId, 59L), staleSinkEvents::add, null);
    assertThat(staleReplayed).isEmpty();
    assertThat(staleSinkEvents).isEmpty();
    assertThat(service.isResyncRequired(bucketId2, memberId)).isTrue();
    assertThat(service.getReplayFloorResyncCount()).isEqualTo(1L);
    assertThat(service.getDispatcher().getRegisteredCheckpointSubscribers())
        .doesNotContain("sub-stale");

    // (c) Empty |S_healthy| == 0 AND |S| == 0 cleanly compacts tail and advances V_floor to V_S
    service.unregisterSubscription("sub-fast");
    service.unregisterSubscription("sub-lagging");
    service.unregisterSubscriberForCheckpoint("sub-fast");
    service.unregisterSubscriberForCheckpoint("sub-lagging");
    assertThat(service.getReplayFloorVersion(bucketId2, memberId)).isEqualTo(70L);
    assertThat(service.getDispatcher().getTailSize(bucketId2)).isZero();
  }

  @Test
  public void multiSubscriptionRepeatedKeyPromotionCoveringHeartbeatAndLaggingReconnect()
      throws Exception {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService secondary = new ContinuousVectorQueryService(4);
    primary.setHeartbeatIntervalEvents(4);
    secondary.setHeartbeatIntervalEvents(4);
    primary.registerSubscription("sub-A", vec, 0.90f);
    primary.registerSubscription("sub-B", vec, 0.90f);
    secondary.registerSubscription("sub-A", vec, 0.90f);
    secondary.registerSubscription("sub-B", vec, 0.90f);

    int bucketId = 24;
    String memberP = "srv-multi-P";
    String memberS = "srv-multi-S";

    // Consumer 1 shares ONE IdempotentRvvConsumer + DurableDeliveryStore across sub-A and sub-B
    // to prove EventDeliveryId (subId, b, m, v) never collides across subscriptions on one
    // mutation, and covering HB(64) cannot retire sub-B's delayed v=63 match before
    // admission/commit
    RvvClientGate gate1 = new RvvClientGate();
    gate1.registerSubscription("sub-A");
    gate1.registerSubscription("sub-B");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store1 =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> applied1 = new CopyOnWriteArrayList<>();
    CountDownLatch subBV63InFlight = new CountDownLatch(1);
    CountDownLatch releaseSubBV63 = new CountDownLatch(1);
    IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, store1, (ev, id) -> {
      if ("sub-B".equals(ev.getSubscriptionId()) && memberP.equals(ev.getMemberId())
          && ev.getRegionVersion() == 63L) {
        subBV63InFlight.countDown();
        try {
          releaseSubBV63.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      applied1.add(id);
    });

    // Consumer 2 is a lagging subscriber that disconnects after v=63 and reconnects after failover
    // in the V_floor=60 <= V_client=63 < V_ckpt=64 window!
    RvvClientGate gate2 = new RvvClientGate();
    gate2.registerSubscription("sub-A");
    gate2.registerSubscription("sub-B");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store2 =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> applied2 = new CopyOnWriteArrayList<>();
    IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, store2,
        (ev, id) -> applied2.add(id));

    primary.addEventSink(consumer1);
    primary.addEventSink(consumer2);

    // Phase 1a: v=1..62 overwriting ONLY 4 hot keys ("hot-0".."hot-3"), matching BOTH sub-A & sub-B
    Set<IdempotentRvvConsumer.EventDeliveryId> expectedIds = new HashSet<>();
    for (long v = 1L; v <= 62L; v++) {
      String key = "hot-" + (v % 4L);
      expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-A", bucketId, memberP, v));
      expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-B", bucketId, memberP, v));
      primary.onBucketMutation(bucketId, memberP, v, key, vec, true);
      secondary.onBucketMutation(bucketId, memberP, v, key, vec, false);
    }
    assertThat(applied1).hasSize(124);
    assertThat(applied2).hasSize(124);

    // Compact V_floor=60 on both primary and secondary, and replicate logical V_ckpt=64 while
    // retaining [61..68] in the tail (V_floor=60 < V_ckpt=64)
    primary.acknowledgeCheckpoint(bucketId, memberP, 60L);
    secondary.acknowledgeCheckpoint(bucketId, memberP, 60L);
    primary.recordReplicatedCheckpoint(bucketId, memberP, 64L);
    secondary.recordReplicatedCheckpoint(bucketId, memberP, 64L);

    // Phase 1b: v=63 executes on background thread so consumer1 holds sub-B v=63 in flight while
    // sub-A v=63 completes cleanly and covering HB(64) arrives concurrently!
    expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-A", bucketId, memberP, 63L));
    expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-B", bucketId, memberP, 63L));
    Thread v63Thread = new Thread(
        () -> primary.onBucketMutation(bucketId, memberP, 63L, "hot-3", vec, true),
        "multi-sub-v63-inflight");
    v63Thread.start();
    assertThat(subBV63InFlight.await(10, TimeUnit.SECONDS)).isTrue();
    secondary.onBucketMutation(bucketId, memberP, 63L, "hot-3", vec, false);

    // Covering heartbeat HB(63) arrives on consumer1 while sub-B v=63 is STILL PENDING!
    // (In FIFO server dispatch, a covering HB(v) follows all matches of version v.)
    consumer1.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberP, 63L,
        System.currentTimeMillis()));
    // sub-B MUST stay pinned at 62 (never retired by covering HB(63)!), while sub-A is independent
    assertThat(store1.getCommittedWatermark("sub-B", bucketId, memberP)).isEqualTo(62L);
    assertThat(store1.getCommittedWatermark("sub-A", bucketId, memberP)).isEqualTo(63L);
    assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberP, 62L);

    // Release sub-B v=63 and detach both consumers before primary crashes during v=64..68
    releaseSubBV63.countDown();
    v63Thread.join(10_000L);
    primary.removeEventSink(consumer1);
    primary.removeEventSink(consumer2);

    // Phase 1c: v=64..68 (same 4 hot keys!) on primary + secondary; v=64 triggers HB(64)
    List<RvvMonotonicVectorDispatcher.TailMutation> coalescedSnapshot = new ArrayList<>();
    for (long v = 64L; v <= 68L; v++) {
      String key = "hot-" + (v % 4L);
      expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-A", bucketId, memberP, v));
      expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-B", bucketId, memberP, v));
      primary.onBucketMutation(bucketId, memberP, v, key, vec, true);
      secondary.onBucketMutation(bucketId, memberP, v, key, vec, false);
      if (v >= 65L) {
        coalescedSnapshot.add(new RvvMonotonicVectorDispatcher.TailMutation(key, vec, bucketId,
            memberP, v, (int) v, System.currentTimeMillis()));
      }
    }

    // Phase 2: Primary crashes -> secondary promotes (with V_floor=60, V_ckpt=64, tail=[61..68])
    // and processes 8 more repeated-key updates on m_S BEFORE lagging consumers reconnect!
    secondary.getDispatcher().onPrimaryPromotion(bucketId, coalescedSnapshot);
    for (long v = 1L; v <= 8L; v++) {
      String key = "hot-" + (v % 4L);
      expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-A", bucketId, memberS, v));
      expectedIds.add(new IdempotentRvvConsumer.EventDeliveryId("sub-B", bucketId, memberS, v));
      secondary.onBucketMutation(bucketId, memberS, v, key, vec, true);
    }

    // Phase 3: Both consumers reconnect via prepareForReconnect -> admitAndReplayForReconnect!
    // Consumer 2 presents V_client=63 in V_floor=60 <= 63 < V_ckpt=64 -> MUST receive v=64!
    Map<String, Long> hw1 = consumer1.prepareForReconnect(bucketId);
    Map<String, Long> hw2 = consumer2.prepareForReconnect(bucketId);
    assertThat(hw2).containsEntry(memberP, 63L);

    secondary.admitAndReplayForReconnect("consumer-1", bucketId, hw1, consumer1, null);
    secondary.admitAndReplayForReconnect("consumer-2", bucketId, hw2, consumer2, null);

    // Exact 152/152 (subId, b, m, v) effects on BOTH consumers, 0 misses, 0 duplicates, 0 resync!
    assertThat(expectedIds).hasSize(152);
    assertThat(applied1).containsExactlyInAnyOrderElementsOf(expectedIds).doesNotHaveDuplicates();
    assertThat(applied2).containsExactlyInAnyOrderElementsOf(expectedIds).doesNotHaveDuplicates();
    assertThat(applied2).contains(
        new IdempotentRvvConsumer.EventDeliveryId("sub-A", bucketId, memberP, 64L),
        new IdempotentRvvConsumer.EventDeliveryId("sub-B", bucketId, memberP, 64L));
    assertThat(secondary.isResyncRequired(bucketId, memberP)).isFalse();
    assertThat(secondary.isResyncRequired(bucketId, memberS)).isFalse();

    // Verify stale subscriber at V_client=59 < V_floor=60 is rejected immediately
    assertThat(secondary.admitAndReplayForReconnect("stale-sub", bucketId,
        Collections.singletonMap(memberP, 59L))).isEmpty();
    assertThat(secondary.isResyncRequired(bucketId, memberP)).isTrue();
  }

  @Test
  public void tailOverflowAtomicallyEvictsLaggingSubscribersAndPreservesFloorLeqCheckpoint() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 8;

    // Case A: Non-empty surviving S_healthy' (sub-fast at 6 survives, sub-slow at 2 evicted)
    ChordalVoronoiRouter routerA = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dispA = new RvvMonotonicVectorDispatcher(routerA, cTail);
    ContinuousVectorQueryService svcA = new ContinuousVectorQueryService(routerA, dispA);
    svcA.registerSubscription("sub-fast", vec, 0.90f);
    svcA.registerSubscription("sub-slow", vec, 0.90f);
    svcA.registerSubscriberForCheckpoint("sub-fast");
    svcA.registerSubscriberForCheckpoint("sub-slow");

    int bucketA = 25;
    String memberA = "srv-ovf-a";
    for (long v = 1L; v <= 6L; v++) {
      svcA.onBucketMutation(bucketA, memberA, v, "ka-" + v, vec, true);
    }
    svcA.acknowledgeSubscriberCheckpoint("sub-fast", bucketA, memberA, 6L);
    svcA.acknowledgeSubscriberCheckpoint("sub-slow", bucketA, memberA, 2L);
    assertThat(svcA.getReplayFloorVersion(bucketA, memberA)).isEqualTo(2L);
    assertThat(svcA.getCheckpointVersion(bucketA, memberA)).isEqualTo(2L);

    // Mutations v=7..11 overflow v=3 (V_floor bumps to 3 > sub-slow's 2):
    // atomically evicts sub-slow from S_healthy into resyncRequired and recomputes
    // V_ckpt = max(V_floor, min_{S_healthy'}) = 6 (V_floor == 6 <= V_ckpt == 6)!
    for (long v = 7L; v <= 11L; v++) {
      svcA.onBucketMutation(bucketA, memberA, v, "ka-" + v, vec, true);
      assertThat(svcA.getReplayFloorVersion(bucketA, memberA))
          .isLessThanOrEqualTo(svcA.getCheckpointVersion(bucketA, memberA));
    }
    assertThat(svcA.isResyncRequired(bucketA, memberA)).isTrue();
    assertThat(svcA.isSubscriberResyncRequired("sub-slow", bucketA, memberA)).isTrue();
    assertThat(svcA.isSubscriberResyncRequired("sub-fast", bucketA, memberA)).isFalse();
    assertThat(dispA.getRegisteredCheckpointSubscribers()).containsExactly("sub-fast");
    assertThat(svcA.getReplayFloorVersion(bucketA, memberA)).isEqualTo(6L);
    assertThat(svcA.getCheckpointVersion(bucketA, memberA)).isEqualTo(6L);
    assertThat(svcA.admitSubscriberForContinuity("sub-slow", bucketA, memberA, 2L)).isFalse();

    // Case B: S_healthy' becomes empty when sole lagging subscriber is evicted ->
    // V_ckpt advances atomically to V_head (V_floor <= V_ckpt) while retaining (V_floor, V_head]
    ChordalVoronoiRouter routerB = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dispB = new RvvMonotonicVectorDispatcher(routerB, cTail);
    ContinuousVectorQueryService svcB = new ContinuousVectorQueryService(routerB, dispB);
    svcB.registerSubscription("sub-slow", vec, 0.90f);
    svcB.registerSubscriberForCheckpoint("sub-slow");

    int bucketB = 26;
    String memberB = "srv-ovf-b";
    for (long v = 1L; v <= 11L; v++) {
      svcB.onBucketMutation(bucketB, memberB, v, "kb-" + v, vec, true);
      if (v == 2L) {
        svcB.acknowledgeSubscriberCheckpoint("sub-slow", bucketB, memberB, 2L);
      }
      assertThat(svcB.getReplayFloorVersion(bucketB, memberB))
          .isLessThanOrEqualTo(svcB.getCheckpointVersion(bucketB, memberB));
    }
    assertThat(dispB.getRegisteredCheckpointSubscribers()).isEmpty();
    assertThat(svcB.isSubscriberResyncRequired("sub-slow", bucketB, memberB)).isTrue();
    assertThat(svcB.getReplayFloorVersion(bucketB, memberB)).isEqualTo(3L);
    assertThat(svcB.getCheckpointVersion(bucketB, memberB)).isEqualTo(11L);
    assertThat(dispB.getTailSize(bucketB)).isEqualTo(cTail);
    assertThat(svcB.admitAndReplayForReconnect("sub-slow", bucketB,
        Collections.singletonMap(memberB, 2L))).isEmpty();

    // Caught-up subscriber (V_client=5 >= V_floor=3) re-admits cleanly and replays [6..11]
    List<ContinuousVectorEvent> replayed = svcB.admitAndReplayForReconnect("sub-caught-up",
        bucketB, Collections.singletonMap(memberB, 5L));
    assertThat(replayed).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(6L, 7L, 8L, 9L, 10L, 11L);
    assertThat(dispB.getRegisteredCheckpointSubscribers()).containsExactly("sub-caught-up");
  }

  @Test
  public void disconnectBetweenMatchBatchAndCoveringHeartbeatCannotAdvanceWatermarkPastDroppedMatch() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(4);
    server.registerSubscription("sub-A", vec, 0.90f);
    server.registerSubscription("sub-B", vec, 0.90f);

    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-A");
    gate.registerSubscription("sub-B");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<IdempotentRvvConsumer.EventDeliveryId> applied = new ArrayList<>();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store,
        (ev, id) -> applied.add(id));

    int bucketId = 27;
    String memberId = "srv-session-fence";
    long session1 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(session1).isEqualTo(1L);
    ContinuousVectorEventSink session1Sink = consumer.createSessionSink(bucketId, session1);

    // Capture server wire events to simulate a transport break between match batch v=4 and HB(4)
    List<ContinuousVectorEvent> wireBuffer = new ArrayList<>();
    ContinuousVectorEventSink capturingSink = ev -> {
      wireBuffer.add(ev);
      if (ev.getRegionVersion() <= 3L) {
        session1Sink.onEvent(ev);
      }
    };
    server.addEventSink(capturingSink);

    for (long v = 1L; v <= 3L; v++) {
      server.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
    }
    assertThat(applied).hasSize(6);
    assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 3L);

    // v=4 generates [match(sub-A, 4), match(sub-B, 4), HB(4)]; disconnect drops the match batch
    // BEFORE it reaches the client!
    server.onBucketMutation(bucketId, memberId, 4L, "k-4", vec, true);
    ContinuousVectorEvent droppedHb4 = wireBuffer.stream()
        .filter(e -> e.isHeartbeat() && e.getRegionVersion() == 4L)
        .findFirst()
        .orElseThrow(AssertionError::new);
    server.removeEventSink(capturingSink);

    // Client detects disconnect and calls prepareForReconnect(bucketId) -> advances sessionEpoch
    // 1->2
    Map<String, Long> clientHw = consumer.prepareForReconnect(bucketId);
    long session2 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(session2).isEqualTo(2L);
    assertThat(clientHw).containsEntry(memberId, 3L);

    // Late covering heartbeat HB(4) from dead session 1 arrives -> MUST be rejected by receiver
    // sessionEpoch fence and MUST NOT advance V_client past 3!
    session1Sink.onEvent(droppedHb4);
    assertThat(consumer.getStaleSessionEventsRejectedCount()).isEqualTo(1L);
    assertThat(store.getCommittedWatermark("sub-A", bucketId, memberId)).isEqualTo(3L);
    assertThat(store.getCommittedWatermark("sub-B", bucketId, memberId)).isEqualTo(3L);
    assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 3L);

    // Reconnect on new session 2 -> server replays (3, 4] strictly matches-before-heartbeat!
    ContinuousVectorEventSink session2Sink = consumer.createSessionSink(bucketId, session2);
    server.admitAndReplayForReconnect("sub-session-client", bucketId, clientHw, session2Sink, null);

    assertThat(applied).hasSize(8).doesNotHaveDuplicates();
    assertThat(applied).contains(
        new IdempotentRvvConsumer.EventDeliveryId("sub-A", bucketId, memberId, 4L),
        new IdempotentRvvConsumer.EventDeliveryId("sub-B", bucketId, memberId, 4L));
    assertThat(store.getCommittedWatermark("sub-A", bucketId, memberId)).isEqualTo(4L);
    assertThat(store.getCommittedWatermark("sub-B", bucketId, memberId)).isEqualTo(4L);
    assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 4L);
  }

  @Test
  public void idleHeartbeatAndFloorToCheckpointReconnectNearCapacityAdvancesCheckpointWithoutOverflow() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 32;
    ChordalVoronoiRouter router = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dispatcher =
        new RvvMonotonicVectorDispatcher(router, cTail, null, 64);
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(router, dispatcher);
    service.registerSubscription("sub-fast", vec, 0.90f);
    service.registerSubscription("sub-lagging", vec, 0.90f);
    service.registerSubscriberForCheckpoint("sub-fast");

    RvvClientGate fastGate = new RvvClientGate();
    fastGate.registerSubscription("sub-fast");
    service.addEventSink(fastGate::tryAccept);

    RvvClientGate lagGate = new RvvClientGate();
    lagGate.registerSubscription("sub-lagging");
    List<ContinuousVectorEvent> lagDelivered = new ArrayList<>();
    lagGate.addListener(ev -> {
      if ("sub-lagging".equals(ev.getSubscriptionId())) {
        lagDelivered.add(ev);
      }
    });
    ContinuousVectorEventSink lagSink = lagGate::tryAccept;
    service.addEventSink(lagSink);

    int bucketId = 28;
    String memberId = "srv-idle-cap";
    for (long v = 1L; v <= 10L; v++) {
      if (v == 9L) {
        service.removeEventSink(lagSink); // sub-lagging disconnects at V_client = 8
      }
      service.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
    }
    assertThat(lagGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(8L);

    // Compact V_floor=6 and advance logical V_ckpt=10 -> retained prefix R_ret = |(6, 10]| = 4
    service.acknowledgeCheckpoint(bucketId, memberId, 6L);
    service.recordReplicatedCheckpoint(bucketId, memberId, 10L);
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isEqualTo(6L);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isEqualTo(10L);
    assertThat(dispatcher.getTailSize(bucketId)).isEqualTo(4);

    // Append 27 more mutations (v=11..37, below H=64 count trigger!) -> total occupancy = 4 + 27 =
    // 31 == C_tail - 1 with 0 overflow!
    long v0 = 11L;
    for (long v = v0; v <= 37L; v++) {
      service.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
    }
    assertThat(dispatcher.getTailSize(bucketId)).isEqualTo(cTail - 1);
    assertThat(dispatcher.getTailOverflowCount()).isZero();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();

    // Flush idle heartbeat covering v=37 (>= v0=11) while tail is at C_tail - 1 and reconnect
    // sub-lagging at V_client=8 in V_floor=6 < V_client=8 < V_ckpt=10!
    long hbBefore = dispatcher.getTotalHeartbeatsDispatched();
    int flushed = service.flushIdleHeartbeats(System.currentTimeMillis() + 500L, 100L);
    assertThat(flushed).isEqualTo(1);
    assertThat(dispatcher.getTotalHeartbeatsDispatched()).isEqualTo(hbBefore + 1L);
    assertThat(fastGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(37L);

    service.admitAndReplayForReconnect("sub-lagging", bucketId,
        Collections.singletonMap(memberId, 8L), lagSink, null);
    assertThat(lagDelivered).hasSize(37);
    assertThat(lagDelivered).extracting(ContinuousVectorEvent::getRegionVersion)
        .contains(9L, 10L, 11L, 37L)
        .doesNotHaveDuplicates();
    assertThat(lagGate.getSafeCheckpointVersion(bucketId, memberId)).isEqualTo(37L);

    // Both healthy subscribers ACK covering heartbeat v=37 -> V_ckpt >= v0 (37), V_floor=37,
    // tailSize=0, 0 overflow!
    service.acknowledgeSubscriberCheckpoint("sub-fast", bucketId, memberId, 37L);
    service.acknowledgeSubscriberCheckpoint("sub-lagging", bucketId, memberId, 37L);
    assertThat(service.getCheckpointVersion(bucketId, memberId)).isGreaterThanOrEqualTo(v0)
        .isEqualTo(37L);
    assertThat(service.getReplayFloorVersion(bucketId, memberId)).isEqualTo(37L);
    assertThat(dispatcher.getTailSize(bucketId)).isZero();
    assertThat(dispatcher.getTailOverflowCount()).isZero();
    assertThat(service.isResyncRequired(bucketId, memberId)).isFalse();
  }

  @Test
  public void reconnectAfterCompactionAndPromotionNearCapacityWithLaggingSubscriberAndHeartbeat() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 32;

    // Part (i): Compaction up to V_ckpt=64 atomically advances V_floor=64 (and replicates
    // (V_floor=64, V_ckpt=64) to secondary) -> after primary crash + promotion, a returning
    // subscriber at V_client=63 < V_floor=64 is IMMEDIATELY rejected into resyncRequired!
    ChordalVoronoiRouter rSec1 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSec1 = new RvvMonotonicVectorDispatcher(rSec1, cTail, null, 64);
    ContinuousVectorQueryService sec1 = new ContinuousVectorQueryService(rSec1, dSec1);
    sec1.registerSubscription("sub-lagging", vec, 0.90f);
    int b1 = 29;
    String mP1 = "srv-compact-P1";
    for (long v = 1L; v <= 68L; v++) {
      sec1.onBucketMutation(b1, mP1, v, "k1-" + v, vec, false);
      if (v == 60L) {
        sec1.applyReplicatedFloorAndCheckpoint(b1, mP1, 60L, 64L);
      }
    }
    assertThat(sec1.compactUpToCheckpoint(b1, mP1)).isEqualTo(64L);
    assertThat(sec1.getReplayFloorVersion(b1, mP1)).isEqualTo(64L);
    assertThat(sec1.getCheckpointVersion(b1, mP1)).isEqualTo(64L);
    assertThat(dSec1.getTailSize(b1)).isEqualTo(4); // [65..68]

    sec1.onPrimaryPromotion(b1);
    List<ContinuousVectorEvent> staleReplay = sec1.admitAndReplayForReconnect("sub-lagging", b1,
        Collections.singletonMap(mP1, 63L));
    assertThat(staleReplay).isEmpty();
    assertThat(sec1.isResyncRequired(b1, mP1)).isTrue();
    assertThat(sec1.isSubscriberResyncRequired("sub-lagging", b1, mP1)).isTrue();
    assertThat(dSec1.getRegisteredCheckpointSubscribers()).doesNotContain("sub-lagging");

    // Part (ii): Uncompacted V_floor=60 <= V_client=63 < V_ckpt=64 replicated to secondary near
    // capacity (C_tail - 1 = 31 retained entries [61..91]) + promotion + concurrent heartbeat +
    // compactUpToCheckpoint -> admission lower-pins V_ckpt = min(64, 63) = 63 BEFORE lock release,
    // protecting [64..91] from compaction and delivering every version [64..91] with 0 overflow!
    ChordalVoronoiRouter rPrim2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dPrim2 = new RvvMonotonicVectorDispatcher(rPrim2, cTail, null, 64);
    ContinuousVectorQueryService prim2 = new ContinuousVectorQueryService(rPrim2, dPrim2);

    ChordalVoronoiRouter rSec2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSec2 = new RvvMonotonicVectorDispatcher(rSec2, cTail, null, 64);
    ContinuousVectorQueryService sec2 = new ContinuousVectorQueryService(rSec2, dSec2);

    prim2.registerSubscription("sub-fast", vec, 0.90f);
    prim2.registerSubscription("sub-lagging", vec, 0.90f);
    sec2.registerSubscription("sub-fast", vec, 0.90f);
    sec2.registerSubscription("sub-lagging", vec, 0.90f);
    sec2.registerSubscriberForCheckpoint("sub-fast");

    RvvClientGate lagGate = new RvvClientGate();
    lagGate.registerSubscription("sub-lagging");
    List<ContinuousVectorEvent> lagDelivered = new ArrayList<>();
    lagGate.addListener(ev -> {
      if ("sub-lagging".equals(ev.getSubscriptionId())) {
        lagDelivered.add(ev);
      }
    });
    ContinuousVectorEventSink lagSink = lagGate::tryAccept;
    prim2.addEventSink(lagSink);

    int b2 = 30;
    String mP2 = "srv-compact-P2";
    for (long v = 1L; v <= 91L; v++) {
      if (v == 64L) {
        prim2.removeEventSink(lagSink); // sub-lagging disconnects at V_client=63
      }
      prim2.onBucketMutation(b2, mP2, v, "k2-" + v, vec, true);
      sec2.onBucketMutation(b2, mP2, v, "k2-" + v, vec, false);
      if (v == 30L) {
        prim2.applyReplicatedFloorAndCheckpoint(b2, mP2, 30L, 30L);
        sec2.applyReplicatedFloorAndCheckpoint(b2, mP2, 30L, 30L);
      } else if (v == 60L) {
        prim2.applyReplicatedFloorAndCheckpoint(b2, mP2, 60L, 64L);
        sec2.applyReplicatedFloorAndCheckpoint(b2, mP2, 60L, 64L);
      }
    }
    assertThat(lagGate.getSafeCheckpointVersion(b2, mP2)).isEqualTo(63L);
    assertThat(sec2.getReplayFloorVersion(b2, mP2)).isEqualTo(60L);
    assertThat(sec2.getCheckpointVersion(b2, mP2)).isEqualTo(64L);
    assertThat(dSec2.getTailSize(b2)).isEqualTo(cTail - 1); // [61..91] = 31 entries
    assertThat(dSec2.getTailOverflowCount()).isZero();

    // Secondary promotes to primary near C_tail - 1 and flushes a concurrent idle heartbeat
    sec2.onPrimaryPromotion(b2);
    int flushed = sec2.flushIdleHeartbeats(System.currentTimeMillis() + 500L, 100L);
    assertThat(flushed).isGreaterThanOrEqualTo(0);

    // Admit sub-lagging at V_client=63 -> lower-pins V_ckpt = min(64, 63) = 63 so
    // compactUpToCheckpoint CANNOT remove version 64!
    List<ContinuousVectorEvent> replayed = sec2.admitAndReplayForReconnect("sub-lagging", b2,
        Collections.singletonMap(mP2, 63L), lagSink, null);
    assertThat(sec2.getCheckpointVersion(b2, mP2)).isEqualTo(63L);
    assertThat(sec2.compactUpToCheckpoint(b2, mP2)).isEqualTo(63L);
    assertThat(sec2.getReplayFloorVersion(b2, mP2)).isEqualTo(63L);
    assertThat(dSec2.getTailSize(b2)).isEqualTo(28); // [64..91] protected and intact!

    assertThat(replayed).filteredOn(e -> "sub-lagging".equals(e.getSubscriptionId()))
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .contains(64L, 65L, 91L)
        .hasSize(28);
    assertThat(lagDelivered).hasSize(91);
    assertThat(lagDelivered).extracting(ContinuousVectorEvent::getRegionVersion)
        .doesNotHaveDuplicates();
    assertThat(lagGate.getSafeCheckpointVersion(b2, mP2)).isEqualTo(91L);

    // Both healthy subscribers ACK 91 -> V_ckpt=91, V_floor=91, tailSize=0, 0 overflow, 0 resync
    sec2.acknowledgeSubscriberCheckpoint("sub-fast", b2, mP2, 91L);
    sec2.acknowledgeSubscriberCheckpoint("sub-lagging", b2, mP2, 91L);
    assertThat(sec2.getCheckpointVersion(b2, mP2)).isEqualTo(91L);
    assertThat(sec2.getReplayFloorVersion(b2, mP2)).isEqualTo(91L);
    assertThat(dSec2.getTailSize(b2)).isZero();
    assertThat(dSec2.getTailOverflowCount()).isZero();
    assertThat(sec2.isResyncRequired(b2, mP2)).isFalse();
  }

  @Test
  public void reconnectWithActiveHoldbackGapConcurrentArrivalAndCrashDuringLowerPinPreservesContiguousHandoff() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 64;

    // Part (a): Live primary has active holdback gap (v=64 missing, v=65 held in holdback).
    // V_recv = 65, V_contig = 63. Reconnect at V_client=61 MUST choose V_S = V_contig = 63,
    // replay ONLY [62, 63] + trailing HB(63) (NEVER HB(64) or 65), lower-pin V_ckpt = 61, and
    // hand off live dispatch cleanly at V_contig + 1 = 64 when v=64 and concurrent v=66 arrive.
    ChordalVoronoiRouter rPrim = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dPrim = new RvvMonotonicVectorDispatcher(rPrim, cTail, null, 64);
    ContinuousVectorQueryService prim = new ContinuousVectorQueryService(rPrim, dPrim);
    prim.registerSubscription("sub-gap", vec, 0.90f);

    RvvClientGate clientGate = new RvvClientGate();
    clientGate.registerSubscription("sub-gap");
    List<ContinuousVectorEvent> delivered = new ArrayList<>();
    clientGate.addListener(ev -> {
      if ("sub-gap".equals(ev.getSubscriptionId())) {
        delivered.add(ev);
      }
    });
    List<ContinuousVectorEvent> wireEvents = new ArrayList<>();
    AtomicBoolean liveAllowed = new AtomicBoolean(true);
    ContinuousVectorEventSink gatedSink = ev -> {
      if (!ev.isReplayed() && !liveAllowed.get()) {
        return;
      }
      wireEvents.add(ev);
      clientGate.tryAccept(ev);
    };
    prim.addEventSink(gatedSink);

    int bucketId = 31;
    String memberP = "srv-gap-P";
    for (long v = 1L; v <= 63L; v++) {
      if (v == 62L) {
        liveAllowed.set(false); // Client disconnects after receiving v=61
      }
      prim.onBucketMutation(bucketId, memberP, v, "kg-" + v, vec, true);
      if (v == 30L) {
        prim.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        prim.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(61L);

    // Inject out-of-order v=65 while v=64 is still missing -> enters holdback
    prim.onBucketMutation(bucketId, memberP, 65L, "kg-65", vec, true);
    assertThat(dPrim.getHoldbackSize(bucketId)).isEqualTo(1);
    assertThat(prim.getReceivedHeadVersion(bucketId, memberP)).isEqualTo(65L);
    assertThat(prim.getContiguousHeadVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(prim.isResyncRequired(bucketId, memberP)).isFalse();

    // Reconnect client at V_client=61 -> replays ONLY [62, 63] + trailing HB(63) (NO HB(64)!)
    int wireBeforeReconnect = wireEvents.size();
    List<ContinuousVectorEvent> replayed = prim.admitAndReplayForReconnect("sub-gap", bucketId,
        Collections.singletonMap(memberP, 61L), gatedSink, () -> liveAllowed.set(true));
    assertThat(liveAllowed.get()).isTrue();
    assertThat(prim.getCheckpointVersion(bucketId, memberP)).isEqualTo(61L);
    assertThat(replayed).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(62L, 63L);
    List<ContinuousVectorEvent> reconnectWire =
        wireEvents.subList(wireBeforeReconnect, wireEvents.size());
    assertDataStrictlyBeforeEqualVersionHeartbeat(reconnectWire);
    assertThat(reconnectWire).filteredOn(ContinuousVectorEvent::isHeartbeat)
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(63L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(63L);

    // Hole v=64 arrives + concurrent v=66 -> contiguous live handoff 64 -> 65 -> 66 with 0 gaps!
    prim.onBucketMutation(bucketId, memberP, 64L, "kg-64", vec, true);
    prim.onBucketMutation(bucketId, memberP, 66L, "kg-66", vec, true);
    assertThat(dPrim.getHoldbackSize(bucketId)).isZero();
    assertThat(prim.getReceivedHeadVersion(bucketId, memberP)).isEqualTo(66L);
    assertThat(prim.getContiguousHeadVersion(bucketId, memberP)).isEqualTo(66L);
    assertThat(delivered).hasSize(66);
    assertThat(delivered).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsSequence(61L, 62L, 63L, 64L, 65L, 66L)
        .doesNotHaveDuplicates();
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(66L);
    assertThat(prim.isResyncRequired(bucketId, memberP)).isFalse();

    // Part (b): Simulated primary crash during lower-pin admission (before lower-pin V_ckpt=61
    // replicated to secondary, so secondary still has V_floor=60, V_ckpt=64 and tail [61..63, 65]).
    ChordalVoronoiRouter rSec = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSec = new RvvMonotonicVectorDispatcher(rSec, cTail, null, 64);
    ContinuousVectorQueryService sec = new ContinuousVectorQueryService(rSec, dSec);
    sec.registerSubscription("sub-gap", vec, 0.90f);
    for (long v = 1L; v <= 63L; v++) {
      sec.onBucketMutation(bucketId, memberP, v, "kg-" + v, vec, false);
      if (v == 30L) {
        sec.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        sec.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }
    sec.onBucketMutation(bucketId, memberP, 65L, "kg-65", vec, false);
    assertThat(sec.getReceivedHeadVersion(bucketId, memberP)).isEqualTo(65L);
    assertThat(sec.getContiguousHeadVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(sec.getReplayFloorVersion(bucketId, memberP)).isEqualTo(60L);
    assertThat(sec.getCheckpointVersion(bucketId, memberP)).isEqualTo(64L);

    // Pre-crash missing v=64 finishes replicating to secondary before promotion, secondary promotes
    // and processes post-promotion m_S=[1, 2]; client retries admission at V_client=61 >=
    // V_floor=60
    sec.onBucketMutation(bucketId, memberP, 64L, "kg-64", vec, false);
    assertThat(sec.getContiguousHeadVersion(bucketId, memberP)).isEqualTo(65L);
    sec.onPrimaryPromotion(bucketId);
    String memberS = "srv-gap-S";
    sec.onBucketMutation(bucketId, memberS, 1L, "ks-1", vec, true);
    sec.onBucketMutation(bucketId, memberS, 2L, "ks-2", vec, true);

    RvvClientGate retryGate = new RvvClientGate();
    retryGate.registerSubscription("sub-gap");
    retryGate.restoreHighWaterVersion("sub-gap", bucketId, memberP, 61L);
    List<ContinuousVectorEvent> retryDelivered = new ArrayList<>();
    retryGate.addListener(ev -> {
      if ("sub-gap".equals(ev.getSubscriptionId())) {
        retryDelivered.add(ev);
      }
    });
    sec.admitAndReplayForReconnect("sub-gap", bucketId,
        Collections.singletonMap(memberP, 61L), retryGate::tryAccept, null);
    assertThat(sec.getCheckpointVersion(bucketId, memberP)).isEqualTo(61L);
    assertThat(retryDelivered).filteredOn(e -> memberP.equals(e.getMemberId()))
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(62L, 63L, 64L, 65L);
    assertThat(retryDelivered).filteredOn(e -> memberS.equals(e.getMemberId()))
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(1L, 2L);
    assertThat(sec.isResyncRequired(bucketId, memberP)).isFalse();
  }

  @Test
  public void oldSessionStagedBatchPausingBeforeExecutionFenceCannotExecuteOutOfOrderAfterReconnect()
      throws Exception {
    int bucketId = 32;
    String memberId = "srv-exec-fence-epoch";
    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-ef");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<Long> appliedVersions = new CopyOnWriteArrayList<>();
    AtomicInteger v3HandlerCount = new AtomicInteger();
    AtomicInteger v5HandlerCount = new AtomicInteger();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store, (ev, id) -> {
      if (ev.getRegionVersion() == 3L) {
        v3HandlerCount.incrementAndGet();
      } else if (ev.getRegionVersion() == 5L) {
        v5HandlerCount.incrementAndGet();
      }
      appliedVersions.add(ev.getRegionVersion());
    });

    long session1 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(session1).isEqualTo(1L);
    ContinuousVectorEventSink session1Sink = consumer.createSessionSink(bucketId, session1);
    session1Sink.onEvent(
        new ContinuousVectorEvent("sub-ef", "k-1", 0.99f, bucketId, memberId, 1L, 1, 100L, false));
    session1Sink.onEvent(
        new ContinuousVectorEvent("sub-ef", "k-2", 0.99f, bucketId, memberId, 2L, 1, 101L, false));
    assertThat(appliedVersions).containsExactly(1L, 2L);

    ExecutorService bg = Executors.newFixedThreadPool(2);
    try {
      // Part (a): Old-session (epoch=1) thread stages v=3 in Phase 1 and pauses right BEFORE
      // acquiring streamExecutionFences. Disconnect + prepareForReconnect retires PENDING v=3 and
      // new session (epoch=2) commits v=4. Released epoch=1 thread MUST reject under execFence!
      CountDownLatch v3BeforeFence = new CountDownLatch(1);
      CountDownLatch releaseV3 = new CountDownLatch(1);
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 3L) {
          v3BeforeFence.countDown();
          try {
            releaseV3.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ContinuousVectorEvent ev3 =
          new ContinuousVectorEvent("sub-ef", "k-3", 0.99f, bucketId, memberId, 3L, 1, 102L, false);
      Future<?> oldSessionV3Task = bg.submit(() -> session1Sink.onEvent(ev3));
      assertThat(v3BeforeFence.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev3)))
          .isTrue();

      // Reconnect advances epoch 1 -> 2, retires v=3 strictly in order, then epoch=2 delivers v=4
      Map<String, Long> hwAfterReconnect1 = consumer.prepareForReconnect(bucketId);
      long session2 = consumer.getActiveSessionEpoch(bucketId);
      assertThat(session2).isEqualTo(2L);
      assertThat(hwAfterReconnect1).containsEntry(memberId, 3L);
      assertThat(v3HandlerCount.get()).isEqualTo(1);
      assertThat(appliedVersions).containsExactly(1L, 2L, 3L);

      ContinuousVectorEventSink session2Sink = consumer.createSessionSink(bucketId, session2);
      session2Sink.onEvent(
          new ContinuousVectorEvent("sub-ef", "k-4", 0.99f, bucketId, memberId, 4L, 1, 103L,
              false));
      assertThat(appliedVersions).containsExactly(1L, 2L, 3L, 4L);

      // Release paused old-session (epoch=1) v=3 thread -> rejected under execFence!
      long staleBeforeA = consumer.getStaleSessionEventsRejectedCount();
      releaseV3.countDown();
      oldSessionV3Task.get(10, TimeUnit.SECONDS);
      assertThat(consumer.getStaleSessionEventsRejectedCount()).isEqualTo(staleBeforeA + 1L);
      assertThat(v3HandlerCount.get()).isEqualTo(1);
      assertThat(appliedVersions).containsExactly(1L, 2L, 3L, 4L);
      assertThat(store.getCommittedWatermark("sub-ef", bucketId, memberId)).isEqualTo(4L);

      // Part (b): Old-session (epoch=2) thread stages v=5 in Phase 1 and pauses right BEFORE
      // execFence; onSessionDisconnect bumps epoch 2 -> 3 BEFORE prepareForReconnect runs (so v=5
      // is still PENDING and NOT yet applied). Released epoch=2 thread MUST still reject under
      // execFence without invoking effectHandler, leaving v=5 for ordered retirement by reconnect!
      CountDownLatch v5BeforeFence = new CountDownLatch(1);
      CountDownLatch releaseV5 = new CountDownLatch(1);
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 5L) {
          v5BeforeFence.countDown();
          try {
            releaseV5.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ContinuousVectorEvent ev5 =
          new ContinuousVectorEvent("sub-ef", "k-5", 0.99f, bucketId, memberId, 5L, 1, 104L, false);
      Future<?> oldSessionV5Task = bg.submit(() -> session2Sink.onEvent(ev5));
      assertThat(v5BeforeFence.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev5)))
          .isTrue();

      long session3 = consumer.onSessionDisconnect(bucketId);
      assertThat(session3).isEqualTo(3L);

      long staleBeforeB = consumer.getStaleSessionEventsRejectedCount();
      releaseV5.countDown();
      oldSessionV5Task.get(10, TimeUnit.SECONDS);
      assertThat(consumer.getStaleSessionEventsRejectedCount()).isEqualTo(staleBeforeB + 1L);
      assertThat(v5HandlerCount.get()).isZero();
      assertThat(appliedVersions).containsExactly(1L, 2L, 3L, 4L);
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev5)))
          .isTrue();

      // Now prepareForReconnect retires PENDING v=5 strictly in order!
      consumer.setBeforeExecutionFenceHookForTest(null);
      Map<String, Long> hwAfterReconnect2 = consumer.prepareForReconnect(bucketId);
      assertThat(hwAfterReconnect2).containsEntry(memberId, 5L);
      assertThat(v5HandlerCount.get()).isEqualTo(1);
      assertThat(appliedVersions).containsExactly(1L, 2L, 3L, 4L, 5L);
      assertThat(store.getCommittedWatermark("sub-ef", bucketId, memberId)).isEqualTo(5L);
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev5)))
          .isFalse();
    } finally {
      consumer.setBeforeExecutionFenceHookForTest(null);
      bg.shutdownNow();
    }
  }

  @Test
  public void holdbackForwardSpanBoundAndDelayedHoleWithContinuingArrivalsAndAgeTriggerNearCapacity() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    // Part (a): Exact default maxHoldbackGap = 128 forward-span bound (v - nextExpected <= 128).
    // With nextExpected = 11 (v=11 missing), v=12..138 (127 entries, span 138 - 11 = 127 <= 128)
    // remain buffered in holdback (B_ooo <= 128, resyncRequired=false); arrival of v=140 (span
    // 140 - 11 = 129 > 128) immediately closes the missing hole at 11 with
    // MAX_HOLDBACK_GAP_EXCEEDED!
    ChordalVoronoiRouter rSpan = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSpan = new RvvMonotonicVectorDispatcher(rSpan, 160, null, 256);
    ContinuousVectorQueryService svcSpan = new ContinuousVectorQueryService(rSpan, dSpan);
    svcSpan.registerSubscription("sub-span", vec, 0.90f);
    assertThat(dSpan.getMaxHoldbackGap())
        .isEqualTo(RvvMonotonicVectorDispatcher.DEFAULT_MAX_HOLDBACK_GAP)
        .isEqualTo(128);

    List<String> spanGaps = new ArrayList<>();
    dSpan.addHoldbackGapListener(
        (b, m, expected, resumed, reason) -> spanGaps
            .add(expected + "->" + resumed + ":" + reason));

    int bSpan = 33;
    String mSpan = "srv-span-128";
    for (long v = 1L; v <= 10L; v++) {
      svcSpan.onBucketMutation(bSpan, mSpan, v, "ks-" + v, vec, true);
    }
    // Missing v=11; ingest v=12..138 -> forward span = 138 - 11 = 127 <= 128, size = 127 <= 128
    for (long v = 12L; v <= 138L; v++) {
      svcSpan.onBucketMutation(bSpan, mSpan, v, "ks-" + v, vec, true);
    }
    assertThat(dSpan.getHoldbackSize(bSpan)).isEqualTo(127);
    assertThat(svcSpan.getReceivedHeadVersion(bSpan, mSpan)).isEqualTo(138L);
    assertThat(svcSpan.getContiguousHeadVersion(bSpan, mSpan)).isEqualTo(10L);
    assertThat(svcSpan.isResyncRequired(bSpan, mSpan)).isFalse();
    assertThat(spanGaps).isEmpty();

    // Arrival of v=140 -> forward span 140 - 11 = 129 > 128 immediately closes gap at 11!
    svcSpan.onBucketMutation(bSpan, mSpan, 140L, "ks-140", vec, true);
    assertThat(spanGaps).containsExactly("11->12:MAX_HOLDBACK_GAP_EXCEEDED");
    assertThat(svcSpan.isResyncRequired(bSpan, mSpan)).isTrue();
    assertThat(dSpan.getHoldbackSize(bSpan)).isEqualTo(1); // only v=140 held behind missing v=139
    assertThat(svcSpan.getContiguousHeadVersion(bSpan, mSpan)).isEqualTo(138L);

    // Part (b): Combined delayed hole + continuing arrivals + age trigger near C_tail = 32.
    int cTail = 32;
    ChordalVoronoiRouter rCap = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dCap = new RvvMonotonicVectorDispatcher(rCap, cTail, null, 64);
    dCap.setMaxHoldbackGap(16);
    dCap.setMaxHoldbackAgeMillis(150L);
    ContinuousVectorQueryService svcCap = new ContinuousVectorQueryService(rCap, dCap);
    svcCap.registerSubscription("sub-cap", vec, 0.90f);
    svcCap.registerSubscriberForCheckpoint("sub-cap");

    RvvClientGate capGate = new RvvClientGate();
    capGate.registerSubscription("sub-cap");
    List<ContinuousVectorEvent> capDelivered = new ArrayList<>();
    capGate.addListener(ev -> {
      if ("sub-cap".equals(ev.getSubscriptionId())) {
        capDelivered.add(ev);
      }
    });
    svcCap.addEventSink(capGate::tryAccept);

    List<String> capGaps = new ArrayList<>();
    dCap.addHoldbackGapListener(
        (b, m, expected, resumed, reason) -> capGaps.add(expected + "->" + resumed + ":" + reason));

    int bCap = 34;
    String mCap = "srv-hole-age-cap";
    for (long v = 1L; v <= 10L; v++) {
      svcCap.onBucketMutation(bCap, mCap, v, "kc-" + v, vec, true);
    }
    svcCap.acknowledgeCheckpoint(bCap, mCap, 6L);
    svcCap.recordReplicatedCheckpoint(bCap, mCap, 10L);
    assertThat(svcCap.getReplayFloorVersion(bCap, mCap)).isEqualTo(6L);
    assertThat(svcCap.getCheckpointVersion(bCap, mCap)).isEqualTo(10L);
    assertThat(dCap.getTailSize(bCap)).isEqualTo(4); // R_ret = |(6, 10]| = 4

    // Delayed hole at v=11 with continuing arrivals v=12..25 (14 held entries, total tail 18 < 32)
    for (long v = 12L; v <= 25L; v++) {
      svcCap.onBucketMutation(bCap, mCap, v, "kc-" + v, vec, true);
    }
    assertThat(dCap.getHoldbackSize(bCap)).isEqualTo(14);
    assertThat(dCap.getTailSize(bCap)).isEqualTo(18);
    assertThat(dCap.getTailOverflowCount()).isZero();
    assertThat(svcCap.getReceivedHeadVersion(bCap, mCap)).isEqualTo(25L);
    assertThat(svcCap.getContiguousHeadVersion(bCap, mCap)).isEqualTo(10L);
    assertThat(svcCap.isResyncRequired(bCap, mCap)).isFalse();

    // Age trigger fires via flushIdleHeartbeats -> closes delayed hole at 11, drains 12..25, and
    // emits covering idle heartbeat for v=25!
    int flushed = svcCap.flushIdleHeartbeats(System.currentTimeMillis() + 500L, 100L);
    assertThat(flushed).isEqualTo(1);
    assertThat(capGaps).containsExactly("11->12:MAX_HOLDBACK_AGE_EXCEEDED");
    assertThat(dCap.getHoldbackSize(bCap)).isZero();
    assertThat(svcCap.isResyncRequired(bCap, mCap)).isTrue();
    assertThat(capGate.getSafeCheckpointVersion(bCap, mCap)).isEqualTo(25L);
    assertThat(capDelivered).hasSize(24); // [1..10] + [12..25]

    // Subscriber ACKs 25 -> V_ckpt = V_floor = 25, tail compacts cleanly to 0 with 0 overflow!
    svcCap.acknowledgeSubscriberCheckpoint("sub-cap", bCap, mCap, 25L);
    assertThat(svcCap.getCheckpointVersion(bCap, mCap)).isEqualTo(25L);
    assertThat(svcCap.getReplayFloorVersion(bCap, mCap)).isEqualTo(25L);
    assertThat(dCap.getTailSize(bCap)).isZero();
    assertThat(dCap.getTailOverflowCount()).isZero();
  }

  @Test
  public void lowerPinDurabilityPointBothCrashSidesAndUncoveredHeartbeatTimerAcrossReconnect() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 32;
    int bucketId = 35;
    String memberP = "srv-durability-P";

    // Part (a): Crash BEFORE lower-pin durability point (replicator throws before reaching backup).
    // ZERO replay batches may be released; promoted backup holding (V_floor=60, V_ckpt=64) that
    // compacts to 64 deterministically rejects V_client=63 into resyncRequired (no silent skip!).
    ChordalVoronoiRouter rPrimA = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dPrimA = new RvvMonotonicVectorDispatcher(rPrimA, cTail, null, 64);
    ContinuousVectorQueryService primA = new ContinuousVectorQueryService(rPrimA, dPrimA);
    ChordalVoronoiRouter rSecA = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSecA = new RvvMonotonicVectorDispatcher(rSecA, cTail, null, 64);
    ContinuousVectorQueryService secA = new ContinuousVectorQueryService(rSecA, dSecA);
    primA.registerSubscription("sub-lag", vec, 0.90f);
    secA.registerSubscription("sub-lag", vec, 0.90f);

    for (long v = 1L; v <= 68L; v++) {
      primA.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, true);
      secA.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, false);
      if (v == 30L) {
        primA.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
        secA.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        primA.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
        secA.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }
    primA.setCheckpointPinReplicator((b, m, sub, floor, ckpt) -> {
      throw new IllegalStateException("simulated crash before lower-pin replication");
    });

    List<ContinuousVectorEvent> abortedWire = new ArrayList<>();
    AtomicBoolean abortedBarrierRan = new AtomicBoolean(false);
    boolean threw = false;
    try {
      primA.admitAndReplayForReconnect("sub-lag", bucketId,
          Collections.singletonMap(memberP, 63L), abortedWire::add,
          () -> abortedBarrierRan.set(true));
    } catch (IllegalStateException expected) {
      threw = true;
    }
    assertThat(threw).isTrue();
    assertThat(abortedWire).isEmpty();
    assertThat(abortedBarrierRan.get()).isFalse();
    assertThat(primA.getCheckpointVersion(bucketId, memberP)).isEqualTo(64L);
    assertThat(secA.getCheckpointVersion(bucketId, memberP)).isEqualTo(64L);

    // Backup promotes and compacts up to its unreplicated V_ckpt=64 -> V_floor advances to 64;
    // returning client at V_client=63 < V_floor=64 deterministically receives resyncRequired!
    secA.onPrimaryPromotion(bucketId);
    assertThat(secA.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(64L);
    assertThat(secA.getReplayFloorVersion(bucketId, memberP)).isEqualTo(64L);
    List<ContinuousVectorEvent> preDurabilityRetry = secA.admitAndReplayForReconnect("sub-lag",
        bucketId, Collections.singletonMap(memberP, 63L));
    assertThat(preDurabilityRetry).isEmpty();
    assertThat(secA.isResyncRequired(bucketId, memberP)).isTrue();
    assertThat(secA.isSubscriberResyncRequired("sub-lag", bucketId, memberP)).isTrue();

    // Part (b): Crash AFTER lower-pin durability point (replicator synchronously persists
    // (V_floor=60, V_ckpt_lowered=63, "sub-lag") on backup strictly BEFORE replay release).
    // Even if promoted backup compacts immediately before client retries, compaction stops at 63
    // and protects version 64 intact!
    ChordalVoronoiRouter rPrimB = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dPrimB = new RvvMonotonicVectorDispatcher(rPrimB, cTail, null, 64);
    ContinuousVectorQueryService primB = new ContinuousVectorQueryService(rPrimB, dPrimB);
    ChordalVoronoiRouter rSecB = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSecB = new RvvMonotonicVectorDispatcher(rSecB, cTail, null, 64);
    ContinuousVectorQueryService secB = new ContinuousVectorQueryService(rSecB, dSecB);
    primB.registerSubscription("sub-lag", vec, 0.90f);
    secB.registerSubscription("sub-lag", vec, 0.90f);

    for (long v = 1L; v <= 68L; v++) {
      primB.onBucketMutation(bucketId, memberP, v, "kb-" + v, vec, true);
      secB.onBucketMutation(bucketId, memberP, v, "kb-" + v, vec, false);
      if (v == 30L) {
        primB.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
        secB.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        primB.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
        secB.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }

    List<String> durabilityOrder = new ArrayList<>();
    primB.setCheckpointPinReplicator((b, m, sub, floor, ckpt) -> {
      secB.applyReplicatedLowerPin(b, m, sub, floor, ckpt);
      durabilityOrder.add("REPLICATED_LOWER_PIN:" + floor + ":" + ckpt);
    });
    primB.admitAndReplayForReconnect("sub-lag", bucketId,
        Collections.singletonMap(memberP, 63L),
        ev -> durabilityOrder
            .add((ev.isHeartbeat() ? "HB:" : "DATA:") + ev.getRegionVersion()),
        null);
    assertThat(durabilityOrder.get(0)).isEqualTo("REPLICATED_LOWER_PIN:60:63");
    assertThat(durabilityOrder).contains("DATA:64", "HB:68");
    assertThat(secB.getReplayFloorVersion(bucketId, memberP)).isEqualTo(60L);
    assertThat(secB.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(dSecB.getRegisteredCheckpointSubscribers()).contains("sub-lag");

    // Primary crashes after durability point -> backup promotes and immediately compacts before
    // client retries: compaction MUST stop at V_ckpt_lowered=63, protecting [64..68]!
    secB.onPrimaryPromotion(bucketId);
    assertThat(secB.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(63L);
    assertThat(secB.getReplayFloorVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(dSecB.getTailSize(bucketId)).isEqualTo(5); // [64..68] intact!

    RvvClientGate retryGate = new RvvClientGate();
    retryGate.registerSubscription("sub-lag");
    retryGate.restoreHighWaterVersion("sub-lag", bucketId, memberP, 63L);
    List<ContinuousVectorEvent> retryDelivered = new ArrayList<>();
    retryGate.addListener(retryDelivered::add);
    secB.admitAndReplayForReconnect("sub-lag", bucketId, Collections.singletonMap(memberP, 63L),
        retryGate::tryAccept, null);
    assertThat(retryDelivered).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 67L, 68L);
    assertThat(secB.isResyncRequired(bucketId, memberP)).isFalse();

    // Part (c): Heartbeat timer (oldestUncoveredMutationTimeMs) preserved across reconnect
    // lower-pin when (V_ckpt, V_contig] is already resident after an earlier heartbeat reset!
    ChordalVoronoiRouter rHb = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dHb = new RvvMonotonicVectorDispatcher(rHb, cTail, null, 64);
    ContinuousVectorQueryService svcHb = new ContinuousVectorQueryService(rHb, dHb);
    svcHb.registerSubscription("sub-lag", vec, 0.90f);
    for (long v = 1L; v <= 68L; v++) {
      svcHb.onBucketMutation(bucketId, memberP, v, "kh-" + v, vec, true);
      if (v == 30L) {
        svcHb.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        svcHb.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }
    long baseNow = System.currentTimeMillis();
    assertThat(svcHb.flushIdleHeartbeats(baseNow + 500L, 100L)).isEqualTo(1);
    assertThat(svcHb.getOldestUncoveredMutationTimeMs(bucketId, memberP)).isZero();
    assertThat(svcHb.flushIdleHeartbeats(baseNow + 1_000L, 100L)).isZero();

    // Unicast reconnect lowers V_ckpt 64 -> 63 while [64..68] is already resident -> MUST
    // initialize oldestUncoveredMutationTimeMs so idle heartbeat fires within Delta_hb!
    svcHb.admitAndReplayForReconnect("sub-lag", bucketId,
        Collections.singletonMap(memberP, 63L), ev -> {
        }, null);
    assertThat(svcHb.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(svcHb.getOldestUncoveredMutationTimeMs(bucketId, memberP)).isGreaterThan(0L);
    assertThat(svcHb.flushIdleHeartbeats(baseNow + 1_500L, 100L)).isEqualTo(1);
    assertThat(svcHb.getOldestUncoveredMutationTimeMs(bucketId, memberP)).isZero();

    // Also verify admitSubscriberForContinuity initializes oldestUncoveredMutationTimeMs when
    // lowering V_ckpt (65 -> 63 with V_floor=63) while [64..68] is already resident!
    svcHb.recordReplicatedCheckpoint(bucketId, memberP, 65L);
    assertThat(svcHb.admitSubscriberForContinuity("sub-lag2", bucketId, memberP, 63L)).isTrue();
    assertThat(svcHb.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(svcHb.getOldestUncoveredMutationTimeMs(bucketId, memberP)).isGreaterThan(0L);
    assertThat(svcHb.flushIdleHeartbeats(baseNow + 2_000L, 100L)).isEqualTo(1);
  }

  @Test
  public void delayedFifoWithNewlyOpenedGapSeparatesEnqueuedAndDispatchedFrontiersNearCapacity() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 208;
    int bucketId = 36;
    String memberP = "srv-delayed-fifo";

    // Manual deferred FIFO executor: batches stay queued undispatched until explicitly drained!
    Queue<Runnable> deferredTasks = new ArrayDeque<>();
    Executor deferredExecutor = deferredTasks::add;

    ChordalVoronoiRouter router = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dispatcher =
        new RvvMonotonicVectorDispatcher(router, cTail, deferredExecutor, 256);
    ContinuousVectorQueryService service = new ContinuousVectorQueryService(router, dispatcher);
    service.registerSubscription("sub-existing", vec, 0.90f);
    service.registerSubscription("sub-reconnect", vec, 0.90f);

    RvvClientGate existingGate = new RvvClientGate();
    existingGate.registerSubscription("sub-existing");
    List<Long> existingDelivered = new ArrayList<>();
    existingGate.addListener(ev -> {
      if ("sub-existing".equals(ev.getSubscriptionId())) {
        existingDelivered.add(ev.getRegionVersion());
      }
    });
    service.addEventSink(existingGate::tryAccept);

    // Ingest v=1..200 while FIFO executor is stalled -> 200 undispatched batches queued!
    for (long v = 1L; v <= 200L; v++) {
      service.onBucketMutation(bucketId, memberP, v, "kf-" + v, vec, true);
    }
    assertThat(service.getPendingDispatchQueueSize(bucketId)).isEqualTo(200);
    assertThat(service.getSinkDispatchedVersion(bucketId, memberP)).isZero(); // V_disp = 0
    assertThat(service.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(200L); // V_enq = 200
    assertThat(service.getReceivedHeadVersion(bucketId, memberP)).isEqualTo(200L); // V_recv = 200
    assertThat(existingDelivered).isEmpty();

    // Newly opened gap: v=202 arrives while v=201 is missing (forward span = 1 <= 128).
    // V_enq MUST remain 200 (NOT dragged down to V_disp = 0!), so physical entries above V_enq
    // are strictly {202} (size 1 <= maxHoldbackGap=128) independent of the 200-batch FIFO backlog!
    service.onBucketMutation(bucketId, memberP, 202L, "kf-202", vec, true);
    assertThat(service.getSinkDispatchedVersion(bucketId, memberP)).isZero();
    assertThat(service.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(200L);
    assertThat(service.getContiguousHeadVersion(bucketId, memberP)).isEqualTo(200L);
    assertThat(service.getReceivedHeadVersion(bucketId, memberP)).isEqualTo(202L);
    assertThat(dispatcher.getHoldbackSize(bucketId)).isEqualTo(1);
    assertThat(dispatcher.getTailSize(bucketId)).isEqualTo(201);
    assertThat(dispatcher.getTailOverflowCount()).isZero();
    assertThat(service.isResyncRequired(bucketId, memberP)).isFalse();

    // Reconnecting subscriber enrolls at V_client=0 while all 200 live batches are still queued:
    // admitAndReplayForReconnect sets V_S = V_enq = 200, enqueuing (0, 200] + HB(200) + barrier
    // strictly ahead of post-enrollment live dispatches starting at V_enq + 1 = 201!
    RvvClientGate reconnectGate = new RvvClientGate();
    reconnectGate.registerSubscription("sub-reconnect");
    List<Long> reconnectDelivered = new ArrayList<>();
    reconnectGate.addListener(ev -> {
      if ("sub-reconnect".equals(ev.getSubscriptionId())) {
        reconnectDelivered.add(ev.getRegionVersion());
      }
    });
    AtomicBoolean liveAllowed = new AtomicBoolean(false);
    ContinuousVectorEventSink reconnectSink = ev -> {
      if (!ev.isReplayed() && !liveAllowed.get()) {
        return;
      }
      reconnectGate.tryAccept(ev);
    };
    service.addEventSink(reconnectSink);
    service.admitAndReplayForReconnect("sub-reconnect", bucketId,
        Collections.singletonMap(memberP, 0L), reconnectSink, () -> liveAllowed.set(true));
    assertThat(liveAllowed.get()).isFalse(); // Barrier queued behind replay on delayed FIFO!

    // Hole v=201 arrives + v=203, then drain the delayed FIFO queue completely
    service.onBucketMutation(bucketId, memberP, 201L, "kf-201", vec, true);
    service.onBucketMutation(bucketId, memberP, 203L, "kf-203", vec, true);
    while (!deferredTasks.isEmpty()) {
      deferredTasks.poll().run();
    }

    assertThat(liveAllowed.get()).isTrue();
    List<Long> expectedAll = new ArrayList<>(203);
    for (long v = 1L; v <= 203L; v++) {
      expectedAll.add(v);
    }
    assertThat(existingDelivered).containsExactlyElementsOf(expectedAll);
    assertThat(reconnectDelivered).containsExactlyElementsOf(expectedAll);
    assertThat(service.getSinkDispatchedVersion(bucketId, memberP)).isEqualTo(203L);
    assertThat(service.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(203L);
    assertThat(service.getReceivedHeadVersion(bucketId, memberP)).isEqualTo(203L);
    assertThat(dispatcher.getHoldbackSize(bucketId)).isZero();
    assertThat(dispatcher.getTailOverflowCount()).isZero();
    assertThat(service.isResyncRequired(bucketId, memberP)).isFalse();
  }

  @Test
  public void orderedPhase2ExecutionDrainsEarlierPendingIntentWhenLaterStagedIntentRacesIntoExecutionFence()
      throws Exception {
    int bucketId = 37;
    String memberId = "srv-ordered-phase2";
    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-ord");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<Long> handlerInvocationSequence = new CopyOnWriteArrayList<>();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store,
        (ev, id) -> handlerInvocationSequence.add(ev.getRegionVersion()));

    long session1 = consumer.getActiveSessionEpoch(bucketId);
    ContinuousVectorEventSink session1Sink = consumer.createSessionSink(bucketId, session1);
    session1Sink.onEvent(
        new ContinuousVectorEvent("sub-ord", "k-1", 0.99f, bucketId, memberId, 1L, 1, 100L, false));
    session1Sink.onEvent(
        new ContinuousVectorEvent("sub-ord", "k-2", 0.99f, bucketId, memberId, 2L, 1, 101L, false));
    assertThat(handlerInvocationSequence).containsExactly(1L, 2L);

    ExecutorService bg = Executors.newFixedThreadPool(2);
    try {
      // Pause Thread A (v=3) strictly after Phase-1 durable staging and before execFence.lock()
      CountDownLatch v3PausedBeforeFence = new CountDownLatch(1);
      CountDownLatch releaseV3 = new CountDownLatch(1);
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 3L) {
          v3PausedBeforeFence.countDown();
          try {
            releaseV3.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ContinuousVectorEvent ev3 = new ContinuousVectorEvent("sub-ord", "k-3", 0.99f, bucketId,
          memberId, 3L, 1, 102L, false);
      ContinuousVectorEvent ev4 = new ContinuousVectorEvent("sub-ord", "k-4", 0.99f, bucketId,
          memberId, 4L, 1, 103L, false);
      Future<?> t3 = bg.submit(() -> session1Sink.onEvent(ev3));
      assertThat(v3PausedBeforeFence.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev3)))
          .isTrue();

      // Thread B stages v=4 and races ahead of paused v=3 into streamExecutionFences:
      // MUST drain pending v=3 FIRST and then execute v=4 -> exact sequence [1, 2, 3, 4]!
      session1Sink.onEvent(ev4);
      assertThat(handlerInvocationSequence).containsExactly(1L, 2L, 3L, 4L);
      assertThat(store.getCommittedWatermark("sub-ord", bucketId, memberId)).isEqualTo(4L);

      // Release paused Thread A (v=3) -> deduplicates cleanly without re-invoking handler!
      releaseV3.countDown();
      t3.get(10, TimeUnit.SECONDS);
      assertThat(handlerInvocationSequence).containsExactly(1L, 2L, 3L, 4L);

      // Also verify cross-reconnect ordering when v=5 and v=6 are both pending and v=6 pauses
      // before execFence: prepareForReconnect retires [5, 6] strictly in order and rejects stale 6
      CountDownLatch v6PausedBeforeFence = new CountDownLatch(1);
      CountDownLatch releaseV6 = new CountDownLatch(1);
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 6L) {
          v6PausedBeforeFence.countDown();
          try {
            releaseV6.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });
      ContinuousVectorEvent ev5 = new ContinuousVectorEvent("sub-ord", "k-5", 0.99f, bucketId,
          memberId, 5L, 1, 104L, false);
      ContinuousVectorEvent ev6 = new ContinuousVectorEvent("sub-ord", "k-6", 0.99f, bucketId,
          memberId, 6L, 1, 105L, false);
      consumer.stagePendingIntent(ev5, session1);
      Future<?> t6 = bg.submit(() -> session1Sink.onEvent(ev6));
      assertThat(v6PausedBeforeFence.await(10, TimeUnit.SECONDS)).isTrue();

      Map<String, Long> hw = consumer.prepareForReconnect(bucketId);
      assertThat(hw).containsEntry(memberId, 6L);
      assertThat(handlerInvocationSequence).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);

      releaseV6.countDown();
      t6.get(10, TimeUnit.SECONDS);
      assertThat(handlerInvocationSequence).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    } finally {
      consumer.setBeforeExecutionFenceHookForTest(null);
      bg.shutdownNow();
    }
  }

  @Test
  public void twoBackupPartialLowerPinApplicationCrashWindowGuaranteesZeroSilentSkipForEveryPromotableSurvivor() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 32;
    int bucketId = 38;
    String memberP = "srv-2backup-P";

    // Primary P + two backups B1, B2 (plus uncompacted clone B2Uncompacted) all start with
    // (V_floor=60, V_ckpt=64) and tail [61..68].
    ChordalVoronoiRouter rP = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP = new RvvMonotonicVectorDispatcher(rP, cTail, null, 64);
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(rP, dP);

    ChordalVoronoiRouter rB1 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB1 = new RvvMonotonicVectorDispatcher(rB1, cTail, null, 64);
    ContinuousVectorQueryService backup1 = new ContinuousVectorQueryService(rB1, dB1);

    ChordalVoronoiRouter rB2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB2 = new RvvMonotonicVectorDispatcher(rB2, cTail, null, 64);
    ContinuousVectorQueryService backup2Compacted = new ContinuousVectorQueryService(rB2, dB2);

    ChordalVoronoiRouter rB2u = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB2u = new RvvMonotonicVectorDispatcher(rB2u, cTail, null, 64);
    ContinuousVectorQueryService backup2Uncompacted = new ContinuousVectorQueryService(rB2u, dB2u);

    for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary, backup1,
        backup2Compacted, backup2Uncompacted}) {
      svc.registerSubscription("sub-lag", vec, 0.90f);
    }
    for (long v = 1L; v <= 68L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "k2b-" + v, vec, true);
      backup1.onBucketMutation(bucketId, memberP, v, "k2b-" + v, vec, false);
      backup2Compacted.onBucketMutation(bucketId, memberP, v, "k2b-" + v, vec, false);
      backup2Uncompacted.onBucketMutation(bucketId, memberP, v, "k2b-" + v, vec, false);
      if (v == 30L) {
        for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary,
            backup1, backup2Compacted, backup2Uncompacted}) {
          svc.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
        }
      } else if (v == 60L) {
        for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary,
            backup1, backup2Compacted, backup2Uncompacted}) {
          svc.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
        }
      }
    }

    // Partial replication crash window: B1 applies lower pin (60, 63), then primary crashes BEFORE
    // B1's ACK reaches primary and BEFORE B2 receives the lower pin!
    primary.setCheckpointPinReplicator((b, m, sub, floor, ckpt) -> {
      backup1.applyReplicatedLowerPin(b, m, sub, floor, ckpt);
      throw new IllegalStateException("primary crashed before B1 ACK and before replicating to B2");
    });

    List<ContinuousVectorEvent> abortedWire = new ArrayList<>();
    boolean crashed = false;
    try {
      primary.admitAndReplayForReconnect("sub-lag", bucketId,
          Collections.singletonMap(memberP, 63L), abortedWire::add, null);
    } catch (IllegalStateException expected) {
      crashed = true;
    }
    assertThat(crashed).isTrue();
    assertThat(abortedWire).isEmpty();
    assertThat(backup1.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(backup2Compacted.getCheckpointVersion(bucketId, memberP)).isEqualTo(64L);
    assertThat(backup2Uncompacted.getCheckpointVersion(bucketId, memberP)).isEqualTo(64L);

    // Delayed old checkpoint (60, 64) arriving at B1 MUST NOT overwrite sub-lag's lower pin 63!
    backup1.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
    assertThat(backup1.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(backup1.getReplayFloorVersion(bucketId, memberP)).isEqualTo(60L);

    // Survivor Outcome 1: B1 is promoted and immediately compacts -> stops at 63, replays [64..68]!
    backup1.onPrimaryPromotion(bucketId);
    assertThat(backup1.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(63L);
    List<ContinuousVectorEvent> b1Replay = backup1.admitAndReplayForReconnect("sub-lag", bucketId,
        Collections.singletonMap(memberP, 63L));
    assertThat(b1Replay).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 67L, 68L);
    assertThat(backup1.isResyncRequired(bucketId, memberP)).isFalse();

    // Survivor Outcome 2: B2 is promoted and compacts to 64 -> deterministically rejects 63 into
    // resyncRequired (zero silent skip)!
    backup2Compacted.onPrimaryPromotion(bucketId);
    assertThat(backup2Compacted.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(64L);
    List<ContinuousVectorEvent> b2CompactedReplay = backup2Compacted.admitAndReplayForReconnect(
        "sub-lag", bucketId, Collections.singletonMap(memberP, 63L));
    assertThat(b2CompactedReplay).isEmpty();
    assertThat(backup2Compacted.isResyncRequired(bucketId, memberP)).isTrue();
    assertThat(backup2Compacted.isSubscriberResyncRequired("sub-lag", bucketId, memberP)).isTrue();

    // Survivor Outcome 3: B2 is promoted WITHOUT compacting (V_floor=60 <= 63) -> re-admits 63,
    // lower-pins V_ckpt=63, and replays [64..68] cleanly with zero silent skip!
    backup2Uncompacted.onPrimaryPromotion(bucketId);
    List<ContinuousVectorEvent> b2UncompactedReplay = backup2Uncompacted.admitAndReplayForReconnect(
        "sub-lag", bucketId, Collections.singletonMap(memberP, 63L));
    assertThat(backup2Uncompacted.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(b2UncompactedReplay).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L, 67L, 68L);
    assertThat(backup2Uncompacted.isResyncRequired(bucketId, memberP)).isFalse();
  }

  @Test
  public void orderedClientIngressPreventsLaterMatchAndHeartbeatFromOvertakingPausedEarlierStaging()
      throws Exception {
    int bucketId = 39;
    String memberId = "srv-ordered-ingress";
    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-ing");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<Long> handlerOrder = new CopyOnWriteArrayList<>();
    class PreStageCrashException extends RuntimeException {
      private static final long serialVersionUID = 1L;
    }

    AtomicBoolean crashV5PreStage = new AtomicBoolean(false);
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store,
        (ev, id) -> handlerOrder.add(ev.getRegionVersion()),
        (phase, ev, id) -> {
          if (phase == IdempotentRvvConsumer.CrashPhase.BEFORE_DURABLE_PENDING_STAGE
              && ev.getRegionVersion() == 5L && crashV5PreStage.get()) {
            throw new PreStageCrashException();
          }
        });

    long session1 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(session1).isEqualTo(1L);
    ContinuousVectorEventSink orderedSink = consumer.createOrderedSessionSink(bucketId, session1);
    orderedSink.onEvent(
        new ContinuousVectorEvent("sub-ing", "k-1", 0.99f, bucketId, memberId, 1L, 1, 100L, false));
    orderedSink.onEvent(
        new ContinuousVectorEvent("sub-ing", "k-2", 0.99f, bucketId, memberId, 2L, 1, 101L, false));
    assertThat(handlerOrder).containsExactly(1L, 2L);
    assertThat(store.getCommittedWatermark("sub-ing", bucketId, memberId)).isEqualTo(2L);

    ExecutorService pool = Executors.newFixedThreadPool(4);
    try {
      // Part (a): Pause frame seq=3 (v=3) strictly BEFORE streamStageLock / durable staging, while
      // frame seq=4 (later match v=4) and frame seq=5 (covering HB(4)) arrive concurrently!
      CountDownLatch v3PausedPreStage = new CountDownLatch(1);
      CountDownLatch releaseV3PreStage = new CountDownLatch(1);
      CountDownLatch v3PausedPreFence = new CountDownLatch(1);
      CountDownLatch releaseV3PreFence = new CountDownLatch(1);
      consumer.setBeforeDurableStageHookForTest((ev, seq) -> {
        if (ev.getRegionVersion() == 3L) {
          v3PausedPreStage.countDown();
          try {
            releaseV3PreStage.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 3L) {
          v3PausedPreFence.countDown();
          try {
            releaseV3PreFence.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ContinuousVectorEvent ev3 =
          new ContinuousVectorEvent("sub-ing", "k-3", 0.99f, bucketId, memberId, 3L, 1, 102L,
              false);
      ContinuousVectorEvent ev4 =
          new ContinuousVectorEvent("sub-ing", "k-4", 0.99f, bucketId, memberId, 4L, 1, 103L,
              false);
      ContinuousVectorEvent hb4 =
          ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 4L, 104L);

      Future<Boolean> f3 = pool.submit(() -> consumer.processOrderedFrame(ev3, session1, 3L));
      assertThat(v3PausedPreStage.await(10, TimeUnit.SECONDS)).isTrue();

      // Fire later match v=4 (seq=4) and covering heartbeat HB(4) (seq=5) while v=3 is paused
      // BEFORE durable staging! Neither may stage, execute, or advance V_client past 2!
      Future<Boolean> f4 = pool.submit(() -> consumer.processOrderedFrame(ev4, session1, 4L));
      Future<Boolean> fHb4 = pool.submit(() -> consumer.processOrderedFrame(hb4, session1, 5L));
      Thread.sleep(100L);
      assertThat(f4.isDone()).isFalse();
      assertThat(fHb4.isDone()).isFalse();
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev4)))
          .isFalse();
      assertThat(handlerOrder).containsExactly(1L, 2L);
      assertThat(store.getCommittedWatermark("sub-ing", bucketId, memberId)).isEqualTo(2L);
      assertThat(gate.getHighWaterVersion("sub-ing", bucketId, memberId)).isEqualTo(2L);

      // Release v=3 from pre-stage pause: v=3 durably stages PENDING(3) FIRST, then pauses before
      // execFence while v=4 races ahead into Phase 2 -> drainPendingBeforeLocked executes [3, 4]
      // strictly in order and HB(4) completes only after [3, 4] are durable!
      releaseV3PreStage.countDown();
      assertThat(v3PausedPreFence.await(10, TimeUnit.SECONDS)).isTrue();
      f4.get(10, TimeUnit.SECONDS);
      fHb4.get(10, TimeUnit.SECONDS);
      assertThat(handlerOrder).containsExactly(1L, 2L, 3L, 4L);
      assertThat(store.getCommittedWatermark("sub-ing", bucketId, memberId)).isEqualTo(4L);

      releaseV3PreFence.countDown();
      f3.get(10, TimeUnit.SECONDS);
      assertThat(handlerOrder).containsExactly(1L, 2L, 3L, 4L);
      assertThat(gate.getHighWaterVersion("sub-ing", bucketId, memberId)).isEqualTo(4L);

      // Part (b): Pre-stage crash on seq=6 (v=5) blocks seq=7 (v=6) and seq=8 (HB(6)); disconnect
      // advances sessionEpoch and wakes blocked waiters cleanly with zero staging or advance!
      consumer.setBeforeDurableStageHookForTest(null);
      consumer.setBeforeExecutionFenceHookForTest(null);
      crashV5PreStage.set(true);
      ContinuousVectorEvent ev5 =
          new ContinuousVectorEvent("sub-ing", "k-5", 0.99f, bucketId, memberId, 5L, 1, 105L,
              false);
      ContinuousVectorEvent ev6 =
          new ContinuousVectorEvent("sub-ing", "k-6", 0.99f, bucketId, memberId, 6L, 1, 106L,
              false);
      ContinuousVectorEvent hb6 =
          ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 6L, 107L);

      boolean preStageCrashed = false;
      try {
        consumer.processOrderedFrame(ev5, session1, 6L);
      } catch (PreStageCrashException expected) {
        preStageCrashed = true;
      }
      assertThat(preStageCrashed).isTrue();
      Future<Boolean> f6 = pool.submit(() -> consumer.processOrderedFrame(ev6, session1, 7L));
      Future<Boolean> fHb6 = pool.submit(() -> consumer.processOrderedFrame(hb6, session1, 8L));
      Thread.sleep(80L);
      assertThat(f6.isDone()).isFalse();
      assertThat(fHb6.isDone()).isFalse();
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev6)))
          .isFalse();
      assertThat(store.getCommittedWatermark("sub-ing", bucketId, memberId)).isEqualTo(4L);

      long staleBefore = consumer.getStaleSessionEventsRejectedCount();
      consumer.onSessionDisconnect(bucketId);
      assertThat(f6.get(10, TimeUnit.SECONDS)).isFalse();
      assertThat(fHb6.get(10, TimeUnit.SECONDS)).isFalse();
      assertThat(consumer.getStaleSessionEventsRejectedCount()).isEqualTo(staleBefore + 2L);
      assertThat(handlerOrder).containsExactly(1L, 2L, 3L, 4L);
      assertThat(store.getCommittedWatermark("sub-ing", bucketId, memberId)).isEqualTo(4L);
    } finally {
      consumer.setBeforeDurableStageHookForTest(null);
      consumer.setBeforeExecutionFenceHookForTest(null);
      pool.shutdownNow();
    }
  }

  @Test
  public void primaryCrashBetweenCountTriggerHeartbeatEnqueueAndDispatchReEmitsHeartbeatOnPromotionWhenArrivalsStop() {
    float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    int bucketId = 40;
    String memberP = "srv-lost-hb-P";

    // Part (a) (R1 M3): H = 4 count-triggered heartbeat queued on stalled primary FIFO; primary
    // crashes BEFORE dispatching HB(4) and ALL arrivals stop! Secondary promotion MUST immediately
    // re-emit covering HB(4) for V_enq=4 > V_ckpt=0 without waiting for any age trigger!
    Queue<Runnable> stalledPrimaryFifo = new ArrayDeque<>();
    ChordalVoronoiRouter rPrim = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dPrim =
        new RvvMonotonicVectorDispatcher(rPrim, 32, stalledPrimaryFifo::add, 4);
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(rPrim, dPrim);
    primary.registerSubscription("sub-zero", queryVec, 0.90f);

    ChordalVoronoiRouter rSec = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dSec = new RvvMonotonicVectorDispatcher(rSec, 32, null, 4);
    ContinuousVectorQueryService secondary = new ContinuousVectorQueryService(rSec, dSec);
    secondary.registerSubscription("sub-zero", queryVec, 0.90f);

    RvvClientGate clientGate = new RvvClientGate();
    clientGate.registerSubscription("sub-zero");
    List<ContinuousVectorEvent> wireHeartbeats = new ArrayList<>();
    ContinuousVectorEventSink sink = ev -> {
      if (ev.isHeartbeat()) {
        wireHeartbeats.add(ev);
      }
      clientGate.tryAccept(ev);
    };
    primary.addEventSink(sink);
    secondary.addEventSink(sink);

    for (long v = 1L; v <= 4L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "nm-" + v, nonMatchVec, true);
      secondary.onBucketMutation(bucketId, memberP, v, "nm-" + v, nonMatchVec, false);
    }
    // Primary's count trigger queued HB(4) onto stalled FIFO, NOT YET dispatched to client!
    assertThat(dPrim.getTotalHeartbeatsDispatched()).isEqualTo(1L);
    assertThat(primary.getPendingDispatchQueueSize(bucketId)).isEqualTo(1);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isZero();
    assertThat(wireHeartbeats).isEmpty();

    // Primary crashes (stalledPrimaryFifo dropped, HB(4) lost!) and arrivals stop completely!
    stalledPrimaryFifo.clear();
    secondary.onPrimaryPromotion(bucketId);

    // Promoted secondary IMMEDIATELY re-emits HB(4) without any age-trigger flush or new writes!
    assertThat(dSec.getTotalHeartbeatsDispatched()).isEqualTo(1L);
    assertThat(wireHeartbeats).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(4L);
    assertThat(clientGate.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(4L);

    // Part (b) (R2 m1): Overflow with open holdback gap and empty S_healthy' MUST keep
    // V_floor <= V_ckpt <= V_enq (NEVER setting V_ckpt = V_recv > V_enq)!
    ChordalVoronoiRouter rOvf = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dOvf = new RvvMonotonicVectorDispatcher(rOvf, 8, null, 64);
    ContinuousVectorQueryService svcOvf = new ContinuousVectorQueryService(rOvf, dOvf);
    svcOvf.registerSubscription("sub-slow", queryVec, 0.90f);
    svcOvf.registerSubscriberForCheckpoint("sub-slow");
    int bOvf = 41;
    String mOvf = "srv-ovf-gap";
    for (long v = 1L; v <= 8L; v++) {
      svcOvf.onBucketMutation(bOvf, mOvf, v, "ko-" + v, queryVec, true);
      if (v == 2L) {
        svcOvf.acknowledgeSubscriberCheckpoint("sub-slow", bOvf, mOvf, 2L);
      }
    }
    // Open gap at v=9 (missing), inject v=10..13 -> triggers overflow while gap is open, evicting
    // sub-slow so S_healthy' becomes empty!
    for (long v = 10L; v <= 13L; v++) {
      svcOvf.onBucketMutation(bOvf, mOvf, v, "ko-" + v, queryVec, true);
      long vFloor = svcOvf.getReplayFloorVersion(bOvf, mOvf);
      long vCkpt = svcOvf.getCheckpointVersion(bOvf, mOvf);
      long vEnq = svcOvf.getEnqueuedHeadVersion(bOvf, mOvf);
      assertThat(vFloor).isLessThanOrEqualTo(vCkpt);
      assertThat(vCkpt).isLessThanOrEqualTo(vEnq);
    }
    assertThat(dOvf.getRegisteredCheckpointSubscribers()).isEmpty();
    assertThat(svcOvf.getReceivedHeadVersion(bOvf, mOvf)).isEqualTo(13L);
    assertThat(svcOvf.getEnqueuedHeadVersion(bOvf, mOvf)).isEqualTo(8L);
    assertThat(svcOvf.getCheckpointVersion(bOvf, mOvf)).isEqualTo(8L);
    assertThat(svcOvf.getReplayFloorVersion(bOvf, mOvf)).isEqualTo(4L);
  }

  @Test
  public void multiReplicaAsymmetricTailOccupancyAfterPartialLowerPinPromotesLargestReplicaWithoutOverflow() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 32;
    int bucketId = 42;
    String memberP = "srv-asym-multi";

    // Primary P + two backups B1, B2 all ingest v=1..84 with replicated (30,30) and (60,64)
    ChordalVoronoiRouter rP = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP = new RvvMonotonicVectorDispatcher(rP, cTail, null, 64);
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(rP, dP);

    ChordalVoronoiRouter rB1 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB1 = new RvvMonotonicVectorDispatcher(rB1, cTail, null, 64);
    ContinuousVectorQueryService backup1 = new ContinuousVectorQueryService(rB1, dB1);

    ChordalVoronoiRouter rB2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB2 = new RvvMonotonicVectorDispatcher(rB2, cTail, null, 64);
    ContinuousVectorQueryService backup2 = new ContinuousVectorQueryService(rB2, dB2);

    for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary, backup1,
        backup2}) {
      svc.registerSubscription("sub-lag", vec, 0.90f);
    }
    for (long v = 1L; v <= 84L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, true);
      backup1.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, false);
      backup2.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, false);
      if (v == 30L) {
        for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary,
            backup1, backup2}) {
          svc.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
        }
      } else if (v == 60L) {
        for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary,
            backup1, backup2}) {
          svc.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
        }
      }
    }

    // Partial lower-pin replication + compaction asymmetry at t_0:
    // P and B1 apply lower pin (60, 63) and compact to 63 -> |tail_P(t_0)| = |tail_{B1}(t_0)| = 21.
    // B2 misses lower pin and remains uncompacted at (60, 64) -> |tail_{B2}(t_0)| = 24 > 21!
    primary.applyReplicatedLowerPin(bucketId, memberP, "sub-lag", 60L, 63L);
    backup1.applyReplicatedLowerPin(bucketId, memberP, "sub-lag", 60L, 63L);
    assertThat(primary.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(63L);
    assertThat(backup1.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(63L);

    int tailP0 = primary.getTailSize(bucketId, memberP);
    int tailB10 = backup1.getTailSize(bucketId, memberP);
    int tailB20 = backup2.getTailSize(bucketId, memberP);
    int maxR0 = Math.max(tailP0, Math.max(tailB10, tailB20));
    assertThat(tailP0).isEqualTo(21);
    assertThat(tailB10).isEqualTo(21);
    assertThat(tailB20).isEqualTo(24);
    assertThat(maxR0).isEqualTo(24);

    // 7 post-t_0 arrivals (v=85..91) satisfy max_r |tail_r(t_0)| + 7 = 24 + 7 = 31 < C_tail = 32!
    for (long v = 85L; v <= 91L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, true);
      backup1.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, false);
      backup2.onBucketMutation(bucketId, memberP, v, "ka-" + v, vec, false);
    }
    assertThat(primary.getTailSize(bucketId, memberP)).isEqualTo(28);
    assertThat(backup1.getTailSize(bucketId, memberP)).isEqualTo(28);
    assertThat(backup2.getTailSize(bucketId, memberP)).isEqualTo(31);
    assertThat(dB2.getTailOverflowCount()).isZero();

    // Both P and B1 fail -> largest-occupancy replica B2 promotes and replays without overflow!
    backup2.onPrimaryPromotion(bucketId);
    assertThat(backup2.getTailSize(bucketId, memberP)).isEqualTo(31).isLessThan(cTail);
    assertThat(dB2.getTailOverflowCount()).isZero();

    List<ContinuousVectorEvent> replayed = backup2.admitAndReplayForReconnect("sub-lag", bucketId,
        Collections.singletonMap(memberP, 63L));
    assertThat(backup2.getCheckpointVersion(bucketId, memberP)).isEqualTo(63L);
    assertThat(replayed).extracting(ContinuousVectorEvent::getRegionVersion)
        .hasSize(28)
        .contains(64L, 84L, 91L);
    assertThat(dB2.getTailOverflowCount()).isZero();
    assertThat(backup2.isResyncRequired(bucketId, memberP)).isFalse();
    // Subsequent compaction is strictly monotone (shrinks tail from 31 -> 28, never increases!)
    assertThat(backup2.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(63L);
    assertThat(backup2.getTailSize(bucketId, memberP)).isEqualTo(28);
  }

  @Test
  public void primaryCrashOnBothSidesOfReplicationBoundaryWithArrivalsStoppedPreservesDurableHeartbeatLiveness() {
    float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    int bucketId = 43;
    String memberP = "srv-durable-t0";

    // Side (i): Primary observes unacked v_0 = V_ckpt + 1 = 5 locally, crashes BEFORE v_0
    // replicates to surviving backup, and ALL arrivals stop -> survivor stays at V_enq = V_ckpt = 4
    // with ZERO phantom heartbeats!
    ChordalVoronoiRouter rP1 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP1 = new RvvMonotonicVectorDispatcher(rP1, 32, null, 64);
    ContinuousVectorQueryService prim1 = new ContinuousVectorQueryService(rP1, dP1);
    ChordalVoronoiRouter rS1 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dS1 = new RvvMonotonicVectorDispatcher(rS1, 32, null, 64);
    ContinuousVectorQueryService sec1 = new ContinuousVectorQueryService(rS1, dS1);
    prim1.registerSubscription("sub-zero", queryVec, 0.90f);
    sec1.registerSubscription("sub-zero", queryVec, 0.90f);

    RvvClientGate gate1 = new RvvClientGate();
    gate1.registerSubscription("sub-zero");
    gate1.restoreHighWaterVersion("sub-zero", bucketId, memberP, 4L);
    List<ContinuousVectorEvent> sec1Heartbeats = new ArrayList<>();
    sec1.addEventSink(ev -> {
      if (ev.isHeartbeat()) {
        sec1Heartbeats.add(ev);
      }
      gate1.tryAccept(ev);
    });

    for (long v = 1L; v <= 4L; v++) {
      prim1.onBucketMutation(bucketId, memberP, v, "k-" + v, nonMatchVec, true);
      sec1.onBucketMutation(bucketId, memberP, v, "k-" + v, nonMatchVec, false);
    }
    prim1.acknowledgeCheckpoint(bucketId, memberP, 4L);
    sec1.acknowledgeCheckpoint(bucketId, memberP, 4L);
    // Unacked v_0 = 5 observed ONLY on primary before crash; never reaches sec1!
    prim1.onBucketMutation(bucketId, memberP, 5L, "k-5-unacked", nonMatchVec, true);
    assertThat(prim1.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(5L);
    assertThat(sec1.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(4L);

    sec1.onPrimaryPromotion(bucketId);
    assertThat(sec1.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(4L);
    assertThat(sec1.getCheckpointVersion(bucketId, memberP)).isEqualTo(4L);
    assertThat(dS1.getTotalHeartbeatsDispatched()).isZero();
    assertThat(sec1Heartbeats).isEmpty();
    assertThat(gate1.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(4L);

    // Side (ii): v_0 = V_ckpt + 1 = 5 replicates into surviving backup (durable boundary t_0:
    // V_enq^{(r)} >= 5 on all promotable replicas), primary crashes BEFORE dispatching v_0/HB(5),
    // and ALL arrivals stop (H=64, NO age-trigger flush) -> promoted survivor IMMEDIATELY emits
    // covering HB(5)!
    Queue<Runnable> stalledFifo = new ArrayDeque<>();
    ChordalVoronoiRouter rP2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP2 =
        new RvvMonotonicVectorDispatcher(rP2, 32, stalledFifo::add, 64);
    ContinuousVectorQueryService prim2 = new ContinuousVectorQueryService(rP2, dP2);
    ChordalVoronoiRouter rS2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dS2 = new RvvMonotonicVectorDispatcher(rS2, 32, null, 64);
    ContinuousVectorQueryService sec2 = new ContinuousVectorQueryService(rS2, dS2);
    prim2.registerSubscription("sub-zero", queryVec, 0.90f);
    sec2.registerSubscription("sub-zero", queryVec, 0.90f);

    RvvClientGate gate2 = new RvvClientGate();
    gate2.registerSubscription("sub-zero");
    gate2.restoreHighWaterVersion("sub-zero", bucketId, memberP, 4L);
    List<ContinuousVectorEvent> sec2Heartbeats = new ArrayList<>();
    sec2.addEventSink(ev -> {
      if (ev.isHeartbeat()) {
        sec2Heartbeats.add(ev);
      }
      gate2.tryAccept(ev);
    });

    for (long v = 1L; v <= 4L; v++) {
      prim2.onBucketMutation(bucketId, memberP, v, "k-" + v, nonMatchVec, true);
      sec2.onBucketMutation(bucketId, memberP, v, "k-" + v, nonMatchVec, false);
    }
    prim2.acknowledgeCheckpoint(bucketId, memberP, 4L);
    sec2.acknowledgeCheckpoint(bucketId, memberP, 4L);
    stalledFifo.clear();

    // Durable replication boundary t_0: v_0 = 5 replicates to sec2 before primary crashes!
    prim2.onBucketMutation(bucketId, memberP, 5L, "k-5-durable", nonMatchVec, true);
    sec2.onBucketMutation(bucketId, memberP, 5L, "k-5-durable", nonMatchVec, false);
    assertThat(sec2.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(5L);
    assertThat(gate2.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(4L);

    stalledFifo.clear(); // Primary crashes before dispatch; ALL arrivals stop!
    sec2.onPrimaryPromotion(bucketId);
    assertThat(dS2.getTotalHeartbeatsDispatched()).isEqualTo(1L);
    assertThat(sec2Heartbeats).extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(5L);
    assertThat(gate2.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(5L);
  }

  @Test
  public void phase2ExecutionLockRechecksAppliedRetiredAndSessionEpochAfterIngressBarrierRelease()
      throws Exception {
    int bucketId = 44;
    String memberId = "srv-phase2-recheck";
    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-p2");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    List<Long> handlerAttemptOrder = new CopyOnWriteArrayList<>();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store,
        (ev, id) -> handlerAttemptOrder.add(ev.getRegionVersion()));

    long session1 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(consumer.processOrderedFrame(
        new ContinuousVectorEvent("sub-p2", "k-1", 0.99f, bucketId, memberId, 1L, 1, 100L, false),
        session1, 1L)).isTrue();
    assertThat(consumer.processOrderedFrame(
        new ContinuousVectorEvent("sub-p2", "k-2", 0.99f, bucketId, memberId, 2L, 1, 101L, false),
        session1, 2L)).isTrue();
    assertThat(handlerAttemptOrder).containsExactly(1L, 2L);

    ExecutorService pool = Executors.newFixedThreadPool(3);
    try {
      // Schedule (i): Worker for v=3 completes durable PENDING staging, releases
      // OrderedIngressBarrier, and pauses strictly BEFORE acquiring execFence.lock() while worker
      // for v=4 passes OrderedIngressBarrier, drains v=3 FIRST, and executes v=4 SECOND!
      CountDownLatch v3PausedPostIngressPreLock = new CountDownLatch(1);
      CountDownLatch releaseV3 = new CountDownLatch(1);
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 3L) {
          v3PausedPostIngressPreLock.countDown();
          try {
            releaseV3.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ContinuousVectorEvent ev3 =
          new ContinuousVectorEvent("sub-p2", "k-3", 0.99f, bucketId, memberId, 3L, 1, 102L, false);
      ContinuousVectorEvent ev4 =
          new ContinuousVectorEvent("sub-p2", "k-4", 0.99f, bucketId, memberId, 4L, 1, 103L, false);
      Future<Boolean> f3 = pool.submit(() -> consumer.processOrderedFrame(ev3, session1, 3L));
      assertThat(v3PausedPostIngressPreLock.await(10, TimeUnit.SECONDS)).isTrue();

      assertThat(consumer.processOrderedFrame(ev4, session1, 4L)).isTrue();
      assertThat(handlerAttemptOrder).containsExactly(1L, 2L, 3L, 4L);
      assertThat(store.getCommittedWatermark("sub-p2", bucketId, memberId)).isEqualTo(4L);

      // Resume paused worker v=3 -> enters execFence, rechecks isAppliedOrRetiredLocked -> returns
      // false with ZERO duplicate handler execution and strictly monotone order [1, 2, 3, 4]!
      long dedupBefore = consumer.getDeduplicatedEffectsCount();
      releaseV3.countDown();
      assertThat(f3.get(10, TimeUnit.SECONDS)).isFalse();
      assertThat(consumer.getDeduplicatedEffectsCount()).isGreaterThan(dedupBefore);
      assertThat(handlerAttemptOrder).containsExactly(1L, 2L, 3L, 4L);

      // Schedule (ii): Worker for v=5 pauses strictly between releasing OrderedIngressBarrier and
      // acquiring execFence.lock() while disconnect advances sessionEpoch 1 -> 2 (before v=5 is
      // retired!) -> resumed worker v=5 rechecks sessionEpoch inside execFence and rejects cleanly!
      CountDownLatch v5PausedPostIngressPreLock = new CountDownLatch(1);
      CountDownLatch releaseV5 = new CountDownLatch(1);
      consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 5L) {
          v5PausedPostIngressPreLock.countDown();
          try {
            releaseV5.await(15, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ContinuousVectorEvent ev5 =
          new ContinuousVectorEvent("sub-p2", "k-5", 0.99f, bucketId, memberId, 5L, 1, 104L, false);
      Future<Boolean> f5 = pool.submit(() -> consumer.processOrderedFrame(ev5, session1, 5L));
      assertThat(v5PausedPostIngressPreLock.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(store.isPendingIntent(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev5)))
          .isTrue();

      long session2 = consumer.onSessionDisconnect(bucketId);
      assertThat(session2).isEqualTo(2L);
      long staleBefore = consumer.getStaleSessionEventsRejectedCount();
      releaseV5.countDown();
      assertThat(f5.get(10, TimeUnit.SECONDS)).isFalse();
      assertThat(consumer.getStaleSessionEventsRejectedCount()).isEqualTo(staleBefore + 1L);
      assertThat(handlerAttemptOrder).containsExactly(1L, 2L, 3L, 4L);

      // Reconnect recovery retires pending v=5 cleanly in strictly monotone order [1..5]
      consumer.setBeforeExecutionFenceHookForTest(null);
      Map<String, Long> hw = consumer.prepareForReconnect(bucketId);
      assertThat(hw).containsEntry(memberId, 5L);
      assertThat(handlerAttemptOrder).containsExactly(1L, 2L, 3L, 4L, 5L);
    } finally {
      consumer.setBeforeExecutionFenceHookForTest(null);
      pool.shutdownNow();
    }
  }

  @Test
  public void reconnectAgainstLowerFloorPrimaryAbortsToResyncRequiredWhenBackupAlreadyCompactedPastClient() {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int cTail = 32;
    int bucketId = 45;
    String memberP = "srv-floor-diverge";

    ChordalVoronoiRouter rP = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP = new RvvMonotonicVectorDispatcher(rP, cTail, null, 64);
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(rP, dP);

    ChordalVoronoiRouter rB = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB = new RvvMonotonicVectorDispatcher(rB, cTail, null, 64);
    ContinuousVectorQueryService backup = new ContinuousVectorQueryService(rB, dB);

    primary.registerSubscription("sub-lag", vec, 0.90f);
    backup.registerSubscription("sub-lag", vec, 0.90f);
    for (long v = 1L; v <= 68L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "kf-" + v, vec, true);
      backup.onBucketMutation(bucketId, memberP, v, "kf-" + v, vec, false);
      if (v == 30L) {
        primary.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
        backup.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        primary.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
        backup.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }

    // Interrupted floor propagation left backup already compacted through V_floor^(B) = 64 while
    // primary still sits at V_floor^(P) = 60!
    assertThat(backup.compactUpToCheckpoint(bucketId, memberP)).isEqualTo(64L);
    assertThat(primary.getReplayFloorVersion(bucketId, memberP)).isEqualTo(60L);
    assertThat(backup.getReplayFloorVersion(bucketId, memberP)).isEqualTo(64L);

    // Primary propagates lowerPin(63) to backup via applyReplicatedLowerPinOrThrow -> backup
    // detects V_floor^(B) = 64 > 63 and aborts primary reconnect atomically to RESYNC_REQUIRED!
    primary.setCheckpointPinReplicator(backup::applyReplicatedLowerPinOrThrow);
    List<ContinuousVectorEvent> wire = new ArrayList<>();
    AtomicBoolean barrierRan = new AtomicBoolean(false);
    List<ContinuousVectorEvent> replayed = primary.admitAndReplayForReconnect("sub-lag", bucketId,
        Collections.singletonMap(memberP, 63L), wire::add, () -> barrierRan.set(true));

    assertThat(replayed).isEmpty();
    assertThat(wire).isEmpty();
    assertThat(barrierRan.get()).isFalse();
    assertThat(primary.isResyncRequired(bucketId, memberP)).isTrue();
    assertThat(primary.isSubscriberResyncRequired("sub-lag", bucketId, memberP)).isTrue();
    assertThat(dP.getRegisteredCheckpointSubscribers()).doesNotContain("sub-lag");
    assertThat(primary.getReplayFloorVersion(bucketId, memberP)).isEqualTo(64L);
    assertThat(backup.isResyncRequired(bucketId, memberP)).isTrue();
    assertThat(backup.isSubscriberResyncRequired("sub-lag", bucketId, memberP)).isTrue();
    assertThat(dB.getRegisteredCheckpointSubscribers()).doesNotContain("sub-lag");

    // Also verify promotion of compacted backup directly triggers deterministic RESYNC_REQUIRED
    backup.onPrimaryPromotion(bucketId);
    assertThat(backup.admitAndReplayForReconnect("sub-lag-2", bucketId,
        Collections.singletonMap(memberP, 63L))).isEmpty();
    assertThat(backup.isSubscriberResyncRequired("sub-lag-2", bucketId, memberP)).isTrue();
  }

  @Test
  public void preT0PartialReplicationCrashAcrossTwoBackupsPromotesB1AndB2InTurnWithArrivalsStopped() {
    float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] nonMatchVec = new float[] {0.0f, 1.0f, 0.0f, 0.0f};
    int bucketId = 46;
    String memberP = "srv-pre-t0-2b";

    ChordalVoronoiRouter rP = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP = new RvvMonotonicVectorDispatcher(rP, 32, null, 64);
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(rP, dP);
    ChordalVoronoiRouter rB1 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB1 = new RvvMonotonicVectorDispatcher(rB1, 32, null, 64);
    ContinuousVectorQueryService backup1 = new ContinuousVectorQueryService(rB1, dB1);
    ChordalVoronoiRouter rB2 = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB2 = new RvvMonotonicVectorDispatcher(rB2, 32, null, 64);
    ContinuousVectorQueryService backup2 = new ContinuousVectorQueryService(rB2, dB2);

    for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary, backup1,
        backup2}) {
      svc.registerSubscription("sub-zero", queryVec, 0.90f);
    }
    for (long v = 1L; v <= 4L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "kp-" + v, nonMatchVec, true);
      backup1.onBucketMutation(bucketId, memberP, v, "kp-" + v, nonMatchVec, false);
      backup2.onBucketMutation(bucketId, memberP, v, "kp-" + v, nonMatchVec, false);
    }
    for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary, backup1,
        backup2}) {
      svc.acknowledgeCheckpoint(bucketId, memberP, 4L);
    }

    // Pre-t_0 partial replication crash in rf=2: unacked v_0 = 5 reaches B1, then primary crashes
    // BEFORE v_0 = 5 reaches B2, and ALL arrivals stop!
    primary.onBucketMutation(bucketId, memberP, 5L, "kp-5-partial", nonMatchVec, true);
    backup1.onBucketMutation(bucketId, memberP, 5L, "kp-5-partial", nonMatchVec, false);
    assertThat(backup1.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(5L);
    assertThat(backup2.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(4L);

    // Outcome A: Promoting B1 retains v_0=5 (V_enq^(B1)=5 > V_ckpt=4) and emits covering HB(5)
    RvvClientGate gateB1 = new RvvClientGate();
    gateB1.registerSubscription("sub-zero");
    gateB1.restoreHighWaterVersion("sub-zero", bucketId, memberP, 4L);
    List<ContinuousVectorEvent> b1Hbs = new ArrayList<>();
    backup1.addEventSink(ev -> {
      if (ev.isHeartbeat()) {
        b1Hbs.add(ev);
      }
      gateB1.tryAccept(ev);
    });
    backup1.onPrimaryPromotion(bucketId);
    assertThat(dB1.getTotalHeartbeatsDispatched()).isEqualTo(1L);
    assertThat(b1Hbs).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(5L);
    assertThat(gateB1.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(5L);

    // Outcome B: Promoting B2 stays at V_enq^(B2) = V_ckpt = 4 and emits ZERO heartbeat
    RvvClientGate gateB2 = new RvvClientGate();
    gateB2.registerSubscription("sub-zero");
    gateB2.restoreHighWaterVersion("sub-zero", bucketId, memberP, 4L);
    List<ContinuousVectorEvent> b2Hbs = new ArrayList<>();
    backup2.addEventSink(ev -> {
      if (ev.isHeartbeat()) {
        b2Hbs.add(ev);
      }
      gateB2.tryAccept(ev);
    });
    backup2.onPrimaryPromotion(bucketId);
    assertThat(dB2.getTotalHeartbeatsDispatched()).isZero();
    assertThat(b2Hbs).isEmpty();
    assertThat(gateB2.getSafeCheckpointVersion(bucketId, memberP)).isEqualTo(4L);
  }

  @Test
  public void disjointPreT0HoldbacksPromotionMergeAndReconnectPreserveUnionCapacityBoundAndMonotoneHeartbeatTimer()
      throws Exception {
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] normVec = VectorSubscription.normalize(vec);
    int cTail = 32;
    int bucketId = 47;
    String memberP = "srv-union-u0";

    ChordalVoronoiRouter rP = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dP = new RvvMonotonicVectorDispatcher(rP, cTail, null, 64);
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(rP, dP);
    ChordalVoronoiRouter rB = new ChordalVoronoiRouter(4);
    RvvMonotonicVectorDispatcher dB = new RvvMonotonicVectorDispatcher(rB, cTail, null, 64);
    ContinuousVectorQueryService backup = new ContinuousVectorQueryService(rB, dB);

    primary.registerSubscription("sub-u0", vec, 0.90f);
    backup.registerSubscription("sub-u0", vec, 0.90f);

    // Both replicas ingest [1..80] with (30, 30) and (60, 64) -> 20 contiguous entries [61..80]
    for (long v = 1L; v <= 80L; v++) {
      primary.onBucketMutation(bucketId, memberP, v, "ku-" + v, vec, true);
      backup.onBucketMutation(bucketId, memberP, v, "ku-" + v, vec, false);
      if (v == 30L) {
        primary.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
        backup.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 30L, 30L);
      } else if (v == 60L) {
        primary.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
        backup.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 60L, 64L);
      }
    }

    // Disjoint pre-t_0 holdback suffixes across replicas (missing v=81):
    // Primary holds {82, 83} (|tail_P(t_0)| = 22); Backup holds {84, 85} (|tail_B(t_0)| = 22).
    // Union occupancy U_0 = |[61..80] U {82, 83, 84, 85}| = 24 > max_r |tail_r(t_0)| = 22!
    primary.onBucketMutation(bucketId, memberP, 82L, "ku-82", vec, true);
    primary.onBucketMutation(bucketId, memberP, 83L, "ku-83", vec, true);
    backup.onBucketMutation(bucketId, memberP, 84L, "ku-84", vec, false);
    backup.onBucketMutation(bucketId, memberP, 85L, "ku-85", vec, false);
    assertThat(primary.getTailSize(bucketId, memberP)).isEqualTo(22);
    assertThat(backup.getTailSize(bucketId, memberP)).isEqualTo(22);

    // Verify monotone oldestUncoveredMutationTimeMs across reconnect lower-pin (NEVER resets
    // forward to now!)
    long timerBefore = primary.getOldestUncoveredMutationTimeMs(bucketId, memberP);
    assertThat(timerBefore).isGreaterThan(0L);
    Thread.sleep(25L);
    primary.admitAndReplayForReconnect("sub-u0", bucketId,
        Collections.singletonMap(memberP, 63L), ev -> {
        }, null);
    long timerAfterReconnect1 = primary.getOldestUncoveredMutationTimeMs(bucketId, memberP);
    assertThat(timerAfterReconnect1).isGreaterThan(0L).isLessThanOrEqualTo(timerBefore);
    Thread.sleep(25L);
    primary.admitAndReplayForReconnect("sub-u0-second", bucketId,
        Collections.singletonMap(memberP, 63L), ev -> {
        }, null);
    long timerAfterReconnect2 = primary.getOldestUncoveredMutationTimeMs(bucketId, memberP);
    assertThat(timerAfterReconnect2).isEqualTo(timerAfterReconnect1);
    // Heartbeat fires strictly on the unpostponed timerAfterReconnect1 deadline!
    assertThat(primary.flushIdleHeartbeats(timerAfterReconnect1 + 100L, 100L)).isEqualTo(1);

    // Backup promotes merging primary's disjoint pre-t_0 entries {82, 83} via collectReplayableTail
    // (total U_0 = 24) + 7 post-t_0 arrivals {81, 86..91} -> U_0 + 7 = 31 < C_tail = 32, 0
    // overflow!
    long tsNow = System.currentTimeMillis();
    List<RvvMonotonicVectorDispatcher.TailMutation> importedPreT0 = java.util.Arrays.asList(
        new RvvMonotonicVectorDispatcher.TailMutation("ku-82", normVec, bucketId, memberP, 82L, 1,
            tsNow),
        new RvvMonotonicVectorDispatcher.TailMutation("ku-83", normVec, bucketId, memberP, 83L, 1,
            tsNow));
    backup.getDispatcher().onPrimaryPromotion(bucketId, importedPreT0);
    assertThat(backup.getTailSize(bucketId, memberP)).isEqualTo(24); // exact union U_0 = 24
    assertThat(dB.getTailOverflowCount()).isZero();

    backup.onBucketMutation(bucketId, memberP, 81L, "ku-81", vec, true);
    for (long v = 86L; v <= 91L; v++) {
      backup.onBucketMutation(bucketId, memberP, v, "ku-" + v, vec, true);
    }
    assertThat(backup.getTailSize(bucketId, memberP)).isEqualTo(31).isLessThan(cTail);
    assertThat(dB.getTailOverflowCount()).isZero();
    assertThat(backup.isResyncRequired(bucketId, memberP)).isFalse();
  }

  /**
   * Proves R1 M3 + R2 M2 (Phase-2 handler path): an old-session worker W1 paused STRICTLY AFTER
   * its final {@code isStaleSessionEpoch} check and STRICTLY BEFORE {@code effectHandler.apply}
   * holds {@code sessionEpochLifecycleLock[bucketId].readLock()} inside {@code execFence}. A
   * concurrent reconnect calling {@code onSessionDisconnect}/{@code prepareForReconnect} blocks on
   * {@code sessionEpochLifecycleLock[bucketId].writeLock()} until W1 finishes and retires; once
   * {@code advanceSessionEpoch} returns, ZERO stale old-session handler (including a racing worker
   * W2 queued before the fence) can execute after the epoch transition, with zero deadlock.
   */
  @Test
  public void sessionEpochBumpSerializesWithPhase2WorkerPausedAfterFinalEpochCheckBeforeHandler()
      throws Exception {
    final int bucketId = 261;
    final String memberId = "member-epoch-phase2";
    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-w1");
    gate.registerSubscription("sub-w2");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();

    List<String> timeline = new CopyOnWriteArrayList<>();
    AtomicInteger w1Calls = new AtomicInteger();
    AtomicInteger w2Calls = new AtomicInteger();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store, (ev, id) -> {
      if ("sub-w1".equals(id.getSubscriptionId())) {
        w1Calls.incrementAndGet();
        timeline.add("W1_EFFECT");
      } else if ("sub-w2".equals(id.getSubscriptionId())) {
        w2Calls.incrementAndGet();
        timeline.add("W2_EFFECT");
      }
    });

    long epoch1 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(epoch1).isEqualTo(1L);

    ContinuousVectorEvent ev1 = new ContinuousVectorEvent("sub-w1", "k1", 0.99f, bucketId,
        memberId, 1L, 1, System.currentTimeMillis(), false);
    ContinuousVectorEvent ev2 = new ContinuousVectorEvent("sub-w2", "k1", 0.99f, bucketId,
        memberId, 1L, 1, System.currentTimeMillis(), false);

    CountDownLatch w1PastEpochCheck = new CountDownLatch(1);
    CountDownLatch releaseW1 = new CountDownLatch(1);
    CountDownLatch w2BeforeFence = new CountDownLatch(1);
    CountDownLatch releaseW2 = new CountDownLatch(1);

    consumer.setAfterPhase2EpochCheckHookForTest((ev, id) -> {
      if ("sub-w1".equals(id.getSubscriptionId())) {
        w1PastEpochCheck.countDown();
        try {
          releaseW1.await(5L, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    });
    consumer.setBeforeExecutionFenceHookForTest((ev, id) -> {
      if ("sub-w2".equals(id.getSubscriptionId())) {
        w2BeforeFence.countDown();
        try {
          releaseW2.await(5L, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    });

    ExecutorService pool = Executors.newFixedThreadPool(3);
    try {
      Future<Boolean> fW1 = pool.submit(() -> consumer.processEvent(ev1, epoch1));
      Future<Boolean> fW2 = pool.submit(() -> consumer.processEvent(ev2, epoch1));
      assertThat(w1PastEpochCheck.await(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(w2BeforeFence.await(5L, TimeUnit.SECONDS)).isTrue();

      // W1 is now paused strictly AFTER its final isStaleSessionEpoch check and BEFORE
      // effectHandler.apply, holding (execFence, sessionEpochLifecycleLock.readLock()).
      // Reconnect thread calls onSessionDisconnect -> MUST block on writeLock until W1 finishes!
      CountDownLatch reconnectStarted = new CountDownLatch(1);
      CountDownLatch epochBumped = new CountDownLatch(1);
      Future<Long> fDisconnect = pool.submit(() -> {
        reconnectStarted.countDown();
        long nextEpoch = consumer.onSessionDisconnect(bucketId);
        timeline.add("EPOCH_BUMPED_TO_" + nextEpoch);
        epochBumped.countDown();
        return nextEpoch;
      });
      assertThat(reconnectStarted.await(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(epochBumped.await(150L, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(consumer.getActiveSessionEpoch(bucketId)).isEqualTo(1L);
      assertThat(w1Calls.get()).isZero();

      // Release W1 -> W1 completes effectHandler + WAL retirement, releases readLock -> ONLY THEN
      // can onSessionDisconnect acquire writeLock and bump sessionEpoch to 2!
      releaseW1.countDown();
      assertThat(fW1.get(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(fDisconnect.get(5L, TimeUnit.SECONDS)).isEqualTo(2L);
      assertThat(consumer.getActiveSessionEpoch(bucketId)).isEqualTo(2L);

      // Now release W2 (old epoch 1): it acquires execFence -> readLock strictly AFTER writeLock
      // released, observes stale epoch 1 != 2, and MUST NOT execute effectHandler!
      releaseW2.countDown();
      assertThat(fW2.get(5L, TimeUnit.SECONDS)).isFalse();

      assertThat(timeline).containsExactly("W1_EFFECT", "EPOCH_BUMPED_TO_2");
      assertThat(w1Calls.get()).isEqualTo(1);
      assertThat(w2Calls.get()).isZero();
      assertThat(consumer.getStaleSessionEventsRejectedCount()).isGreaterThanOrEqualTo(1L);

      // Reconnect recovery drains W2's staged PENDING intent cleanly under the new epoch
      Map<String, Long> clientHw = consumer.prepareForReconnect(bucketId);
      assertThat(w2Calls.get()).isEqualTo(1);
      assertThat(clientHw).containsEntry(memberId, 1L);
    } finally {
      releaseW1.countDown();
      releaseW2.countDown();
      pool.shutdownNow();
    }
  }

  /**
   * Proves R1 M3 + R2 M2 (heartbeat path): an old-session heartbeat worker H1 paused STRICTLY
   * AFTER its final {@code isStaleSessionEpoch} check and STRICTLY BEFORE watermark persistence /
   * {@code gate.tryAccept(hb)} holds {@code sessionEpochLifecycleLock[bucketId].readLock()}. A
   * concurrent {@code advanceSessionEpoch(bucketId)} blocks on {@code writeLock()} until H1
   * completes, and a queued stale heartbeat H2 ({@code HB(v=10)}) is deterministically serialized
   * strictly AFTER the epoch bump and rejected without advancing {@code V_client}.
   */
  @Test
  public void sessionEpochBumpSerializesWithHeartbeatWorkerPausedAfterFinalEpochCheckBeforeCommit()
      throws Exception {
    final int bucketId = 262;
    final String memberId = "member-epoch-hb";
    RvvClientGate gate = new RvvClientGate();
    gate.registerSubscription("sub-hb");
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store, (ev, id) -> {
    });

    long epoch1 = consumer.getActiveSessionEpoch(bucketId);
    assertThat(epoch1).isEqualTo(1L);

    ContinuousVectorEvent hb5 = ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 5L,
        System.currentTimeMillis());
    ContinuousVectorEvent hb10 = ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 10L,
        System.currentTimeMillis());

    List<String> timeline = new CopyOnWriteArrayList<>();
    CountDownLatch hb5PastEpochCheck = new CountDownLatch(1);
    CountDownLatch releaseHb5 = new CountDownLatch(1);
    consumer.setAfterHeartbeatEpochCheckHookForTest((hb, ep) -> {
      if (hb.getRegionVersion() == 5L) {
        hb5PastEpochCheck.countDown();
        try {
          releaseHb5.await(5L, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        timeline.add("HB5_COMMITTING");
      } else {
        timeline.add("UNEXPECTED_STALE_HB_" + hb.getRegionVersion());
      }
    });

    ExecutorService pool = Executors.newFixedThreadPool(3);
    try {
      Future<Boolean> fHb5 = pool.submit(() -> consumer.processEvent(hb5, epoch1));
      assertThat(hb5PastEpochCheck.await(5L, TimeUnit.SECONDS)).isTrue();

      // Start advanceSessionEpoch while H1 is paused post-check/pre-commit: MUST block on writeLock
      CountDownLatch disconnectStarted = new CountDownLatch(1);
      CountDownLatch epochBumped = new CountDownLatch(1);
      Future<Long> fEpochBump = pool.submit(() -> {
        disconnectStarted.countDown();
        long next = consumer.advanceSessionEpoch(bucketId);
        timeline.add("EPOCH_BUMPED_TO_" + next);
        epochBumped.countDown();
        return next;
      });
      assertThat(disconnectStarted.await(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(epochBumped.await(150L, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(consumer.getActiveSessionEpoch(bucketId)).isEqualTo(1L);

      // Launch a second stale heartbeat HB(10) on epoch 1 while advanceSessionEpoch is queued on
      // the fair writeLock -> MUST wait behind writeLock and be rejected!
      Future<Boolean> fHb10 = pool.submit(() -> consumer.processEvent(hb10, epoch1));
      Thread.sleep(50L);
      assertThat(fHb10.isDone()).isFalse();

      // Release H1 -> H1 finishes committing v=5 -> advanceSessionEpoch bumps to 2 -> H2 rejected!
      releaseHb5.countDown();
      assertThat(fHb5.get(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(fEpochBump.get(5L, TimeUnit.SECONDS)).isEqualTo(2L);
      assertThat(fHb10.get(5L, TimeUnit.SECONDS)).isFalse();

      assertThat(timeline).containsExactly("HB5_COMMITTING", "EPOCH_BUMPED_TO_2");
      assertThat(store.getCommittedWatermark("sub-hb", bucketId, memberId)).isEqualTo(5L);
      assertThat(gate.getHighWaterVersion("sub-hb", bucketId, memberId)).isEqualTo(5L);
      assertThat(consumer.getStaleSessionEventsRejectedCount()).isEqualTo(1L);
    } finally {
      releaseHb5.countDown();
      pool.shutdownNow();
    }
  }

  /**
   * Proves R2 M3 (Inherited gap age {@code g_0} near {@code T_gap = 5,000 ms}): when a lower pin
   * or promotion establishes {@code t_0} while an out-of-order holdback entry has already aged
   * {@code g_0 = 4,900 ms} against {@code T_gap = 5,000 ms}, the gap anchor is preserved (not
   * reset). Zero resync occurs when {@code g_0 + Delta_tot < T_gap} ({@code 4,950 < 5,000 ms}),
   * whereas {@code g_0 + Delta_tot >= T_gap} ({@code 5,000 >= 5,000 ms}) deterministically triggers
   * {@code MAX_HOLDBACK_AGE_EXCEEDED} and {@code resyncRequired}.
   */
  @Test
  public void inheritedHoldbackGapAgeNearExpiryAcrossLowerPinAndPromotion() {
    final int bucketId = 263;
    final String memberId = "member-gap-g0";
    final long tGap = RvvMonotonicVectorDispatcher.DEFAULT_MAX_HOLDBACK_AGE_MILLIS;
    assertThat(tGap).isEqualTo(5_000L);
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    // --- Sub-case A: Lower pin near expiry with g_0 = 4,900 ms, Delta_tot = 50 ms (< 5,000 ms) ---
    ContinuousVectorQueryService primaryA = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService backupA = new ContinuousVectorQueryService(4);
    primaryA.registerSubscription("sub-g0", vec, 0.90f);
    backupA.registerSubscription("sub-g0", vec, 0.90f);
    primaryA.getDispatcher().setCheckpointPinReplicator(
        (b, m, sub, floor, pinnedCkpt) -> backupA.getDispatcher()
            .applyReplicatedLowerPinOrThrow(b, m, sub, floor, pinnedCkpt));

    for (long v = 1L; v <= 63L; v++) {
      primaryA.onBucketMutation(bucketId, memberId, v, "ka-" + v, vec, true);
      backupA.onBucketMutation(bucketId, memberId, v, "ka-" + v, vec, false);
    }
    primaryA.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    backupA.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    // Out-of-order v=65 opens holdback gap at expected v=64
    primaryA.onBucketMutation(bucketId, memberId, 65L, "ka-65", vec, true);
    backupA.onBucketMutation(bucketId, memberId, 65L, "ka-65", vec, false);

    long gapStartMsA = primaryA.getDispatcher().getHoldbackGapStartTimeMs(bucketId, memberId);
    assertThat(gapStartMsA).isGreaterThan(0L);
    long t0A = gapStartMsA + 4_900L; // inherited gap age g_0 = 4,900 ms
    assertThat(primaryA.getDispatcher().getHoldbackGapAgeMillis(bucketId, memberId, t0A))
        .isEqualTo(4_900L);

    // Lower-pin reconnect at t_0 (V_client = 60 < V_ckpt = 63) MUST NOT reset gapStartMs!
    primaryA.admitAndReplayForReconnect("sub-returning", bucketId,
        Collections.singletonMap(memberId, 60L), ev -> {
        }, null);
    assertThat(primaryA.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(60L);
    assertThat(backupA.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(60L);
    assertThat(primaryA.getDispatcher().getHoldbackGapStartTimeMs(bucketId, memberId))
        .isEqualTo(gapStartMsA);

    // Delta_tot = 50 ms => g_0 + Delta_tot = 4,950 ms < 5,000 ms => zero resync!
    primaryA.flushIdleHeartbeats(t0A + 50L, 1_000L);
    assertThat(primaryA.getDispatcher().getHoldbackGapClosedCount()).isZero();
    assertThat(primaryA.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(primaryA.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(1);

    // Missing v=64 arrives before T_gap -> contiguous drain closes holdback cleanly with 0 resync
    List<ContinuousVectorEvent> drained =
        primaryA.onBucketMutation(bucketId, memberId, 64L, "ka-64", vec, true);
    assertThat(drained).extracting(ContinuousVectorEvent::getRegionVersion).containsExactly(64L,
        65L);
    assertThat(primaryA.isResyncRequired(bucketId, memberId)).isFalse();
    assertThat(primaryA.getDispatcher().getHoldbackGapAgeMillis(bucketId, memberId, t0A + 60L))
        .isZero();

    // --- Sub-case B: Lower pin near expiry with g_0 = 4,900 ms, Delta_tot = 100 ms (>= 5,000) ---
    ContinuousVectorQueryService primaryB = new ContinuousVectorQueryService(4);
    primaryB.registerSubscription("sub-g0-b", vec, 0.90f);
    List<String> gapReasonsB = new ArrayList<>();
    primaryB.getDispatcher().addHoldbackGapListener(
        (b, m, exp, res, reason) -> gapReasonsB.add(exp + "->" + res + ":" + reason));
    for (long v = 1L; v <= 63L; v++) {
      primaryB.onBucketMutation(bucketId, memberId, v, "kb-" + v, vec, true);
    }
    primaryB.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    primaryB.onBucketMutation(bucketId, memberId, 65L, "kb-65", vec, true);
    long gapStartMsB = primaryB.getDispatcher().getHoldbackGapStartTimeMs(bucketId, memberId);
    long t0B = gapStartMsB + 4_900L;
    primaryB.admitAndReplayForReconnect("sub-returning-b", bucketId,
        Collections.singletonMap(memberId, 60L), ev -> {
        }, null);
    assertThat(primaryB.getDispatcher().getHoldbackGapStartTimeMs(bucketId, memberId))
        .isEqualTo(gapStartMsB);

    // Delta_tot = 100 ms => g_0 + Delta_tot = 5,000 ms >= T_gap => deterministic RESYNC_REQUIRED!
    primaryB.flushIdleHeartbeats(t0B + 100L, 1_000L);
    assertThat(primaryB.getDispatcher().getHoldbackGapClosedCount()).isEqualTo(1L);
    assertThat(primaryB.isResyncRequired(bucketId, memberId)).isTrue();
    assertThat(gapReasonsB).containsExactly("64->65:MAX_HOLDBACK_AGE_EXCEEDED");

    // --- Sub-case C: Async promotion with buffered out-of-order live mutation near gap expiry ---
    ContinuousVectorQueryService promoted = new ContinuousVectorQueryService(4);
    promoted.registerSubscription("sub-g0-p", vec, 0.90f);
    for (long v = 1L; v <= 63L; v++) {
      promoted.onBucketMutation(bucketId, memberId, v, "kp-" + v, vec, false);
    }
    promoted.getDispatcher().beginAsyncPromotion(bucketId);
    // Out-of-order live mutation v=65 arrives while promotion replay is in flight
    promoted.onBucketMutation(bucketId, memberId, 65L, "kp-65", vec, true);
    promoted.getDispatcher().completeAsyncPromotion(bucketId, Collections.emptyList());

    long gapStartMsP = promoted.getDispatcher().getHoldbackGapStartTimeMs(bucketId, memberId);
    assertThat(gapStartMsP).isGreaterThan(0L);
    long t0P = gapStartMsP + 4_900L;
    assertThat(promoted.getDispatcher().getHoldbackGapAgeMillis(bucketId, memberId, t0P))
        .isEqualTo(4_900L);
    // g_0 + 50 < 5,000 => no resync
    assertThat(promoted.getDispatcher().flushExpiredHoldbackGaps(t0P + 50L)).isZero();
    assertThat(promoted.isResyncRequired(bucketId, memberId)).isFalse();
    // g_0 + 100 >= 5,000 => deterministic MAX_HOLDBACK_AGE_EXCEEDED + resyncRequired
    assertThat(promoted.getDispatcher().flushExpiredHoldbackGaps(t0P + 100L)).isEqualTo(1);
    assertThat(promoted.isResyncRequired(bucketId, memberId)).isTrue();
  }

  /**
   * Proves R2 M5 (Batched WAL force boundaries &amp; client-crash reconciliation on the exact
   * multi-subscription frame-batching path): exercises {@link IdempotentRvvConsumer} backed by
   * {@link IdempotentRvvConsumer.FileBackedDurableDeliveryStore} executing real
   * {@code FileChannel.force(true)} fsyncs (1 Phase-1 PENDING force BEFORE releasing
   * {@code OrderedIngressBarrier} / callbacks, and 1 Phase-2 APPLIED force BEFORE retiring
   * {@code PENDING} / advancing committed watermarks for each {@code M = 32}-subscription frame).
   * Simulates abrupt un-flushed WAL crashes across BOTH Window A (after PENDING force, before
   * APPLIED force) and Window B (after APPLIED force, before ACK/retirement), proving 100%
   * reconciliation of staged intents, applied effects, and server ACKs on WAL reopen.
   */
  @Test
  public void fileBackedBatchedWalClientCrashRecoveryAcrossWindowAAndWindowB() throws Exception {
    final int bucketId = 264;
    final String memberId = "member-batched-wal";
    final int numSubs = 32;
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    Path walPath = Files.createTempFile("geode-pr4-batched-wal-", ".wal");
    try {
      ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
      List<String> subIds = new ArrayList<>(numSubs);
      for (int i = 0; i < numSubs; i++) {
        String subId = String.format("sub-%02d", i);
        subIds.add(subId);
        server.registerSubscription(subId, vec, 0.90f);
      }

      // External idempotent sink representing application side effects keyed by EventDeliveryId
      Set<IdempotentRvvConsumer.EventDeliveryId> externalApplied =
          Collections.synchronizedSet(new HashSet<>());
      AtomicInteger totalCallbackInvocations = new AtomicInteger();

      // --- Session 1: Healthy batched frames v=1..3, then Window A crash mid-batch on v=4 ---
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      RvvClientGate gate1 = new RvvClientGate();
      subIds.forEach(gate1::registerSubscription);

      AtomicInteger crashMode = new AtomicInteger(0); // 1 = Window A on v=4 sub-16
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1,
          (ev, id) -> {
            totalCallbackInvocations.incrementAndGet();
            externalApplied.add(id);
          },
          (phase, ev, id) -> {
            if (crashMode.get() == 1
                && phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
                && ev.getRegionVersion() == 4L
                && "sub-16".equals(id.getSubscriptionId())) {
              throw new IllegalStateException("Simulated Window A client crash mid-batch");
            }
          });
      ContinuousVectorEventSink orderedSink1 =
          consumer1.createOrderedSessionSink(bucketId, consumer1.getActiveSessionEpoch(bucketId));
      server.addEventSink(orderedSink1);

      // Healthy frames v=1..3: 3 frames * 32 subs = 96 tuples with strictly 3 PENDING + 3 APPLIED
      // FileChannel.force(true) calls (32 tuples per force!)
      for (long v = 1L; v <= 3L; v++) {
        server.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
      }
      assertThat(wal1.getPendingForceCount()).isEqualTo(3L);
      assertThat(wal1.getAppliedForceCount()).isEqualTo(3L);
      assertThat(externalApplied).hasSize(3 * numSubs);
      assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 3L);
      server.acknowledgeCheckpoint(bucketId, memberId, 3L);

      // Window A crash on v=4: Phase-1 batched PENDING force succeeds for all 32 subs, 16 callbacks
      // run (unforced APPLIED in memory buffer), then client crashes BEFORE Phase-2 APPLIED force!
      crashMode.set(1);
      boolean windowACrashed = false;
      try {
        server.onBucketMutation(bucketId, memberId, 4L, "k-4", vec, true);
      } catch (IllegalStateException expected) {
        windowACrashed = true;
      }
      assertThat(windowACrashed).isTrue();
      assertThat(wal1.getPendingForceCount()).isEqualTo(4L);
      assertThat(wal1.getAppliedForceCount()).isEqualTo(3L); // Phase-2 force did NOT occur!
      wal1.simulateCrashCloseWithoutFlush();
      server.removeEventSink(orderedSink1);

      // --- Restart 1 (post-Window A): reopen WAL from disk on fresh consumer ---
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      RvvClientGate gate2 = new RvvClientGate();
      subIds.forEach(gate2::registerSubscription);
      assertThat(wal2.getPendingIntentsOrdered()).hasSize(numSubs);
      for (String subId : subIds) {
        assertThat(wal2.getCommittedWatermark(subId, bucketId, memberId)).isEqualTo(3L);
      }

      AtomicInteger windowBMode = new AtomicInteger(0); // 2 = Window B on v=5 sub-00
      IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2,
          (ev, id) -> {
            totalCallbackInvocations.incrementAndGet();
            externalApplied.add(id);
          },
          (phase, ev, id) -> {
            if (windowBMode.get() == 2
                && phase == IdempotentRvvConsumer.CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT
                && ev.getRegionVersion() == 5L
                && "sub-00".equals(id.getSubscriptionId())) {
              throw new IllegalStateException(
                  "Simulated Window B client crash after APPLIED force");
            }
          });
      int recoveredWindowA = consumer2.recover();
      assertThat(recoveredWindowA).isEqualTo(numSubs);
      assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
      assertThat(wal2.getAppliedForceCount()).isEqualTo(1L); // recover() forced durability!
      assertThat(externalApplied).hasSize(4 * numSubs);
      assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 4L);
      server.acknowledgeCheckpoint(bucketId, memberId, 4L);

      // --- Window B crash on v=5: Phase-1 PENDING force + all 32 callbacks + Phase-2 APPLIED
      // force complete on disk, then client crashes BEFORE PENDING retirement / ACK! ---
      ContinuousVectorEventSink orderedSink2 =
          consumer2.createOrderedSessionSink(bucketId, consumer2.getActiveSessionEpoch(bucketId));
      server.addEventSink(orderedSink2);
      windowBMode.set(2);
      boolean windowBCrashed = false;
      try {
        server.onBucketMutation(bucketId, memberId, 5L, "k-5", vec, true);
      } catch (IllegalStateException expected) {
        windowBCrashed = true;
      }
      assertThat(windowBCrashed).isTrue();
      assertThat(wal2.getPendingForceCount()).isEqualTo(1L);
      assertThat(wal2.getAppliedForceCount()).isEqualTo(2L); // recover(1) + v=5 APPLIED force(1)
      assertThat(externalApplied).hasSize(5 * numSubs);
      wal2.simulateCrashCloseWithoutFlush();
      server.removeEventSink(orderedSink2);

      // --- Restart 2 (post-Window B): reopen WAL from disk on fresh consumer ---
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal3 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      try {
        RvvClientGate gate3 = new RvvClientGate();
        subIds.forEach(gate3::registerSubscription);
        // All 32 v=5 IDs are ALREADY durable in appliedLedger AND still pending; committed WM = 4
        assertThat(wal3.getPendingIntentsOrdered()).hasSize(numSubs);
        for (String subId : subIds) {
          IdempotentRvvConsumer.EventDeliveryId id5 =
              new IdempotentRvvConsumer.EventDeliveryId(subId, bucketId, memberId, 5L);
          assertThat(wal3.isEffectApplied(id5)).isTrue();
          assertThat(wal3.getCommittedWatermark(subId, bucketId, memberId)).isEqualTo(4L);
        }

        AtomicInteger postWindowBCallbacks = new AtomicInteger();
        IdempotentRvvConsumer consumer3 = new IdempotentRvvConsumer(gate3, wal3, (ev, id) -> {
          postWindowBCallbacks.incrementAndGet();
          totalCallbackInvocations.incrementAndGet();
          externalApplied.add(id);
        });

        // Recovery after Window B retires all 32 PENDING intents with ZERO duplicate callbacks!
        int recoveredWindowB = consumer3.recover();
        assertThat(recoveredWindowB).isEqualTo(numSubs);
        assertThat(postWindowBCallbacks.get()).isZero();
        assertThat(wal3.getPendingIntentsOrdered()).isEmpty();
        assertThat(consumer3.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 5L);

        // Server never received ACK 5 before Window B crash -> server replays v=5 on reconnect,
        // then sends live v=6. All 32 replayed v=5 events MUST be suppressed (0 duplicates)!
        ContinuousVectorEventSink orderedSink3 =
            consumer3.createOrderedSessionSink(bucketId, consumer3.getActiveSessionEpoch(bucketId));
        server.addEventSink(orderedSink3);
        server.replayUncheckpointedForReconnect(bucketId,
            Collections.singletonMap(memberId, 4L), orderedSink3, null);
        assertThat(postWindowBCallbacks.get()).isZero();

        server.onBucketMutation(bucketId, memberId, 6L, "k-6", vec, true);
        assertThat(postWindowBCallbacks.get()).isEqualTo(numSubs);
        assertThat(consumer3.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 6L);
        server.acknowledgeCheckpoint(bucketId, memberId, 6L);
        assertThat(server.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(6L);

        // Final exact set reconciliation: A == E across all 6 versions * 32 subscriptions = 192
        Set<IdempotentRvvConsumer.EventDeliveryId> expected = new HashSet<>();
        for (long v = 1L; v <= 6L; v++) {
          for (String subId : subIds) {
            expected.add(new IdempotentRvvConsumer.EventDeliveryId(subId, bucketId, memberId, v));
          }
        }
        assertThat(externalApplied).isEqualTo(expected);
        assertThat(wal3.getPendingIntentsOrdered()).isEmpty();
      } finally {
        wal3.close();
      }
    } finally {
      Files.deleteIfExists(walPath);
    }
  }

  /**
   * Proves R1 M2 (Bounded client watermark advancement after PENDING retirement with zero new
   * server frames): when {@code v=5} is durable {@code PENDING} and covering heartbeat
   * {@code HB(8)} arrives (pinning {@code V_client = min(8, 5 - 1) = 4}), and ALL server arrivals
   * then stop, retiring {@code v=5} immediately advances {@code V_client} to {@code 8} and emits
   * {@code ACK(8)} without requiring any further server frame — across (1) normal retirement,
   * (2) WAL Window A crash recovery, and (3) WAL Window B crash recovery.
   */
  @Test
  public void deferredCoveringHeartbeatAdvancesClientWatermarkAndEmitsAckOnPendingRetirementWithoutNewFrames()
      throws Exception {
    final int bucketId = 271;
    final String memberId = "member-deferred-hb";

    // --- Path 1: Normal retirement of PENDING v=5 after HB(8) with zero additional frames ---
    {
      RvvClientGate gate = new RvvClientGate();
      gate.registerSubscription("sub-1");
      IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
          new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
      List<Long> emittedAcks = new CopyOnWriteArrayList<>();
      IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store, (ev, id) -> {
      });
      consumer.setCheckpointAckListener((b, m, hw) -> emittedAcks.add(hw));

      // Commit v=1..4 cleanly
      for (long v = 1L; v <= 4L; v++) {
        consumer.processEvent(new ContinuousVectorEvent("sub-1", "k" + v, 0.99f, bucketId, memberId,
            v, (int) v, System.currentTimeMillis(), false));
      }
      assertThat(store.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(4L);
      assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L);

      // Pause v=5 strictly after durable PENDING staging (in Phase 2 before retirement)
      CountDownLatch v5StagedAndPaused = new CountDownLatch(1);
      CountDownLatch releaseV5 = new CountDownLatch(1);
      consumer.setAfterPhase2EpochCheckHookForTest((ev, id) -> {
        if (ev.getRegionVersion() == 5L) {
          v5StagedAndPaused.countDown();
          try {
            releaseV5.await(5L, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });

      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<Boolean> f5 = pool.submit(() -> consumer.processEvent(new ContinuousVectorEvent(
            "sub-1", "k5", 0.99f, bucketId, memberId, 5L, 5, System.currentTimeMillis(), false)));
        assertThat(v5StagedAndPaused.await(5L, TimeUnit.SECONDS)).isTrue();

        // Covering heartbeat HB(8) arrives while v=5 is still PENDING -> V_client MUST stay at 4!
        consumer.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 8L,
            System.currentTimeMillis()));
        assertThat(store.getCoveringWatermark(bucketId, memberId)).isEqualTo(8L);
        assertThat(store.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(4L);
        assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 4L);
        assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L);

        // ALL server arrivals stop now! Release v=5 -> retirement immediately advances V_client to
        // 8
        // and emits ACK(8) with ZERO additional server frames!
        releaseV5.countDown();
        assertThat(f5.get(5L, TimeUnit.SECONDS)).isTrue();
        assertThat(store.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(gate.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 8L);
        assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L, 8L);
      } finally {
        releaseV5.countDown();
        pool.shutdownNow();
      }
    }

    // --- Path 2: WAL Window A crash (PENDING v=5 + HB(8) durable on disk, crash before APPLIED)
    // ---
    Path walPathA = Files.createTempFile("geode-pr4-deferred-hb-winA-", ".wal");
    try {
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathA);
      RvvClientGate gate1 = new RvvClientGate();
      gate1.registerSubscription("sub-1");
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
      }, (phase, ev, id) -> {
        if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
            && ev.getRegionVersion() == 5L) {
          throw new IllegalStateException("Window A crash before APPLIED(5)");
        }
      });
      for (long v = 1L; v <= 4L; v++) {
        consumer1.processEvent(new ContinuousVectorEvent("sub-1", "k" + v, 0.99f, bucketId,
            memberId, v, (int) v, System.currentTimeMillis(), false));
      }
      boolean crashedA = false;
      try {
        consumer1.processEvent(new ContinuousVectorEvent("sub-1", "k5", 0.99f, bucketId, memberId,
            5L, 5, System.currentTimeMillis(), false));
      } catch (IllegalStateException expected) {
        crashedA = true;
      }
      assertThat(crashedA).isTrue();
      // HB(8) arrives and durably forces covering watermark 8 while PENDING(5) holds V_client at 4
      consumer1.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 8L,
          System.currentTimeMillis()));
      assertThat(wal1.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(4L);
      wal1.simulateCrashCloseWithoutFlush();

      // Reopen WAL on fresh consumer: ZERO additional server frames; recover() advances to 8 &
      // ACKs!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathA);
      try {
        assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isEqualTo(8L);
        assertThat(wal2.getPendingIntentsOrdered()).hasSize(1);
        RvvClientGate gate2 = new RvvClientGate();
        gate2.registerSubscription("sub-1");
        List<Long> acksAfterRestartA = new CopyOnWriteArrayList<>();
        AtomicInteger effectsAfterRestartA = new AtomicInteger();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, (ev, id) -> {
          effectsAfterRestartA.incrementAndGet();
        });
        consumer2.setCheckpointAckListener((b, m, hw) -> acksAfterRestartA.add(hw));
        assertThat(consumer2.recover()).isEqualTo(1);
        assertThat(effectsAfterRestartA.get()).isEqualTo(1);
        assertThat(wal2.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(gate2.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 8L);
        assertThat(acksAfterRestartA).containsExactly(8L);
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPathA);
    }

    // --- Path 3: WAL Window B crash (APPLIED(5) + HB(8) durable on disk, crash before retire) ---
    Path walPathB = Files.createTempFile("geode-pr4-deferred-hb-winB-", ".wal");
    try {
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathB);
      RvvClientGate gate1 = new RvvClientGate();
      gate1.registerSubscription("sub-1");
      AtomicInteger effectsBeforeCrashB = new AtomicInteger();
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
        effectsBeforeCrashB.incrementAndGet();
      }, (phase, ev, id) -> {
        if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT
            && ev.getRegionVersion() == 5L) {
          throw new IllegalStateException("Window B crash after APPLIED(5) force");
        }
      });
      for (long v = 1L; v <= 4L; v++) {
        consumer1.processEvent(new ContinuousVectorEvent("sub-1", "k" + v, 0.99f, bucketId,
            memberId, v, (int) v, System.currentTimeMillis(), false));
      }
      boolean crashedB = false;
      try {
        consumer1.processEvent(new ContinuousVectorEvent("sub-1", "k5", 0.99f, bucketId, memberId,
            5L, 5, System.currentTimeMillis(), false));
      } catch (IllegalStateException expected) {
        crashedB = true;
      }
      assertThat(crashedB).isTrue();
      assertThat(effectsBeforeCrashB.get()).isEqualTo(5);
      // HB(8) arrives and durably forces covering watermark 8 while PENDING(5) is still unretired
      consumer1.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 8L,
          System.currentTimeMillis()));
      assertThat(wal1.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(4L);
      wal1.simulateCrashCloseWithoutFlush();

      // Reopen WAL: ZERO duplicate callback, ZERO additional server frames, V_client -> 8 & ACK(8)!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathB);
      try {
        assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isEqualTo(8L);
        RvvClientGate gate2 = new RvvClientGate();
        gate2.registerSubscription("sub-1");
        List<Long> acksAfterRestartB = new CopyOnWriteArrayList<>();
        AtomicInteger dupEffectsAfterRestartB = new AtomicInteger();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, (ev, id) -> {
          dupEffectsAfterRestartB.incrementAndGet();
        });
        consumer2.setCheckpointAckListener((b, m, hw) -> acksAfterRestartB.add(hw));
        assertThat(consumer2.recover()).isEqualTo(1);
        assertThat(dupEffectsAfterRestartB.get()).isZero();
        assertThat(wal2.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(gate2.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 8L);
        assertThat(acksAfterRestartB).containsExactly(8L);
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPathB);
    }
  }

  /**
   * Proves R2 M2 (Atomic backup-compaction floor import transition): promoted primary {@code B1}
   * holds {@code (V_floor=60, V_ckpt=63, V_enq=68)} with active healthy subscribers
   * {@code S_low=62} and {@code S_high=65}, while promotable backup {@code B2} has already
   * compacted to {@code V_floor=64}. When returning subscriber {@code S_retry} retries at
   * {@code V_client=63}, {@code B2} throws {@code ReplayFloorExceededException(64)} and {@code B1}
   * atomically advances {@code V_floor=64}, compacts tail {@code <=64}, transitions BOTH
   * {@code S_retry} and healthy {@code S_low} to {@code RESYNC_REQUIRED}, recomputes
   * {@code V_ckpt=65} preserving {@code V_floor (64) <= V_ckpt (65) <= V_enq (68)}, keeps
   * {@code S_high} live, and reconciles the uncovered heartbeat timer cleanly.
   */
  @Test
  public void backupCompactionFloorImportAtomicallyUpdatesFloorCheckpointSubscribersAndHeartbeatTimer() {
    final int bucketId = 272;
    final String memberId = "member-floor-import";
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    ContinuousVectorQueryService b1 = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService b2 = new ContinuousVectorQueryService(4);
    b1.registerSubscription("sub-main", vec, 0.90f);
    b2.registerSubscription("sub-main", vec, 0.90f);

    // Populate v=1..68 on both B1 and B2
    for (long v = 1L; v <= 68L; v++) {
      b1.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
      b2.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, false);
    }
    // B1 at (V_floor=60, V_ckpt=63, V_enq=68) with healthy subscribers S_low=62 and S_high=65
    b1.acknowledgeCheckpoint(bucketId, memberId, 60L);
    b1.getDispatcher().registerSubscriberForCheckpoint("S_low");
    b1.getDispatcher().registerSubscriberForCheckpoint("S_high");
    b1.getDispatcher().acknowledgeSubscriberCheckpoint("S_low", bucketId, memberId, 62L);
    b1.getDispatcher().acknowledgeSubscriberCheckpoint("S_high", bucketId, memberId, 65L);
    b1.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    // Compact B1 back to V_floor=60 (acknowledgeSubscriberCheckpoint advanced floor to 62; verify
    // exact (60, 63) starting state by using a fresh B1 with explicit floor=60, ckpt=63, S_low=62,
    // S_high=65):
    ContinuousVectorQueryService primaryB1 = new ContinuousVectorQueryService(4);
    primaryB1.registerSubscription("sub-main", vec, 0.90f);
    for (long v = 1L; v <= 68L; v++) {
      primaryB1.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
    }
    primaryB1.acknowledgeCheckpoint(bucketId, memberId, 60L);
    primaryB1.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    // Enroll S_low at 62 and S_high at 65 without compacting past 60:
    primaryB1.getDispatcher().applyReplicatedLowerPin(bucketId, memberId, "S_low", 60L, 62L);
    primaryB1.getDispatcher().applyReplicatedLowerPin(bucketId, memberId, "S_high", 60L, 65L);
    primaryB1.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    assertThat(primaryB1.getDispatcher().getReplayFloorVersion(bucketId, memberId)).isEqualTo(60L);
    assertThat(primaryB1.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(63L);
    assertThat(primaryB1.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(68L);
    assertThat(primaryB1.getDispatcher().getRegisteredCheckpointSubscribers())
        .containsExactlyInAnyOrder("S_low", "S_high");
    long timerBeforeImport = primaryB1.getOldestUncoveredMutationTimeMs(bucketId, memberId);
    assertThat(timerBeforeImport).isGreaterThan(0L);

    // B2 already compacted to V_floor=64
    b2.acknowledgeCheckpoint(bucketId, memberId, 64L);
    assertThat(b2.getDispatcher().getReplayFloorVersion(bucketId, memberId)).isEqualTo(64L);

    // Wire B1's synchronous lower-pin replicator to B2.applyReplicatedLowerPinOrThrow
    primaryB1.getDispatcher().setCheckpointPinReplicator(
        (b, m, sub, floor, pinnedCkpt) -> b2.getDispatcher()
            .applyReplicatedLowerPinOrThrow(b, m, sub, floor, pinnedCkpt));

    // Retry reconnect S_retry at V_client=63 -> B2 rejects with ReplayFloorExceededException(64)!
    List<ContinuousVectorEvent> replayed = primaryB1.admitAndReplayForReconnect("S_retry", bucketId,
        Collections.singletonMap(memberId, 63L));
    assertThat(replayed).isEmpty();

    // Verify ALL 4 atomic transition invariants on primaryB1:
    // 1. V_floor = 64 and local tail <= 64 compacted (retains strictly 65..68 -> size 4)
    assertThat(primaryB1.getDispatcher().getReplayFloorVersion(bucketId, memberId)).isEqualTo(64L);
    assertThat(primaryB1.getTailSize(bucketId, memberId)).isEqualTo(4);
    // 2. BOTH S_retry (63) and healthy S_low (62) evicted into RESYNC_REQUIRED; S_high (65) live!
    assertThat(primaryB1.getDispatcher().isSubscriberResyncRequired("S_retry", bucketId, memberId))
        .isTrue();
    assertThat(primaryB1.getDispatcher().isSubscriberResyncRequired("S_low", bucketId, memberId))
        .isTrue();
    assertThat(primaryB1.getDispatcher().isSubscriberResyncRequired("S_high", bucketId, memberId))
        .isFalse();
    assertThat(primaryB1.getDispatcher().getRegisteredCheckpointSubscribers())
        .containsExactly("S_high");
    // 3. V_ckpt recomputed atomically to 65 => V_floor (64) <= V_ckpt (65) <= V_enq (68)
    long vFloor = primaryB1.getDispatcher().getReplayFloorVersion(bucketId, memberId);
    long vCkpt = primaryB1.getDispatcher().getCheckpointVersion(bucketId, memberId);
    long vEnq = primaryB1.getEnqueuedHeadVersion(bucketId, memberId);
    assertThat(vFloor).isEqualTo(64L);
    assertThat(vCkpt).isEqualTo(65L);
    assertThat(vEnq).isEqualTo(68L);
    assertThat(vFloor).isLessThanOrEqualTo(vCkpt);
    assertThat(vCkpt).isLessThanOrEqualTo(vEnq);
    // 4. Timer preserves monotone min anchor while V_enq > V_ckpt, and fires HB(68)
    long timerAfterImport = primaryB1.getOldestUncoveredMutationTimeMs(bucketId, memberId);
    assertThat(timerAfterImport).isGreaterThan(0L).isLessThanOrEqualTo(timerBeforeImport);
    List<ContinuousVectorEvent> hbSink = new ArrayList<>();
    primaryB1.addEventSink(hbSink::add);
    assertThat(primaryB1.flushIdleHeartbeats(timerAfterImport + 1_000L, 1_000L)).isEqualTo(1);
    assertThat(hbSink).anyMatch(ev -> ev.isHeartbeat() && ev.getRegionVersion() == 68L);

    // S_high advances cleanly to 68 -> compacts tail to 0 and clears heartbeat timer
    long ckptFinal = primaryB1.getDispatcher().acknowledgeSubscriberCheckpoint("S_high", bucketId,
        memberId, 68L);
    assertThat(ckptFinal).isEqualTo(68L);
    assertThat(primaryB1.getTailSize(bucketId, memberId)).isZero();
    assertThat(primaryB1.getOldestUncoveredMutationTimeMs(bucketId, memberId)).isZero();

    // --- Also verify empty remaining healthy set clears heartbeat timer cleanly ---
    ContinuousVectorQueryService primaryEmpty = new ContinuousVectorQueryService(4);
    primaryEmpty.registerSubscription("sub-main", vec, 0.90f);
    for (long v = 1L; v <= 68L; v++) {
      primaryEmpty.onBucketMutation(bucketId, memberId, v, "ke-" + v, vec, true);
    }
    primaryEmpty.acknowledgeCheckpoint(bucketId, memberId, 60L);
    primaryEmpty.getDispatcher().applyReplicatedLowerPin(bucketId, memberId, "S_low_only", 60L,
        62L);
    primaryEmpty.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    primaryEmpty.getDispatcher().setCheckpointPinReplicator(
        (b, m, sub, floor, pinnedCkpt) -> b2.getDispatcher()
            .applyReplicatedLowerPinOrThrow(b, m, sub, floor, pinnedCkpt));
    assertThat(primaryEmpty.admitAndReplayForReconnect("S_retry", bucketId,
        Collections.singletonMap(memberId, 63L))).isEmpty();
    assertThat(primaryEmpty.getDispatcher().getRegisteredCheckpointSubscribers()).isEmpty();
    assertThat(primaryEmpty.getDispatcher().getReplayFloorVersion(bucketId, memberId))
        .isEqualTo(64L);
    assertThat(primaryEmpty.getDispatcher().getCheckpointVersion(bucketId, memberId))
        .isEqualTo(68L); // V_ckpt == V_enq when no healthy subscribers remain
    assertThat(primaryEmpty.getOldestUncoveredMutationTimeMs(bucketId, memberId)).isZero();
  }

  /**
   * Proves R2 M3 (Validated length+CRC32 on-disk WAL recovery across complete unforced records
   * and partial/torn trailing appends): exercises (a) a complete unforced {@code PENDING} record
   * flushed to disk prior to crash, (b) a partial/torn {@code PENDING} append at EOF mid-batch
   * (plus CRC bit-flip corruption), and (c) a partial/torn {@code APPLIED} append at EOF — proving
   * clean EOF truncation, strict per-stream ordering, zero lost versions, and zero duplicate
   * commits across restart and RVV replay.
   */
  @Test
  public void fileBackedWalRecoveryHandlesCompleteUnforcedRecordsTornPendingAndTornAppliedAppends()
      throws Exception {
    final int bucketId = 273;
    final String memberId = "member-wal-prefix";

    // --- (a) Complete unforced PENDING record on disk -> recovered identically to Window A ---
    Path walPathA = Files.createTempFile("geode-pr4-wal-unforced-pending-", ".wal");
    try {
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathA);
      RvvClientGate gate1 = new RvvClientGate();
      gate1.registerSubscription("sub-a");
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
      });
      for (long v = 1L; v <= 3L; v++) {
        consumer1.processEvent(new ContinuousVectorEvent("sub-a", "ka-" + v, 0.99f, bucketId,
            memberId, v, (int) v, System.currentTimeMillis(), false));
      }
      // Stage v=4 into WAL buffer and flush complete record to FileChannel WITHOUT force(true)
      ContinuousVectorEvent ev4 = new ContinuousVectorEvent("sub-a", "ka-4", 0.99f, bucketId,
          memberId, 4L, 4, System.currentTimeMillis(), false);
      consumer1.stagePendingIntent(ev4, 0L);
      long forcesBefore = wal1.getPendingForceCount();
      wal1.flushBufferToChannelWithoutForce();
      assertThat(wal1.getPendingForceCount()).isEqualTo(forcesBefore);
      wal1.simulateCrashCloseWithoutFlush();

      // Reopen: complete unforced PENDING(4) is CRC32-valid -> recovered cleanly & deduped on
      // replay
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathA);
      try {
        assertThat(wal2.getTruncatedTailBytesOnOpen()).isZero();
        assertThat(wal2.getPendingIntentsOrdered()).hasSize(1);
        RvvClientGate gate2 = new RvvClientGate();
        gate2.registerSubscription("sub-a");
        List<Long> executed = new ArrayList<>();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2,
            (ev, id) -> executed.add(ev.getRegionVersion()));
        assertThat(consumer2.recover()).isEqualTo(1);
        assertThat(executed).containsExactly(4L);
        assertThat(wal2.getCommittedWatermark("sub-a", bucketId, memberId)).isEqualTo(4L);
        // Server replay of v=4 is deterministically deduplicated (0 duplicates)
        assertThat(consumer2.processEvent(ev4)).isFalse();
        assertThat(executed).containsExactly(4L);
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPathA);
    }

    // --- (b) Torn partial PENDING append at EOF mid-batch + CRC corruption ---
    Path walPathB = Files.createTempFile("geode-pr4-wal-torn-pending-", ".wal");
    try {
      final int numSubs = 8;
      List<String> subIds = new ArrayList<>(numSubs);
      for (int i = 0; i < numSubs; i++) {
        subIds.add("sub-" + i);
      }
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathB);
      RvvClientGate gate1 = new RvvClientGate();
      subIds.forEach(gate1::registerSubscription);
      Set<IdempotentRvvConsumer.EventDeliveryId> applied = new HashSet<>();
      IdempotentRvvConsumer consumer1 =
          new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> applied.add(id));

      // Commit v=1..3 across all 8 subscriptions cleanly
      for (long v = 1L; v <= 3L; v++) {
        List<ContinuousVectorEvent> batch = new ArrayList<>(numSubs);
        for (String subId : subIds) {
          batch.add(new ContinuousVectorEvent(subId, "kb-" + v, 0.99f, bucketId, memberId, v,
              (int) v, System.currentTimeMillis(), false));
        }
        consumer1.processEventBatch(batch);
      }
      assertThat(applied).hasSize(3 * numSubs);
      wal1.forceAppliedAndWatermarkDurability();

      // Stage v=4 for sub-0..sub-3 (complete unforced records) and flush WITHOUT force,
      // then stage sub-4 and crash mid-append writing only half of sub-4's framed record!
      List<ContinuousVectorEvent> v4Batch = new ArrayList<>(numSubs);
      for (String subId : subIds) {
        v4Batch.add(new ContinuousVectorEvent(subId, "kb-4", 0.99f, bucketId, memberId, 4L, 4,
            System.currentTimeMillis(), false));
      }
      for (int i = 0; i < 4; i++) {
        consumer1.stagePendingIntent(v4Batch.get(i), 0L);
      }
      wal1.flushBufferToChannelWithoutForce();
      consumer1.stagePendingIntent(v4Batch.get(4), 0L);
      int halfRecordBytes = Math.max(4, wal1.getBufferedUnforcedBytes() / 2);
      wal1.simulateCrashWithPartialUnforcedAppend(halfRecordBytes);

      // Reopen WAL: torn sub-4 truncated cleanly, sub-0..sub-3 recovered, sub-4..sub-7 UNSEEN ->
      // V_client = min(4, 3) = 3 -> server replays v=4 -> 0 duplicates, 0 lost!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathB);
      try {
        assertThat(wal2.getTruncatedTailBytesOnOpen()).isEqualTo(halfRecordBytes);
        assertThat(wal2.getPendingIntentsOrdered()).hasSize(4);
        RvvClientGate gate2 = new RvvClientGate();
        subIds.forEach(gate2::registerSubscription);
        AtomicInteger callbackCount = new AtomicInteger();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, (ev, id) -> {
          callbackCount.incrementAndGet();
          applied.add(id);
        });
        assertThat(consumer2.recover()).isEqualTo(4);
        assertThat(callbackCount.get()).isEqualTo(4);
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 3L);

        // Server replays v=4 across all 8 subs: sub-0..3 deduped (0 extra callbacks), sub-4..7 run!
        consumer2.processEventBatch(v4Batch);
        assertThat(callbackCount.get()).isEqualTo(8);
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 4L);
        assertThat(applied).hasSize(4 * numSubs);
        wal2.forceAppliedAndWatermarkDurability();

        // Also test CRC32 bit-flip corruption on trailing PENDING record: append v=5 PENDING,
        // flush unforced, corrupt its payload byte on disk, reopen -> corrupted record truncated!
        ContinuousVectorEvent v5 = new ContinuousVectorEvent("sub-0", "kb-5", 0.99f, bucketId,
            memberId, 5L, 5, System.currentTimeMillis(), false);
        IdempotentRvvConsumer.EventDeliveryId id5 =
            IdempotentRvvConsumer.EventDeliveryId.fromEvent(v5);
        wal2.stagePendingIntentIfAbsent(v5, id5);
        int v5Bytes = wal2.getBufferedUnforcedBytes();
        wal2.flushBufferToChannelWithoutForce();
        wal2.simulateCrashCloseWithoutFlush();
        byte[] allBytes = Files.readAllBytes(walPathB);
        allBytes[allBytes.length - 1] ^= 0x55; // corrupt payload byte -> CRC mismatch!
        Files.write(walPathB, allBytes);

        IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal3 =
            IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathB);
        try {
          assertThat(wal3.getTruncatedTailBytesOnOpen()).isEqualTo(v5Bytes);
          assertThat(wal3.isPendingIntent(id5)).isFalse();
          assertThat(wal3.getCommittedWatermark("sub-0", bucketId, memberId)).isEqualTo(4L);
        } finally {
          wal3.close();
        }
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPathB);
    }

    // --- (c) Torn partial APPLIED append at EOF -> truncated -> remains PENDING (Window A) ---
    Path walPathC = Files.createTempFile("geode-pr4-wal-torn-applied-", ".wal");
    try {
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathC);
      RvvClientGate gate1 = new RvvClientGate();
      gate1.registerSubscription("sub-c");
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
      });
      ContinuousVectorEvent ev1 = new ContinuousVectorEvent("sub-c", "kc-1", 0.99f, bucketId,
          memberId, 1L, 1, System.currentTimeMillis(), false);
      IdempotentRvvConsumer.EventDeliveryId id1 = consumer1.stagePendingIntent(ev1, 0L);
      wal1.forcePendingDurability();

      // Append APPLIED(1) into WAL buffer, then crash mid-append writing only half the record!
      wal1.markEffectAppliedIfAbsent(id1);
      int halfAppliedBytes = Math.max(4, wal1.getBufferedUnforcedBytes() / 2);
      wal1.simulateCrashWithPartialUnforcedAppend(halfAppliedBytes);

      // Reopen: torn APPLIED(1) truncated cleanly; PENDING(1) survives -> recover() executes once!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPathC);
      try {
        assertThat(wal2.getTruncatedTailBytesOnOpen()).isEqualTo(halfAppliedBytes);
        assertThat(wal2.isPendingIntent(id1)).isTrue();
        assertThat(wal2.isEffectApplied(id1)).isFalse();
        RvvClientGate gate2 = new RvvClientGate();
        gate2.registerSubscription("sub-c");
        List<Long> executed = new ArrayList<>();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2,
            (ev, id) -> executed.add(ev.getRegionVersion()));
        assertThat(consumer2.recover()).isEqualTo(1);
        assertThat(executed).containsExactly(1L);
        assertThat(wal2.isEffectApplied(id1)).isTrue();
        assertThat(wal2.isPendingIntent(id1)).isFalse();
        assertThat(wal2.getCommittedWatermark("sub-c", bucketId, memberId)).isEqualTo(1L);
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPathC);
    }
  }

  /**
   * Proves R1 M2 + R2 M2 (Shared durable replay frontier {@code V_enq_dur = min_{r in P(b)}
   * V_enq^(r)} across post-pin-ACK, pre-dispatch primary crash): with {@code V_client=63},
   * acknowledged version {@code 64} on both {@code B1} and {@code B2}, and unacknowledged
   * {@code B1}-only version {@code 65}, backup {@code B2}'s {@code LowerPinAck} returns
   * {@code (backupFloor=60, backupContiguousEnq=64)}, so {@code B1} admits strictly with
   * {@code durableReplayFrontier = 64} (NOT {@code 65}). When {@code B1} crashes strictly AFTER
   * lower-pin ACK and strictly BEFORE dispatch, {@code B2} promotes and losslessly replays
   * {@code 64} (100% of {@code V_enq_dur}) with zero resync.
   */
  @Test
  public void durableReplayFrontierExcludesPrimaryOnlyUnackedVersionAcrossTwoCrashSchedule() {
    final int bucketId = 281;
    final String memberId = "member-durable-frontier";
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    ContinuousVectorQueryService b1 = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService b2 = new ContinuousVectorQueryService(4);
    b1.registerSubscription("sub-main", vec, 0.90f);
    b2.registerSubscription("sub-main", vec, 0.90f);

    // Versions 1..64 replicated across both B1 and B2; version 65 is unacked B1-only!
    for (long v = 1L; v <= 64L; v++) {
      b1.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
      b2.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, false);
    }
    b1.onBucketMutation(bucketId, memberId, 65L, "k-65-unacked-b1-only", vec, true);

    b1.acknowledgeCheckpoint(bucketId, memberId, 60L);
    b2.acknowledgeCheckpoint(bucketId, memberId, 60L);
    b1.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);
    b2.getDispatcher().recordReplicatedCheckpoint(bucketId, memberId, 63L);

    assertThat(b1.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(65L);
    assertThat(b2.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(64L);

    // Wire B1's synchronous AckCheckpointPinReplicator to B2.applyReplicatedLowerPinWithAck
    b1.setCheckpointPinReplicator((RvvMonotonicVectorDispatcher.AckCheckpointPinReplicator) (b, m,
        sub, floor, pinnedCkpt) -> b2.applyReplicatedLowerPinWithAck(b, m, sub, floor, pinnedCkpt));

    // Crash B1 strictly AFTER lower-pin ACK (capturing V_enq_dur=64 vs local V_enq=65) and
    // strictly BEFORE any replay batch is dispatched!
    List<RvvMonotonicVectorDispatcher.ReconnectAdmissionResult> preDispatchSnapshot =
        new ArrayList<>();
    b1.getDispatcher().setAfterLowerPinAckBeforeDispatchHookForTest(admission -> {
      preDispatchSnapshot.add(admission);
      throw new IllegalStateException("Simulated B1 crash after lower-pin ACK, before dispatch");
    });

    List<ContinuousVectorEvent> b1Delivered = new ArrayList<>();
    boolean b1CrashedPreDispatch = false;
    try {
      b1.admitAndReplayForReconnectWithResult("S_ret", bucketId,
          Collections.singletonMap(memberId, 63L), b1Delivered::add, null);
    } catch (IllegalStateException expected) {
      b1CrashedPreDispatch = true;
    }
    assertThat(b1CrashedPreDispatch).isTrue();
    assertThat(b1Delivered).isEmpty();
    assertThat(preDispatchSnapshot).hasSize(1);
    assertThat(preDispatchSnapshot.get(0).isAdmitted()).isTrue();
    assertThat(preDispatchSnapshot.get(0).getDurableReplayFrontier()).isEqualTo(64L);
    assertThat(preDispatchSnapshot.get(0).getDurableReplayFrontier(memberId)).isEqualTo(64L);
    assertThat(preDispatchSnapshot.get(0).getLocalContiguousEnq(memberId)).isEqualTo(65L);

    // B2 received the durable lower pin (V_ckpt=63, S_ret enrolled) prior to B1's crash
    assertThat(b2.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(63L);
    assertThat(b2.getDispatcher().getRegisteredCheckpointSubscribers()).contains("S_ret");

    // B2 promotes and losslessly replays version 64 (100% of V_enq_dur=64) with zero resync!
    b2.getDispatcher().onPrimaryPromotion(bucketId);
    List<ContinuousVectorEvent> b2Replay = new ArrayList<>();
    RvvMonotonicVectorDispatcher.ReconnectAdmissionResult b2Result =
        b2.admitAndReplayForReconnectWithResult("S_ret", bucketId,
            Collections.singletonMap(memberId, 63L), b2Replay::add, null);
    assertThat(b2Result.isAdmitted()).isTrue();
    assertThat(b2Result.getDurableReplayFrontier()).isEqualTo(64L);
    assertThat(b2Result.getReplayedEvents())
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L);
    assertThat(b2.isResyncRequired(bucketId, memberId)).isFalse();

    // Surviving-B1 branch (R1 M2): with B1 at V_enq=65 and B2 at V_enq=64, B1 still reports
    // durableReplayFrontier=64 (crash-safe prefix guaranteed across all promotable replicas), but
    // atomically enqueues (63, 65] = [64, 65] BEFORE attaching live dispatch at 66 -> when 66
    // arrives, subscriber receives strictly [64, 65, 66] with ZERO 64->66 skip!
    b1.getDispatcher().setAfterLowerPinAckBeforeDispatchHookForTest(null);
    List<ContinuousVectorEvent> survivingDelivered = new ArrayList<>();
    ContinuousVectorEventSink survivingSink = ev -> {
      if (!ev.isHeartbeat()) {
        survivingDelivered.add(ev);
      }
    };
    RvvMonotonicVectorDispatcher.ReconnectAdmissionResult b1Healthy =
        b1.admitAndReplayForReconnectWithResult("S_ret_2", bucketId,
            Collections.singletonMap(memberId, 63L), survivingSink,
            () -> b1.addEventSink(survivingSink));
    assertThat(b1Healthy.isAdmitted()).isTrue();
    assertThat(b1Healthy.getDurableReplayFrontier()).isEqualTo(64L);
    assertThat(b1Healthy.getLocalContiguousEnq(memberId)).isEqualTo(65L);
    assertThat(b1Healthy.getReplayedEvents())
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L);

    b1.onBucketMutation(bucketId, memberId, 66L, "k-66-live", vec, true);
    assertThat(survivingDelivered)
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L);
    b1.removeEventSink(survivingSink);

    // Once versions 65 and 66 replicate to B2, V_enq_dur advances to 66!
    b2.onBucketMutation(bucketId, memberId, 65L, "k-65-replicated", vec, false);
    b2.onBucketMutation(bucketId, memberId, 66L, "k-66-replicated", vec, false);
    RvvMonotonicVectorDispatcher.ReconnectAdmissionResult b1AfterRep =
        b1.admitAndReplayForReconnectWithResult("S_ret_3", bucketId,
            Collections.singletonMap(memberId, 63L));
    assertThat(b1AfterRep.isAdmitted()).isTrue();
    assertThat(b1AfterRep.getDurableReplayFrontier()).isEqualTo(66L);
    assertThat(b1AfterRep.getReplayedEvents())
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(64L, 65L, 66L);
  }

  /**
   * Proves R1 M3 (Atomic whole-frame WAL durability): when a client crashes STRICTLY between
   * staging subscription 1 and subscription 2 of a 3-subscription frame {@code v=10} (even if
   * {@code OP_FRAME_BEGIN} and complete CRC32-valid {@code OP_PENDING(sub-1, v=10)} were flushed
   * to disk prior to crash without {@code OP_FRAME_COMMIT}), {@code open(walPath)} atomically
   * truncates the entire incomplete frame back to {@code OP_FRAME_BEGIN}, leaving {@code V_client
   * == 9} across all 3 subscriptions. On reconnect, server RVV tail replays ALL 3 subscriptions of
   * {@code v=10}, every subscription executes strictly once, and {@code ACK(10)} commits cleanly.
   */
  @Test
  public void atomicWholeFrameWalTruncatesIncompleteMultiMatchFrameAndReplaysAllSubsToAck()
      throws Exception {
    final int bucketId = 282;
    final String memberId = "member-atomic-frame";
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    List<String> subIds = java.util.Arrays.asList("sub-1", "sub-2", "sub-3");

    Path walPath = Files.createTempFile("geode-pr4-atomic-frame-", ".wal");
    try {
      ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
      for (String subId : subIds) {
        server.registerSubscription(subId, vec, 0.90f);
      }

      Set<IdempotentRvvConsumer.EventDeliveryId> externalApplied =
          Collections.synchronizedSet(new HashSet<>());
      AtomicInteger totalCallbacks = new AtomicInteger();

      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      RvvClientGate gate1 = new RvvClientGate();
      subIds.forEach(gate1::registerSubscription);

      AtomicBoolean crashOnV10Sub2 = new AtomicBoolean(false);
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
        totalCallbacks.incrementAndGet();
        externalApplied.add(id);
      }, (phase, ev, id) -> {
        if (crashOnV10Sub2.get()
            && phase == IdempotentRvvConsumer.CrashPhase.BEFORE_DURABLE_PENDING_STAGE
            && ev.getRegionVersion() == 10L
            && "sub-2".equals(id.getSubscriptionId())) {
          // Simulate OS flushing OP_FRAME_BEGIN + complete OP_PENDING(sub-1, v=10) to disk
          // BEFORE crash, strictly prior to sub-2 and OP_FRAME_COMMIT!
          try {
            wal1.flushBufferToChannelWithoutForce();
            wal1.simulateCrashCloseWithoutFlush();
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
          throw new IllegalStateException("Simulated crash strictly between sub-1 and sub-2");
        }
      });
      ContinuousVectorEventSink sink1 =
          consumer1.createOrderedSessionSink(bucketId, consumer1.getActiveSessionEpoch(bucketId));
      server.addEventSink(sink1);

      // Healthy frames v=1..9 -> 27 tuples committed, V_client=9 ACKed to server
      for (long v = 1L; v <= 9L; v++) {
        server.onBucketMutation(bucketId, memberId, v, "kf-" + v, vec, true);
      }
      assertThat(externalApplied).hasSize(27);
      assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 9L);
      wal1.forceAppliedAndWatermarkDurability();
      server.acknowledgeCheckpoint(bucketId, memberId, 9L);

      // Frame v=10 crashes strictly between staging sub-1 and staging sub-2!
      crashOnV10Sub2.set(true);
      boolean crashedMidFrame = false;
      try {
        server.onBucketMutation(bucketId, memberId, 10L, "kf-10", vec, true);
      } catch (IllegalStateException expected) {
        crashedMidFrame = true;
      }
      assertThat(crashedMidFrame).isTrue();
      assertThat(externalApplied).hasSize(27); // zero callbacks executed for v=10
      server.removeEventSink(sink1);

      // Reopen WAL on fresh consumer: ENTIRE incomplete frame v=10 (incl. sub-1!) truncated!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      try {
        assertThat(wal2.getIncompleteFramesTruncatedOnOpen()).isEqualTo(1L);
        assertThat(wal2.getTruncatedTailBytesOnOpen()).isGreaterThan(0L);
        assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
        for (String subId : subIds) {
          assertThat(wal2.getCommittedWatermark(subId, bucketId, memberId)).isEqualTo(9L);
        }

        RvvClientGate gate2 = new RvvClientGate();
        subIds.forEach(gate2::registerSubscription);
        List<Long> acksAfterRestart = new CopyOnWriteArrayList<>();
        AtomicInteger replayCallbacks = new AtomicInteger();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, (ev, id) -> {
          replayCallbacks.incrementAndGet();
          totalCallbacks.incrementAndGet();
          externalApplied.add(id);
        });
        consumer2.setCheckpointAckListener((b, m, hw) -> acksAfterRestart.add(hw));

        assertThat(consumer2.recover()).isZero();
        Map<String, Long> reconnectHw = consumer2.getCommittedHighWaterByMember(bucketId);
        assertThat(reconnectHw).containsEntry(memberId, 9L);

        // Reconnect: server RVV tail replays ALL 3 subscriptions of v=10 -> each executes once ->
        // V_client advances cleanly to 10 and emits ACK(10)!
        ContinuousVectorEventSink sink2 =
            consumer2.createOrderedSessionSink(bucketId, consumer2.getActiveSessionEpoch(bucketId));
        server.admitAndReplayForReconnect("sub-client", bucketId, reconnectHw, sink2, null);

        assertThat(replayCallbacks.get()).isEqualTo(3);
        assertThat(totalCallbacks.get()).isEqualTo(30);
        assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
        for (String subId : subIds) {
          assertThat(wal2.getCommittedWatermark(subId, bucketId, memberId)).isEqualTo(10L);
        }
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 10L);
        assertThat(acksAfterRestart).contains(10L);
        server.acknowledgeCheckpoint(bucketId, memberId, 10L);
        assertThat(server.getDispatcher().getCheckpointVersion(bucketId, memberId)).isEqualTo(10L);

        Set<IdempotentRvvConsumer.EventDeliveryId> expected = new HashSet<>();
        for (long v = 1L; v <= 10L; v++) {
          for (String subId : subIds) {
            expected.add(new IdempotentRvvConsumer.EventDeliveryId(subId, bucketId, memberId, v));
          }
        }
        assertThat(externalApplied).isEqualTo(expected);
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPath);
    }
  }

  /**
   * Proves R2 M3 (Multiple blocking {@code PENDING} versions {@code {5, 7}} under {@code W_cov=8}
   * with zero new server frames): retiring blocker {@code 5} advances {@code V_client} strictly
   * {@code 4 -> 6} (emitting {@code ACK(6)}, still bounded by {@code lowPend - 1 = 6}), and
   * retiring the LAST blocker {@code 7 <= 8} immediately advances {@code V_client} strictly
   * {@code 6 -> 8} (emitting {@code ACK(8)}) with zero additional server frames — verified across
   * BOTH normal stepwise execution AND WAL crash recovery (Window B on {@code 5} + Window A on
   * {@code 7}).
   */
  @Test
  public void multipleBlockingPendingVersionsStepwiseAdvanceWatermarkToCoveringWithZeroNewFrames()
      throws Exception {
    final int bucketId = 283;
    final String memberId = "member-multi-blocker";

    // --- Path 1: Normal stepwise retirement of {5, 7} under W_cov=8 with zero new frames ---
    {
      RvvClientGate gate = new RvvClientGate();
      gate.registerSubscription("sub-1");
      IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
          new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
      List<Long> emittedAcks = new CopyOnWriteArrayList<>();
      IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store, (ev, id) -> {
      });
      consumer.setCheckpointAckListener((b, m, hw) -> emittedAcks.add(hw));

      for (long v = 1L; v <= 4L; v++) {
        consumer.processEvent(new ContinuousVectorEvent("sub-1", "km-" + v, 0.99f, bucketId,
            memberId, v, (int) v, System.currentTimeMillis(), false));
      }
      assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L);

      // Stage BOTH blockers {5, 7} as durable PENDING, then receive covering HB(8)
      ContinuousVectorEvent ev5 = new ContinuousVectorEvent("sub-1", "km-5", 0.99f, bucketId,
          memberId, 5L, 5, System.currentTimeMillis(), false);
      ContinuousVectorEvent ev7 = new ContinuousVectorEvent("sub-1", "km-7", 0.99f, bucketId,
          memberId, 7L, 7, System.currentTimeMillis(), false);
      consumer.stagePendingIntent(ev5, 0L);
      consumer.stagePendingIntent(ev7, 0L);
      consumer.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 8L,
          System.currentTimeMillis()));

      // V_client stays pinned at min(8, 5 - 1) = 4; ALL server arrivals stop now!
      assertThat(store.getCoveringWatermark(bucketId, memberId)).isEqualTo(8L);
      assertThat(store.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(4L);
      assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L);

      // Step 1: Retire first blocker v=5 -> V_client MUST advance strictly 4 -> 6 and emit ACK(6)
      assertThat(consumer.processEvent(ev5)).isTrue();
      assertThat(store.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(6L);
      assertThat(gate.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(6L);
      assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 6L);
      assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L, 6L);

      // Step 2: Retire LAST blocker v=7 <= 8 -> V_client advances strictly 6 -> 8 and emits ACK(8)
      assertThat(consumer.processEvent(ev7)).isTrue();
      assertThat(store.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(8L);
      assertThat(gate.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(8L);
      assertThat(consumer.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 8L);
      assertThat(emittedAcks).containsExactly(1L, 2L, 3L, 4L, 6L, 8L);
    }

    // --- Path 2: WAL crash recovery with mixed Window B (v=5) + Window A (v=7) under W_cov=8 ---
    Path walPath = Files.createTempFile("geode-pr4-multi-blocker-", ".wal");
    try {
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      RvvClientGate gate1 = new RvvClientGate();
      gate1.registerSubscription("sub-1");
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
      }, (phase, ev, id) -> {
        if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_EFFECT_BEFORE_WATERMARK_COMMIT
            && ev.getRegionVersion() == 5L) {
          throw new IllegalStateException("Window B crash on blocker v=5");
        }
      });
      for (long v = 1L; v <= 4L; v++) {
        consumer1.processEvent(new ContinuousVectorEvent("sub-1", "kw-" + v, 0.99f, bucketId,
            memberId, v, (int) v, System.currentTimeMillis(), false));
      }
      // Blocker v=5 completes effect + APPLIED force (Window B, unretired)
      boolean winB5 = false;
      try {
        consumer1.processEvent(new ContinuousVectorEvent("sub-1", "kw-5", 0.99f, bucketId, memberId,
            5L, 5, System.currentTimeMillis(), false));
      } catch (IllegalStateException expected) {
        winB5 = true;
      }
      assertThat(winB5).isTrue();
      // Blocker v=7 is durable PENDING only (Window A)
      consumer1.stagePendingIntent(new ContinuousVectorEvent("sub-1", "kw-7", 0.99f, bucketId,
          memberId, 7L, 7, System.currentTimeMillis(), false), 0L);
      wal1.forcePendingDurability();
      // Covering HB(8) arrives and durably persists OP_COVERING_WM(8) while V_client stays 4
      consumer1.processEvent(ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 8L,
          System.currentTimeMillis()));
      assertThat(wal1.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(4L);
      wal1.simulateCrashCloseWithoutFlush();

      // Reopen WAL with ZERO further server frames -> recover() deduplicates v=5, runs v=7 once,
      // retires both blockers, advances V_client cleanly to 8, and emits ACK(8)!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      try {
        RvvClientGate gate2 = new RvvClientGate();
        gate2.registerSubscription("sub-1");
        List<Long> executedOnRecovery = new ArrayList<>();
        List<Long> acksOnRecovery = new CopyOnWriteArrayList<>();
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2,
            (ev, id) -> executedOnRecovery.add(ev.getRegionVersion()));
        consumer2.setCheckpointAckListener((b, m, hw) -> acksOnRecovery.add(hw));

        assertThat(consumer2.recover()).isEqualTo(2);
        assertThat(executedOnRecovery).containsExactly(7L); // v=5 deduped (Win B), v=7 ran (Win A)
        assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
        assertThat(wal2.getCommittedWatermark("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(gate2.getHighWaterVersion("sub-1", bucketId, memberId)).isEqualTo(8L);
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 8L);
        assertThat(acksOnRecovery).containsExactly(8L);
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPath);
    }
  }

  /**
   * Proves R2 M1 (Held acknowledged version {@code v + 1} above open gap {@code v} both without
   * promotion on {@code B1} and after promotion to {@code B2}): a mutation ACK guarantees
   * {@code v + 1} is shadow-buffered on all promotable replicas (NOT contiguous enqueue while
   * earlier {@code v} is transiently missing). Reconnect at {@code v - 1} (or earlier) replays
   * strictly {@code (V_client, v - 1]}, and once {@code v} arrives ({@code < T_gap}), {@code v}
   * and {@code v + 1} drain contiguously in strict ascending order into live dispatch both on
   * surviving primary {@code B1} and on promoted backup {@code B2}.
   */
  @Test
  public void heldAcknowledgedVersionAboveOpenGapDrainsInOrderAfterReconnectOnPrimaryAndPromotedBackup() {
    final int bucketId = 284;
    final String memberId = "member-held-gap";
    final long missingV = 10L;
    final long heldVPlus1 = 11L;
    float[] vec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    // --- Schedule (b1): Without promotion (on surviving primary B1) ---
    {
      ContinuousVectorQueryService b1 = new ContinuousVectorQueryService(4);
      ContinuousVectorQueryService b2 = new ContinuousVectorQueryService(4);
      b1.registerSubscription("sub-main", vec, 0.90f);
      b2.registerSubscription("sub-main", vec, 0.90f);

      for (long v = 1L; v <= missingV - 1L; v++) {
        b1.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
        b2.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, false);
      }
      // v=10 transiently missing; acknowledged v+1=11 shadow-buffered on BOTH B1 and B2!
      assertThat(b1.onBucketMutation(bucketId, memberId, heldVPlus1, "k-11", vec, true)).isEmpty();
      b2.onBucketMutation(bucketId, memberId, heldVPlus1, "k-11", vec, false);

      assertThat(b1.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(9L);
      assertThat(b2.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(9L);
      assertThat(b1.getReceivedHeadVersion(bucketId, memberId)).isEqualTo(11L);
      assertThat(b2.getReceivedHeadVersion(bucketId, memberId)).isEqualTo(11L);
      assertThat(b1.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(1);

      b1.setCheckpointPinReplicator((RvvMonotonicVectorDispatcher.AckCheckpointPinReplicator) (b, m,
          sub, floor, pinnedCkpt) -> b2.applyReplicatedLowerPinWithAck(b, m, sub, floor,
              pinnedCkpt));

      List<ContinuousVectorEvent> deliveredB1 = new ArrayList<>();
      ContinuousVectorEventSink sinkB1 = ev -> {
        if (!ev.isHeartbeat()) {
          deliveredB1.add(ev);
        }
      };
      // Reconnect at v-1=9 (attaching live sink) -> replay is empty (9, 9], V_enq_dur=9
      RvvMonotonicVectorDispatcher.ReconnectAdmissionResult res =
          b1.admitAndReplayForReconnectWithResult("sub-client-b1", bucketId,
              Collections.singletonMap(memberId, missingV - 1L), sinkB1,
              () -> b1.addEventSink(sinkB1));
      assertThat(res.isAdmitted()).isTrue();
      assertThat(res.getDurableReplayFrontier(memberId)).isEqualTo(9L);
      assertThat(res.getLocalContiguousEnq(memberId)).isEqualTo(9L);
      assertThat(res.getReplayedEvents()).isEmpty();
      assertThat(deliveredB1).isEmpty();

      // Missing v=10 arrives (< T_gap) -> drains v=10 then held v+1=11 in strict ascending order!
      b1.onBucketMutation(bucketId, memberId, missingV, "k-10", vec, true);
      assertThat(deliveredB1)
          .extracting(ContinuousVectorEvent::getRegionVersion)
          .containsExactly(10L, 11L);
      assertThat(b1.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(11L);
      assertThat(b1.getDispatcher().getHoldbackSize(bucketId)).isZero();
      assertThat(b1.isResyncRequired(bucketId, memberId)).isFalse();
    }

    // --- Schedule (b2): After promotion to backup B2 while v=10 is still transiently missing ---
    {
      ContinuousVectorQueryService b1 = new ContinuousVectorQueryService(4);
      ContinuousVectorQueryService b2 = new ContinuousVectorQueryService(4);
      b1.registerSubscription("sub-main", vec, 0.90f);
      b2.registerSubscription("sub-main", vec, 0.90f);

      for (long v = 1L; v <= missingV - 1L; v++) {
        b1.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, true);
        b2.onBucketMutation(bucketId, memberId, v, "k-" + v, vec, false);
      }
      // v=10 transiently missing; acknowledged v+1=11 shadow-buffered on BOTH B1 and B2!
      b1.onBucketMutation(bucketId, memberId, heldVPlus1, "k-11", vec, true);
      b2.onBucketMutation(bucketId, memberId, heldVPlus1, "k-11", vec, false);

      // B1 crashes -> B2 promotes while v=10 is still open -> B2 replays 1..9 and holds 11!
      List<ContinuousVectorEvent> promoReplayed = b2.onPrimaryPromotion(bucketId);
      assertThat(promoReplayed)
          .extracting(ContinuousVectorEvent::getRegionVersion)
          .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
      assertThat(b2.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(9L);
      assertThat(b2.getNextExpectedVersion(bucketId, memberId)).isEqualTo(10L);
      assertThat(b2.getDispatcher().getHoldbackSize(bucketId)).isEqualTo(1);

      List<ContinuousVectorEvent> deliveredB2 = new ArrayList<>();
      ContinuousVectorEventSink sinkB2 = ev -> {
        if (!ev.isHeartbeat()) {
          deliveredB2.add(ev);
        }
      };
      // Client reconnects to promoted B2 at v-1=9 and attaches live sink
      RvvMonotonicVectorDispatcher.ReconnectAdmissionResult resB2 =
          b2.admitAndReplayForReconnectWithResult("sub-client-b2", bucketId,
              Collections.singletonMap(memberId, missingV - 1L), sinkB2,
              () -> b2.addEventSink(sinkB2));
      assertThat(resB2.isAdmitted()).isTrue();
      assertThat(resB2.getDurableReplayFrontier(memberId)).isEqualTo(9L);
      assertThat(resB2.getReplayedEvents()).isEmpty();
      assertThat(deliveredB2).isEmpty();

      // Missing v=10 arrives (< T_gap) on promoted B2 -> drains v=10 then held v+1=11 in order!
      b2.onBucketMutation(bucketId, memberId, missingV, "k-10", vec, true);
      assertThat(deliveredB2)
          .extracting(ContinuousVectorEvent::getRegionVersion)
          .containsExactly(10L, 11L);
      assertThat(b2.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(11L);
      assertThat(b2.getDispatcher().getHoldbackSize(bucketId)).isZero();
      assertThat(b2.isResyncRequired(bucketId, memberId)).isFalse();
    }
  }

  /**
   * Proves R1 M3 (Replay match-set retention under intervening subscription churn): each
   * {@link RvvMonotonicVectorDispatcher.TailMutation} captures its immutable admission match set
   * at mutation admission time on both primary and backup replicas. When {@code sub-old} is
   * unregistered and {@code sub-new} is registered between original mutation admission and
   * promoted-backup replay, BOTH promotion replay and reconnect replay reproduce the exact
   * admission-time tuple set ({@code sub-persist + sub-old}, zero spurious {@code sub-new}),
   * whereas subsequent post-churn mutations match {@code sub-persist + sub-new} (zero
   * {@code sub-old}).
   */
  @Test
  public void promotedBackupReplayPreservesExactAdmissionMatchSetUnderInterveningSubscriptionChurn() {
    final int bucketId = 285;
    final String memberP = "member-churn-P";
    final String memberS = "member-churn-S";
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    float[] orthogonalVec = new float[] {0.0f, 0.0f, 0.0f, 1.0f};

    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService backup = new ContinuousVectorQueryService(4);
    // Replicate primary's canonical admission match set to backup strictly BEFORE live dispatch/ACK
    primary.setCanonicalAdmissionMatchReplicator(
        (b, m, v, canonicalMatches, subGen) -> backup.applyReplicatedCanonicalAdmissionMatches(
            b, m, v, canonicalMatches, subGen));
    for (ContinuousVectorQueryService svc : new ContinuousVectorQueryService[] {primary, backup}) {
      svc.registerSubscription("sub-persist", matchVec, 0.90f);
      svc.registerSubscription("sub-old", matchVec, 0.90f);
      svc.registerSubscription("sub-zero", orthogonalVec, 0.95f);
    }

    // Admit v=1..10 on primary and backup; record exact admission tuples for unreceived tail 6..10
    List<String> expectedPreCrashTuples6To10 = new ArrayList<>();
    for (long v = 1L; v <= 10L; v++) {
      List<ContinuousVectorEvent> emitted =
          primary.onBucketMutation(bucketId, memberP, v, "doc-" + v, matchVec, true);
      backup.onBucketMutation(bucketId, memberP, v, "doc-" + v, matchVec, false);
      if (v >= 6L) {
        for (ContinuousVectorEvent ev : emitted) {
          expectedPreCrashTuples6To10.add(ev.getSubscriptionId() + "|" + ev.getKey() + "|"
              + ev.getBucketId() + "|" + ev.getMemberId() + "|" + ev.getRegionVersion() + "|"
              + ev.getSimilarityScore());
        }
      }
    }
    assertThat(expectedPreCrashTuples6To10).hasSize(10); // 5 versions x {sub-persist, sub-old}

    // Intervening subscription churn on backup STRICTLY BETWEEN admission and promotion/replay!
    assertThat(backup.unregisterSubscription("sub-old")).isTrue();
    backup.registerSubscription("sub-new", matchVec, 0.90f);

    // Primary crashes -> backup promotes and replays v=1..10: MUST reproduce exact admission set!
    List<ContinuousVectorEvent> promoReplayed = backup.onPrimaryPromotion(bucketId);
    List<String> promoTuples6To10 = new ArrayList<>();
    for (ContinuousVectorEvent ev : promoReplayed) {
      assertThat(ev.isReplayed()).isTrue();
      assertThat(ev.getSubscriptionId()).isNotEqualTo("sub-new");
      if (ev.getRegionVersion() >= 6L) {
        promoTuples6To10.add(ev.getSubscriptionId() + "|" + ev.getKey() + "|" + ev.getBucketId()
            + "|" + ev.getMemberId() + "|" + ev.getRegionVersion() + "|" + ev.getSimilarityScore());
      }
    }
    assertThat(promoTuples6To10).containsExactlyInAnyOrderElementsOf(expectedPreCrashTuples6To10);

    // Reconnect replay from V_client=5 on promoted backup ALSO reproduces exact admission tuples!
    List<ContinuousVectorEvent> reconnectReplayed = backup.admitAndReplayForReconnect("client-sub",
        bucketId, Collections.singletonMap(memberP, 5L));
    List<String> reconnectTuples = new ArrayList<>();
    for (ContinuousVectorEvent ev : reconnectReplayed) {
      assertThat(ev.getSubscriptionId()).isNotEqualTo("sub-new");
      reconnectTuples.add(ev.getSubscriptionId() + "|" + ev.getKey() + "|" + ev.getBucketId() + "|"
          + ev.getMemberId() + "|" + ev.getRegionVersion() + "|" + ev.getSimilarityScore());
    }
    assertThat(reconnectTuples).containsExactlyInAnyOrderElementsOf(expectedPreCrashTuples6To10);

    // Post-churn live mutations on promoted backup reflect updated set: sub-persist + sub-new ONLY
    List<String> expectedPostChurnTuples = new ArrayList<>();
    for (long v = 1L; v <= 3L; v++) {
      List<ContinuousVectorEvent> live =
          backup.onBucketMutation(bucketId, memberS, v, "post-" + v, matchVec, true);
      assertThat(live).extracting(ContinuousVectorEvent::getSubscriptionId)
          .containsExactlyInAnyOrder("sub-persist", "sub-new");
      for (ContinuousVectorEvent ev : live) {
        expectedPostChurnTuples.add(ev.getSubscriptionId() + "|" + ev.getKey() + "|"
            + ev.getBucketId() + "|" + ev.getMemberId() + "|" + ev.getRegionVersion() + "|"
            + ev.getSimilarityScore());
      }
    }

    // Second round of subscription churn after post-churn admission still preserves m_S tuples!
    assertThat(backup.unregisterSubscription("sub-new")).isTrue();
    backup.registerSubscription("sub-later", matchVec, 0.90f);
    List<ContinuousVectorEvent> postChurnReconnect = backup.replayUncheckpointedForReconnect(
        bucketId, Collections.singletonMap(memberP, 10L));
    List<String> replayedPostChurnTuples = new ArrayList<>();
    for (ContinuousVectorEvent ev : postChurnReconnect) {
      if (memberS.equals(ev.getMemberId())) {
        replayedPostChurnTuples.add(ev.getSubscriptionId() + "|" + ev.getKey() + "|"
            + ev.getBucketId() + "|" + ev.getMemberId() + "|" + ev.getRegionVersion() + "|"
            + ev.getSimilarityScore());
      }
    }
    assertThat(replayedPostChurnTuples)
        .containsExactlyInAnyOrderElementsOf(expectedPostChurnTuples);
  }

  /**
   * Proves R1 M4 + R2 M4 (Integrated mid-frame client crash &amp; reconnect with
   * {@code OP_COVERING_WM(12)} crash-prefix classification across intact-unforced, torn, and
   * absent WAL variants): exercises multi-subscription frame {@code v=10}
   * ({@code sub-1, sub-2, sub-3}) + covering watermark {@code OP_COVERING_WM(12)} where the client
   * applies {@code sub-1} to an idempotent sink and crashes strictly partway through the
   * multi-subscription frame BEFORE {@code OP_APPLIED} force, reopens WAL from disk, proves
   * {@code V_client} stays capped {@code < 10} while any blocker remains, reconnects to the server
   * RVV dispatcher while replay + covering {@code HB(12)} are pending, drains/deduplicates through
   * the idempotent sink, and reconciles
   * {@code ACK-time oracle == recovered WAL == committed idempotent sink effects == final ACK(12)}.
   */
  @Test
  public void integratedMidFrameClientCrashAndReconnectWithCoveringWatermarkReconcilesAllOracles()
      throws Exception {
    runIntegratedMidFrameCrashWithCoveringWatermarkVariant("INTACT_UNFORCED", 286);
    runIntegratedMidFrameCrashWithCoveringWatermarkVariant("TORN", 287);
    runIntegratedMidFrameCrashWithCoveringWatermarkVariant("ABSENT", 288);
  }

  private void runIntegratedMidFrameCrashWithCoveringWatermarkVariant(String coveringMode,
      int bucketId) throws Exception {
    final String memberId = "member-integrated-" + coveringMode;
    float[] matchVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    List<String> subIds = java.util.Arrays.asList("sub-1", "sub-2", "sub-3");

    Path walPath = Files.createTempFile("geode-pr4-integrated-" + coveringMode + "-", ".wal");
    try {
      // Server RVV dispatcher with 3 matching subscriptions
      ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
      server.setHeartbeatIntervalEvents(64);
      for (String subId : subIds) {
        server.registerSubscription(subId, matchVec, 0.90f);
      }

      // ACK-time oracle & idempotent external sink
      Set<IdempotentRvvConsumer.EventDeliveryId> ackTimeOracle = new HashSet<>();
      Map<IdempotentRvvConsumer.EventDeliveryId, AtomicInteger> sinkApplyCounts =
          new ConcurrentHashMap<>();
      Set<IdempotentRvvConsumer.EventDeliveryId> committedSinkEffects =
          Collections.synchronizedSet(new HashSet<>());

      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      RvvClientGate gate1 = new RvvClientGate();
      subIds.forEach(gate1::registerSubscription);

      AtomicBoolean sub1AppliedForV10 = new AtomicBoolean(false);
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, (ev, id) -> {
        // Idempotent external sink keyed by EventDeliveryId
        committedSinkEffects.add(id);
        sinkApplyCounts.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
        if (ev.getRegionVersion() == 10L && "sub-1".equals(id.getSubscriptionId())) {
          sub1AppliedForV10.set(true);
        }
      }, (phase, ev, id) -> {
        // Crash strictly partway through multi-sub frame v=10: AFTER sub-1 applied to idempotent
        // sink, BEFORE sub-2 executes and BEFORE batched OP_APPLIED force!
        if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
            && ev.getRegionVersion() == 10L
            && "sub-2".equals(id.getSubscriptionId())) {
          throw new IllegalStateException("Mid-frame crash before sub-2 and OP_APPLIED force");
        }
      });

      ContinuousVectorEventSink sink1 =
          consumer1.createOrderedSessionSink(bucketId, consumer1.getActiveSessionEpoch(bucketId));
      server.addEventSink(sink1);

      // Healthy frames v=1..9 -> 27 tuples committed and ACKed to server
      for (long v = 1L; v <= 9L; v++) {
        List<ContinuousVectorEvent> matched =
            server.onBucketMutation(bucketId, memberId, v, "ki-" + v, matchVec, true);
        for (ContinuousVectorEvent ev : matched) {
          ackTimeOracle.add(IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev));
        }
      }
      assertThat(ackTimeOracle).hasSize(27);
      assertThat(committedSinkEffects).isEqualTo(ackTimeOracle);
      assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 9L);
      wal1.forceAppliedAndWatermarkDurability();
      server.acknowledgeCheckpoint(bucketId, memberId, 9L);

      // Frame v=10 matches all 3 subs -> Phase-1 atomic PENDING force succeeds, sub-1 applies to
      // idempotent sink, then process crashes strictly before sub-2 and before OP_APPLIED force!
      long appliedForcesBeforeV10 = wal1.getAppliedForceCount();
      boolean crashedMidFrame = false;
      try {
        server.onBucketMutation(bucketId, memberId, 10L, "ki-10", matchVec, true);
      } catch (IllegalStateException expected) {
        crashedMidFrame = true;
      }
      assertThat(crashedMidFrame).isTrue();
      assertThat(sub1AppliedForV10.get()).isTrue();
      assertThat(wal1.getAppliedForceCount()).isEqualTo(appliedForcesBeforeV10);
      for (String subId : subIds) {
        ackTimeOracle.add(new IdempotentRvvConsumer.EventDeliveryId(subId, bucketId, memberId,
            10L));
      }
      assertThat(ackTimeOracle).hasSize(30);
      assertThat(committedSinkEffects).hasSize(28); // 27 + sub-1(v=10) only!

      // Detach crashed sink; server also admits non-matching v=11, 12 so HB(12) covers v=10..12
      server.removeEventSink(sink1);
      server.onNonMatchingBucketVersion(bucketId, memberId, 11L);
      server.onNonMatchingBucketVersion(bucketId, memberId, 12L);
      assertThat(server.getEnqueuedHeadVersion(bucketId, memberId)).isEqualTo(12L);

      // Drop unforced OP_APPLIED(sub-1, 10) and inject exact OP_COVERING_WM(12) crash prefix:
      if ("INTACT_UNFORCED".equals(coveringMode)) {
        // Re-open channel state without flushing OP_APPLIED, then append intact unforced
        // OP_COVERING_WM(12) to channel without force(true)
        wal1.simulateCrashCloseWithoutFlush();
        IdempotentRvvConsumer.FileBackedDurableDeliveryStore preCrashCov =
            IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
        preCrashCov.persistCoveringWatermark(bucketId, memberId, 12L);
        preCrashCov.flushBufferToChannelWithoutForce();
        preCrashCov.simulateCrashCloseWithoutFlush();
      } else if ("TORN".equals(coveringMode)) {
        wal1.simulateCrashCloseWithoutFlush();
        IdempotentRvvConsumer.FileBackedDurableDeliveryStore preCrashCov =
            IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
        preCrashCov.persistCoveringWatermark(bucketId, memberId, 12L);
        int tornBytes = Math.max(4, preCrashCov.getBufferedUnforcedBytes() / 2);
        preCrashCov.simulateCrashWithPartialUnforcedAppend(tornBytes);
      } else {
        // ABSENT: OP_COVERING_WM(12) never flushed to disk before crash
        wal1.persistCoveringWatermark(bucketId, memberId, 12L);
        wal1.simulateCrashCloseWithoutFlush();
      }

      // Reopen WAL from disk on restarted client
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      try {
        // Verify exact OP_COVERING_WM(12) crash-prefix classification on open()
        if ("INTACT_UNFORCED".equals(coveringMode)) {
          assertThat(wal2.getTruncatedTailBytesOnOpen()).isZero();
          assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isEqualTo(12L);
        } else if ("TORN".equals(coveringMode)) {
          assertThat(wal2.getTruncatedTailBytesOnOpen()).isGreaterThan(0L);
          assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isZero();
        } else {
          assertThat(wal2.getTruncatedTailBytesOnOpen()).isZero();
          assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isZero();
        }

        // All 3 durable PENDING(10) blockers survive and V_client stays STRICTLY capped < 10!
        assertThat(wal2.getPendingIntentsOrdered()).hasSize(3);
        assertThat(wal2.getCommittedHighWaterByMember(bucketId, subIds)).containsEntry(memberId,
            9L);

        RvvClientGate gate2 = new RvvClientGate();
        subIds.forEach(gate2::registerSubscription);
        List<Long> emittedAcks = new CopyOnWriteArrayList<>();
        List<Long> hwObservedDuringMidRecovery = new CopyOnWriteArrayList<>();
        AtomicInteger recoveryOrderIdx = new AtomicInteger();

        IdempotentRvvConsumer[] consumerHolder = new IdempotentRvvConsumer[1];
        IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, (ev, id) -> {
          int step = recoveryOrderIdx.incrementAndGet();
          if (step <= 3) {
            // While ANY blocker of frame v=10 is still unretired, V_client MUST stay < 10 and
            // ZERO ACK(12) may have been emitted!
            long currentHw = consumerHolder[0].getCommittedHighWaterByMember(bucketId)
                .getOrDefault(memberId, 0L);
            hwObservedDuringMidRecovery.add(currentHw);
            assertThat(currentHw).isLessThan(10L);
            assertThat(emittedAcks).doesNotContain(12L);
          }
          // Idempotent external sink: deduplicates sub-1(v=10), commits sub-2 & sub-3 once!
          committedSinkEffects.add(id);
          sinkApplyCounts.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
        });
        consumerHolder[0] = consumer2;
        consumer2.setCheckpointAckListener((b, m, hw) -> emittedAcks.add(hw));

        // Prove V_client < 10 BEFORE recover()
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 9L);

        // Drain durable PENDING(10) blockers through recover()
        assertThat(consumer2.recover()).isEqualTo(3);
        assertThat(hwObservedDuringMidRecovery).containsExactly(9L, 9L, 9L);
        assertThat(wal2.getPendingIntentsOrdered()).isEmpty();

        if ("INTACT_UNFORCED".equals(coveringMode)) {
          // Intact W_cov=12 immediately emits deferred ACK(12) strictly AFTER last blocker retires!
          assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId,
              12L);
          assertThat(emittedAcks).containsExactly(12L);
        } else {
          // Torn / absent W_cov -> V_client stops at 10 (ACK(10)) until reconnect HB(12) arrives!
          assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId,
              10L);
          assertThat(emittedAcks).containsExactly(10L);
        }

        // Reconnect to server RVV dispatcher while replay + covering HB(12) are pending!
        // (For INTACT_UNFORCED, also replay from pre-crash 9 to verify duplicate suppression!)
        Map<String, Long> reconnectHw = "INTACT_UNFORCED".equals(coveringMode)
            ? Collections.singletonMap(memberId, 9L)
            : consumer2.getCommittedHighWaterByMember(bucketId);
        ContinuousVectorEventSink sink2 =
            consumer2.createOrderedSessionSink(bucketId, consumer2.getActiveSessionEpoch(bucketId));
        server.admitAndReplayForReconnect("sub-client-" + coveringMode, bucketId, reconnectHw,
            sink2, () -> server.addEventSink(sink2));

        // Reconcile ALL 4 ORACLES:
        // 1. Committed idempotent sink effects == ACK-time oracle (exact 30 unique tuples, 0 miss)
        assertThat(committedSinkEffects).isEqualTo(ackTimeOracle);
        assertThat(committedSinkEffects).hasSize(30);
        // sub-2 and sub-3 executed strictly once; sub-1(v=10) deduplicated in idempotent sink
        // (zero duplicate committed effects, and replay of v=10 produced ZERO extra executions!)
        for (IdempotentRvvConsumer.EventDeliveryId id : ackTimeOracle) {
          if (id.getRegionVersion() == 10L && "sub-1".equals(id.getSubscriptionId())) {
            // Executed once before crash + once on Window-A WAL recovery (deduped by idempotent
            // sink), NEVER a 3rd time on server replay!
            assertThat(sinkApplyCounts.get(id).get()).isEqualTo(2);
          } else {
            assertThat(sinkApplyCounts.get(id).get()).isEqualTo(1);
          }
        }

        // 2. Recovered WAL == ACK-time oracle & final committed watermark == 12 across all 3 subs
        assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
        assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isEqualTo(12L);
        for (IdempotentRvvConsumer.EventDeliveryId id : ackTimeOracle) {
          assertThat(wal2.isEffectApplied(id)).isTrue();
        }
        for (String subId : subIds) {
          assertThat(wal2.getCommittedWatermark(subId, bucketId, memberId)).isEqualTo(12L);
          assertThat(gate2.getHighWaterVersion(subId, bucketId, memberId)).isEqualTo(12L);
        }

        // 3. Final checkpoint ACK(12) reconciles cleanly on server (V_ckpt == 12, tail == 0)
        assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 12L);
        assertThat(emittedAcks.get(emittedAcks.size() - 1)).isEqualTo(12L);
        server.acknowledgeCheckpoint(bucketId, memberId, emittedAcks.get(emittedAcks.size() - 1));
        assertThat(server.getCheckpointVersion(bucketId, memberId)).isEqualTo(12L);
        assertThat(server.getTailSize(bucketId, memberId)).isZero();
      } finally {
        wal2.close();
      }
    } finally {
      Files.deleteIfExists(walPath);
    }
  }

  /**
   * R1 M4 + R2 M3 JUnit test: exercises the exact adversarial schedule where backup captures
   * speculative local matches under generation {@code g0}, subscription add AND remove commit on
   * both replicas strictly between backup capture and primary capture ({@code g1}), primary
   * replicates its authoritative canonical match set (and {@code g1}) to backup BEFORE
   * dispatch/ACK and crashes, and promoted backup replays the EXACT primary-authoritative match
   * set. Also verifies reverse arrival order (canonical arrives before backup local capture).
   */
  @Test
  public void canonicalAdmissionMatchSetReplicatesFromPrimaryToBackupUnderAdversarialChurnSchedule() {
    float[] q = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService backup = new ContinuousVectorQueryService(4);

    // Wire synchronous primary -> backup canonical match replication BEFORE dispatch/ACK
    primary.setCanonicalAdmissionMatchReplicator(
        (b, m, v, canonicalMatches, subGen) -> backup.applyReplicatedCanonicalAdmissionMatches(
            b, m, v, canonicalMatches, subGen));

    // Initial generation g0: {sub-persist, sub-old} on both replicas
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, backup}) {
      node.registerSubscription("sub-persist", q, 0.90f);
      node.registerSubscription("sub-old", q, 0.90f);
    }
    long g0 = primary.getSubscriptionGeneration();

    // Version 1 admitted cleanly under g0 on both replicas
    backup.onBucketMutation(0, "mP", 1L, "doc-1", q, false);
    List<ContinuousVectorEvent> primaryV1 = primary.onBucketMutation(0, "mP", 1L, "doc-1", q, true);
    assertThat(primaryV1).extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-old");

    // Adversarial version 2:
    // Step A: Backup captures speculative local matches under g0 = {sub-persist, sub-old}
    backup.onBucketMutation(0, "mP", 2L, "doc-2", q, false);
    RvvMonotonicVectorDispatcher.TailMutation backupSpeculativeV2 =
        backup.getRetainedTailMutation(0, "mP", 2L);
    assertThat(backupSpeculativeV2).isNotNull();
    assertThat(backupSpeculativeV2.isCanonicalAdmissionMatches()).isFalse();
    assertThat(backupSpeculativeV2.getAdmissionMatches())
        .extracting(ChordalVoronoiRouter.MatchResult::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-old");

    // Step B: Pause strictly between backup capture and primary capture -> commit BOTH
    // unregisterSubscription("sub-old") AND registerSubscription("sub-new") on both replicas!
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, backup}) {
      assertThat(node.unregisterSubscription("sub-old")).isTrue();
      node.registerSubscription("sub-new", q, 0.90f);
    }
    long g1 = primary.getSubscriptionGeneration();
    assertThat(g1).isGreaterThan(g0);

    // Step C: Primary admits v=2 under g1 -> replicates canonical {sub-persist, sub-new} (gen g1)
    // to backup strictly BEFORE dispatch/ACK!
    List<ContinuousVectorEvent> primaryV2 = primary.onBucketMutation(0, "mP", 2L, "doc-2", q, true);
    assertThat(primaryV2).extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");

    RvvMonotonicVectorDispatcher.TailMutation backupCanonicalV2 =
        backup.getRetainedTailMutation(0, "mP", 2L);
    assertThat(backupCanonicalV2.isCanonicalAdmissionMatches()).isTrue();
    assertThat(backupCanonicalV2.getSubscriptionGeneration()).isEqualTo(g1);
    assertThat(backupCanonicalV2.getAdmissionMatches())
        .extracting(ChordalVoronoiRouter.MatchResult::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");

    // Step D: Reverse arrival order for v=3: primary canonical replication arrives BEFORE backup
    // local entry capture while backup is temporarily still observing churn!
    List<ContinuousVectorEvent> primaryV3 = primary.onBucketMutation(0, "mP", 3L, "doc-3", q, true);
    assertThat(primaryV3).extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");
    // Now backup mutates subscriptions again (removing sub-new) BEFORE local v=3 arrival
    backup.unregisterSubscription("sub-new");
    backup.onBucketMutation(0, "mP", 3L, "doc-3", q, false);
    RvvMonotonicVectorDispatcher.TailMutation backupCanonicalV3 =
        backup.getRetainedTailMutation(0, "mP", 3L);
    assertThat(backupCanonicalV3.isCanonicalAdmissionMatches()).isTrue();
    assertThat(backupCanonicalV3.getSubscriptionGeneration()).isEqualTo(g1);
    assertThat(backupCanonicalV3.getAdmissionMatches())
        .extracting(ChordalVoronoiRouter.MatchResult::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");

    // Step E: Primary crashes -> backup promotes and replays EXACT primary-authoritative match sets
    List<ContinuousVectorEvent> replayed = backup.onPrimaryPromotion(0);
    assertThat(replayed).filteredOn(e -> e.getRegionVersion() == 1L)
        .extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-old");
    assertThat(replayed).filteredOn(e -> e.getRegionVersion() == 2L)
        .extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");
    assertThat(replayed).filteredOn(e -> e.getRegionVersion() == 3L)
        .extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");
  }

  /**
   * R1 M5 + R2 M4 JUnit test: verifies BOTH supported Window A sink contracts (Contract S1:
   * idempotent sink keyed by {@code (subId, b, m, v)}; Contract S2: transactional sink atomically
   * committing {@code (effect, dedupKey)} in one transaction for a non-idempotent counter/ledger)
   * recovering from a committed multi-subscription {@code PENDING} frame followed by a proper
   * prefix of valid {@code APPLIED} records ({@code sub-1}) PLUS a torn {@code APPLIED} record
   * ({@code sub-2}) after {@code sub-2}'s external sink effect already committed!
   */
  @Test
  public void windowACrashRecoveryWithProperPrefixValidAppliedAndTornAppliedPreservesExactOnceUnderContractsS1AndS2()
      throws Exception {
    for (String contract : new String[] {"S1_IDEMPOTENT", "S2_TRANSACTIONAL"}) {
      Path walPath = Files.createTempFile("rvv-wal-" + contract + "-", ".wal");
      try {
        int bucketId = 0;
        String memberId = "mP";
        List<String> subIds = Arrays.asList("sub-1", "sub-2", "sub-3");

        // External Contract S1 state: idempotent keyed map (upsert by EventDeliveryId)
        Map<IdempotentRvvConsumer.EventDeliveryId, String> s1KeyedUpsertStore =
            new ConcurrentHashMap<>();
        // External Contract S2 state: non-idempotent counter + atomic dedup table in 1 tx
        Object s2TxLock = new Object();
        Set<IdempotentRvvConsumer.EventDeliveryId> s2DedupTable = new HashSet<>();
        AtomicInteger s2NonIdempotentCounter = new AtomicInteger();
        AtomicInteger s2DedupSuppressedRetries = new AtomicInteger();
        Map<IdempotentRvvConsumer.EventDeliveryId, AtomicInteger> handlerInvocations =
            new ConcurrentHashMap<>();

        IdempotentRvvConsumer.EffectHandler sinkHandler = (ev, id) -> {
          handlerInvocations.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
          if ("S1_IDEMPOTENT".equals(contract)) {
            // Contract S1: idempotent keyed upsert
            s1KeyedUpsertStore.put(id, ev.getKey() + "@" + ev.getRegionVersion());
          } else {
            // Contract S2: single atomic sink transaction committing (non-idempotent counter++,
            // dedupKey) and suppressing retries on dedupKey collision
            synchronized (s2TxLock) {
              if (!s2DedupTable.add(id)) {
                s2DedupSuppressedRetries.incrementAndGet();
                return;
              }
              s2NonIdempotentCounter.incrementAndGet();
            }
          }
        };

        List<ContinuousVectorEvent> multiSubFrame = Arrays.asList(
            new ContinuousVectorEvent("sub-1", "k10", 0.99f, bucketId, memberId, 10L, 1, 1000L,
                false),
            new ContinuousVectorEvent("sub-2", "k10", 0.99f, bucketId, memberId, 10L, 1, 1000L,
                false),
            new ContinuousVectorEvent("sub-3", "k10", 0.99f, bucketId, memberId, 10L, 1, 1000L,
                false));

        IdempotentRvvConsumer.EventDeliveryId id1 =
            IdempotentRvvConsumer.EventDeliveryId.fromEvent(multiSubFrame.get(0));
        IdempotentRvvConsumer.EventDeliveryId id2 =
            IdempotentRvvConsumer.EventDeliveryId.fromEvent(multiSubFrame.get(1));
        IdempotentRvvConsumer.EventDeliveryId id3 =
            IdempotentRvvConsumer.EventDeliveryId.fromEvent(multiSubFrame.get(2));

        // Phase 1: durably commit multi-subscription PENDING frame (sub-1, sub-2, sub-3)
        IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
            IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
        wal1.beginPendingFrame();
        for (ContinuousVectorEvent ev : multiSubFrame) {
          IdempotentRvvConsumer.EventDeliveryId id =
              IdempotentRvvConsumer.EventDeliveryId.fromEvent(ev);
          wal1.stagePendingIntentIfAbsent(ev, id);
          wal1.persistReceivedWatermark(ev.getSubscriptionId(), bucketId, memberId, 10L);
        }
        wal1.commitPendingFrame();
        wal1.forcePendingDurability();

        // Phase 2 partial execution before crash:
        // 1) sub-1 executes on sink and its OP_APPLIED lands intact (proper prefix of valid
        // APPLIED)
        sinkHandler.apply(multiSubFrame.get(0), id1);
        wal1.markEffectAppliedIfAbsent(id1);
        wal1.flushBufferToChannelWithoutForce();

        // 2) sub-2 executes on sink (Window A: sink committed!), buffers OP_APPLIED(sub-2), then
        // crashes mid-append leaving a TORN OP_APPLIED(sub-2) record at EOF!
        sinkHandler.apply(multiSubFrame.get(1), id2);
        wal1.markEffectAppliedIfAbsent(id2);
        int applied2Bytes = wal1.getBufferedUnforcedBytes();
        assertThat(applied2Bytes).isGreaterThan(10);
        wal1.simulateCrashWithPartialUnforcedAppend(applied2Bytes / 2);

        // Phase 3: Restart client, reopen WAL -> truncates torn OP_APPLIED(sub-2), preserves
        // committed PENDING frame + valid OP_APPLIED(sub-1)!
        IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
            IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
        try {
          assertThat(wal2.getTruncatedTailBytesOnOpen()).isEqualTo(applied2Bytes / 2);
          assertThat(wal2.getIncompleteFramesTruncatedOnOpen()).isZero();
          assertThat(wal2.getPendingIntentsOrdered()).hasSize(3);
          assertThat(wal2.isEffectApplied(id1)).isTrue();
          assertThat(wal2.isEffectApplied(id2)).isFalse();
          assertThat(wal2.isEffectApplied(id3)).isFalse();

          RvvClientGate gate2 = new RvvClientGate();
          subIds.forEach(gate2::registerSubscription);
          IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, sinkHandler);
          assertThat(consumer2.recover()).isEqualTo(3);

          // sub-1 was NOT re-invoked (valid OP_APPLIED survived); sub-2 WAS retried (Window A)
          // and safely deduplicated by S1/S2; sub-3 executed once!
          assertThat(handlerInvocations.get(id1).get()).isEqualTo(1);
          assertThat(handlerInvocations.get(id2).get()).isEqualTo(2);
          assertThat(handlerInvocations.get(id3).get()).isEqualTo(1);

          if ("S1_IDEMPOTENT".equals(contract)) {
            assertThat(s1KeyedUpsertStore).hasSize(3)
                .containsKeys(id1, id2, id3);
          } else {
            assertThat(s2NonIdempotentCounter.get()).isEqualTo(3);
            assertThat(s2DedupTable).containsExactlyInAnyOrder(id1, id2, id3);
            assertThat(s2DedupSuppressedRetries.get()).isEqualTo(1);
          }

          assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
          assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId,
              10L);
        } finally {
          wal2.close();
        }
      } finally {
        Files.deleteIfExists(walPath);
      }
    }
  }

  /**
   * R1 M5 JUnit stress test: verifies concurrent multi-subscription frame delivery, out-of-order
   * per-subscription predecessor drains ({@code drainPendingBeforeLocked}), {@code recover()}, and
   * {@code prepareForReconnect(bucketId)} obey strict global lock ordering {@code L1 -> L2(lex) ->
   * L3 -> L4 -> L5} with zero deadlock and zero duplicate or lost side effects.
   */
  @Test
  public void crossSubscriptionConcurrentPredecessorDrainAndRecoverMaintainsStrictLockOrderWithoutDeadlock()
      throws Exception {
    RvvClientGate gate = new RvvClientGate();
    List<String> subs = Arrays.asList("sub-a", "sub-b", "sub-c", "sub-d");
    subs.forEach(gate::registerSubscription);
    IdempotentRvvConsumer.InMemoryDurableDeliveryStore store =
        new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
    Set<IdempotentRvvConsumer.EventDeliveryId> applied = ConcurrentHashMap.newKeySet();
    AtomicInteger totalApplies = new AtomicInteger();
    IdempotentRvvConsumer consumer = new IdempotentRvvConsumer(gate, store, (ev, id) -> {
      assertThat(applied.add(id)).isTrue();
      totalApplies.incrementAndGet();
    });

    ExecutorService pool = Executors.newFixedThreadPool(6);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int s = 0; s < subs.size(); s++) {
        final String subId = subs.get(s);
        futures.add(pool.submit(() -> {
          // Stage v=1..20 out of order to trigger drainPendingBeforeLocked concurrently across subs
          for (long v = 1; v <= 20; v += 2) {
            ContinuousVectorEvent ev1 =
                new ContinuousVectorEvent(subId, "k-" + v, 0.95f, 0, "mP", v, 1, v * 10L, false);
            ContinuousVectorEvent ev2 = new ContinuousVectorEvent(subId, "k-" + (v + 1), 0.95f, 0,
                "mP", v + 1, 1, (v + 1) * 10L, false);
            consumer.stagePendingIntent(ev1);
            consumer.stagePendingIntent(ev2);
            // Execute v+1 first to force drainPendingBeforeLocked for v
            consumer.processEvent(ev2);
            consumer.processEvent(ev1);
          }
        }));
      }
      futures.add(pool.submit(() -> {
        for (int i = 0; i < 15; i++) {
          consumer.recover();
          Thread.yield();
        }
      }));
      futures.add(pool.submit(() -> {
        for (int i = 0; i < 10; i++) {
          consumer.prepareForReconnect(0);
          Thread.yield();
        }
      }));
      for (Future<?> f : futures) {
        f.get(15, TimeUnit.SECONDS);
      }
      consumer.recover();
      assertThat(totalApplies.get()).isEqualTo(subs.size() * 20);
      assertThat(applied).hasSize(subs.size() * 20);
      assertThat(store.getPendingIntentsOrdered()).isEmpty();
      assertThat(consumer.getCommittedHighWaterByMember(0)).containsEntry("mP", 20L);
    } finally {
      pool.shutdownNow();
    }
  }

  /**
   * R2 M5 JUnit test: verifies server-side {@code sessionEpoch} fencing strictly rejects delayed
   * ACKs carrying {@code sessionEpoch < currentClientSessionEpoch} after a reconnect/lower-pin
   * bumped the client's session epoch on BOTH primary and promoted backup replicas, preventing
   * stale ACKs from advancing {@code V_ckpt} or compacting past a lower-pinned watermark.
   */
  @Test
  public void staleSessionEpochAckRejectedAfterReconnectLowerPinOnPrimaryAndPromotedBackup() {
    float[] q = new float[] {1.0f, 0.0f, 0.0f, 0.0f};

    // Part 1: Single-client sessionEpoch fencing on acknowledgeCheckpoint
    ContinuousVectorQueryService singlePrimary = new ContinuousVectorQueryService(4);
    singlePrimary.registerSubscription("sub-1", q, 0.90f);
    for (long v = 1; v <= 10; v++) {
      singlePrimary.onBucketMutation(0, "mP", v, "sdoc-" + v, q, true);
    }
    assertThat(singlePrimary.acknowledgeCheckpoint(0, "mP", 5L, 1L)).isTrue();
    assertThat(singlePrimary.getCheckpointVersion(0, "mP")).isEqualTo(5L);
    assertThat(singlePrimary.getClientSessionEpoch(0)).isEqualTo(1L);

    // Reconnect bumps client session epoch to 2 while keeping V_ckpt pinned at 5
    assertThat(singlePrimary.advanceClientSessionEpoch(0, 2L)).isTrue();
    // Delayed stale ACK(10, epoch=1) arrives -> strictly rejected!
    assertThat(singlePrimary.acknowledgeCheckpoint(0, "mP", 10L, 1L)).isFalse();
    assertThat(singlePrimary.getCheckpointVersion(0, "mP")).isEqualTo(5L);
    assertThat(singlePrimary.getReplayFloorVersion(0, "mP")).isEqualTo(5L);
    assertThat(singlePrimary.getTailSize(0, "mP")).isEqualTo(5);
    assertThat(singlePrimary.getStaleSessionAcksRejectedCount()).isEqualTo(1L);

    // Current-epoch ACK(10, epoch=2) is accepted and compacts tail cleanly
    assertThat(singlePrimary.acknowledgeCheckpoint(0, "mP", 10L, 2L)).isTrue();
    assertThat(singlePrimary.getCheckpointVersion(0, "mP")).isEqualTo(10L);
    assertThat(singlePrimary.getTailSize(0, "mP")).isZero();

    // Part 2: Multi-subscriber reconnect lower-pin with sessionEpoch replication to backup
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService backup = new ContinuousVectorQueryService(4);
    primary.registerSubscription("sub-main", q, 0.90f);
    backup.registerSubscription("sub-main", q, 0.90f);
    primary.setCheckpointPinReplicator(
        new RvvMonotonicVectorDispatcher.CheckpointPinReplicator() {
          @Override
          public void replicateFloorAndCheckpointPin(int bucketId, String memberId,
              String subscriberId, long replayFloor, long checkpointVersion) {
            backup.applyReplicatedLowerPinWithAck(bucketId, memberId, subscriberId, replayFloor,
                checkpointVersion, 0L);
          }

          @Override
          public RvvMonotonicVectorDispatcher.LowerPinAck replicateFloorAndCheckpointPinWithAck(
              int bucketId, String memberId, String subscriberId, long replayFloor,
              long checkpointVersion, long sessionEpoch) {
            return backup.applyReplicatedLowerPinWithAck(bucketId, memberId, subscriberId,
                replayFloor, checkpointVersion, sessionEpoch);
          }
        });

    for (long v = 1; v <= 10; v++) {
      backup.onBucketMutation(0, "mP", v, "mdoc-" + v, q, false);
      primary.onBucketMutation(0, "mP", v, "mdoc-" + v, q, true);
    }
    // Fast subscriber advances logical V_ckpt to 8 while physical floor stays at 4
    primary.registerSubscriberForCheckpoint("sub-fast");
    primary.acknowledgeSubscriberCheckpoint("sub-fast", 0, "mP", 4L, 1L);
    primary.recordReplicatedCheckpoint(0, "mP", 8L);
    backup.applyReplicatedFloorAndCheckpoint(0, "mP", 4L, 8L);
    backup.registerSubscriberForCheckpoint("sub-fast");
    backup.acknowledgeSubscriberCheckpoint("sub-fast", 0, "mP", 4L, 1L);

    // Returning subscriber sub-ret reconnects in sessionEpoch=2 at V_client=5 -> lower-pins V_ckpt
    // from 8 to 5 on BOTH primary and backup and bumps sub-ret's sessionEpoch to 2!
    RvvMonotonicVectorDispatcher.ReconnectAdmissionResult res =
        primary.admitAndReplayForReconnectWithResult("sub-ret", 0,
            Collections.singletonMap("mP", 5L), 2L, null, null);
    assertThat(res.isAdmitted()).isTrue();
    assertThat(primary.getCheckpointVersion(0, "mP")).isEqualTo(5L);
    assertThat(primary.getSubscriberSessionEpoch("sub-ret", 0)).isEqualTo(2L);
    assertThat(backup.getCheckpointVersion(0, "mP")).isEqualTo(5L);
    assertThat(backup.getSubscriberSessionEpoch("sub-ret", 0)).isEqualTo(2L);

    // sub-fast advances to 10 in its own valid epoch 1 (must NOT be rejected!)
    primary.acknowledgeSubscriberCheckpoint("sub-fast", 0, "mP", 10L, 1L);
    assertThat(primary.getCheckpointVersion(0, "mP")).isEqualTo(5L);

    // Delayed stale ACK(10, epoch=1) from sub-ret's dead session arrives on primary -> REJECTED!
    long ckptAfterStale = primary.acknowledgeSubscriberCheckpoint("sub-ret", 0, "mP", 10L, 1L);
    assertThat(ckptAfterStale).isEqualTo(5L);
    assertThat(primary.getCheckpointVersion(0, "mP")).isEqualTo(5L);
    assertThat(primary.getReplayFloorVersion(0, "mP")).isEqualTo(5L);
    assertThat(primary.getTailSize(0, "mP")).isEqualTo(5); // v=6..10 still retained!
    assertThat(primary.getStaleSessionAcksRejectedCount()).isEqualTo(1L);

    // Same delayed stale ACK(10, epoch=1) arriving on promoted backup -> ALSO REJECTED!
    backup.acknowledgeSubscriberCheckpoint("sub-fast", 0, "mP", 10L, 1L);
    long backupCkptAfterStale =
        backup.acknowledgeSubscriberCheckpoint("sub-ret", 0, "mP", 10L, 1L);
    assertThat(backupCkptAfterStale).isEqualTo(5L);
    assertThat(backup.getStaleSessionAcksRejectedCount()).isEqualTo(1L);

    // Valid current-epoch ACK(10, epoch=2) from sub-ret advances V_ckpt cleanly to 10!
    assertThat(primary.acknowledgeSubscriberCheckpoint("sub-ret", 0, "mP", 10L, 2L))
        .isEqualTo(10L);
    assertThat(primary.getTailSize(0, "mP")).isZero();
    assertThat(backup.acknowledgeSubscriberCheckpoint("sub-ret", 0, "mP", 10L, 2L))
        .isEqualTo(10L);
    assertThat(backup.getTailSize(0, "mP")).isZero();
  }

  /**
   * R1 M4 + R2 M3 JUnit test exercising Theorem 3 partial canonical-decision publication crashes:
   * (a) primary {@code P} replicates {@code v=6} to {@code B1} and {@code B2}, sends
   * {@code CANONICAL} to {@code B1} ONLY, and crashes strictly before sending {@code CANONICAL} to
   * {@code B2}, before live dispatch, and before mutation ACK -> unconfirmed {@code B2} promotes
   * and cleanly finalizes its {@code SPECULATIVE} {@code v=6} into {@code B2}'s new-term
   * {@code CANONICAL} decision (advancing {@code V_enq} and {@code durableCanonicalFrontier}
   * cleanly with zero divergence from any dispatched tuple); (b) reverse arrival ({@code CANONICAL}
   * arrives before local backup mutation entry); (c) partial lower-pin + {@code sessionEpoch}
   * update across {@code B1}/{@code B2}.
   */
  @Test
  public void partialCanonicalPublicationCrashPromotesUnconfirmedBackupAndHandlesReverseArrivalAndPartialLowerPinEpoch() {
    float[] q = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    int bucketId = 0;
    String memberP = "mP";

    // --- Part (a): Partial CANONICAL publication crash (B1 confirmed, B2 speculative -> B2
    // promotes) ---
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService backupB1 = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService backupB2 = new ContinuousVectorQueryService(4);
    List<ContinuousVectorEvent> liveSinkEvents = new ArrayList<>();
    primary.addEventSink(liveSinkEvents::add);

    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, backupB1,
        backupB2}) {
      node.registerSubscription("sub-persist", q, 0.90f);
      node.registerSubscription("sub-old", q, 0.90f);
    }

    AtomicBoolean failBeforeB2OnV6 = new AtomicBoolean(false);
    primary.setCanonicalAdmissionMatchReplicator((b, m, v, canonicalMatches, subGen) -> {
      backupB1.applyReplicatedCanonicalAdmissionMatches(b, m, v, canonicalMatches, subGen);
      if (failBeforeB2OnV6.get() && v == 6L) {
        throw new IllegalStateException("Simulated primary crash between B1 and B2 CANONICAL send");
      }
      backupB2.applyReplicatedCanonicalAdmissionMatches(b, m, v, canonicalMatches, subGen);
    });

    // v=1..5 acknowledged cleanly across P, B1, B2 -> ALL replicas hold CANONICAL up to 5
    for (long v = 1L; v <= 5L; v++) {
      backupB1.onBucketMutation(bucketId, memberP, v, "doc-" + v, q, false);
      backupB2.onBucketMutation(bucketId, memberP, v, "doc-" + v, q, false);
      primary.onBucketMutation(bucketId, memberP, v, "doc-" + v, q, true);
    }
    assertThat(primary.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(5L);
    assertThat(backupB1.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(5L);
    assertThat(backupB2.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(5L);
    assertThat(liveSinkEvents).filteredOn(ev -> !ev.isHeartbeat()).hasSize(10);

    // v=6 replicated to B1 and B2 as SPECULATIVE under g0 = {sub-persist, sub-old}
    backupB1.onBucketMutation(bucketId, memberP, 6L, "doc-6", q, false);
    backupB2.onBucketMutation(bucketId, memberP, 6L, "doc-6", q, false);
    assertThat(backupB1.getRetainedTailMutation(bucketId, memberP, 6L).isCanonicalConfirmed())
        .isFalse();
    assertThat(backupB1.getRetainedTailMutation(bucketId, memberP, 6L).getAdmissionMatchState())
        .isEqualTo(RvvMonotonicVectorDispatcher.TailMutation.AdmissionMatchState.SPECULATIVE);
    assertThat(backupB2.getRetainedTailMutation(bucketId, memberP, 6L).isCanonicalConfirmed())
        .isFalse();
    assertThat(backupB2.getRetainedTailMutation(bucketId, memberP, 6L).getAdmissionMatchState())
        .isEqualTo(RvvMonotonicVectorDispatcher.TailMutation.AdmissionMatchState.SPECULATIVE);
    // durableCanonicalFrontier advances strictly over contiguous CANONICAL entries -> stays at 5!
    assertThat(backupB1.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(5L);
    assertThat(backupB2.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(5L);

    // Churn commits on all replicas before P computes v=6 canonical matches
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, backupB1,
        backupB2}) {
      assertThat(node.unregisterSubscription("sub-old")).isTrue();
      node.registerSubscription("sub-new", q, 0.90f);
    }

    // P sends CANONICAL(v=6) to B1 ONLY, then crashes strictly BEFORE B2, dispatch, and ACK!
    failBeforeB2OnV6.set(true);
    assertThatThrownBy(() -> primary.onBucketMutation(bucketId, memberP, 6L, "doc-6", q, true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Simulated primary crash between B1 and B2");

    // Strictly pre-dispatch & pre-ACK: ZERO subscribers observed P's match set for v=6!
    assertThat(liveSinkEvents).noneMatch(ev -> ev.getRegionVersion() == 6L);
    // B1 received CANONICAL(v=6); B2 still holds SPECULATIVE(v=6) with frontier stuck at 5
    assertThat(backupB1.getRetainedTailMutation(bucketId, memberP, 6L).isCanonicalConfirmed())
        .isTrue();
    assertThat(backupB1.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(6L);
    assertThat(backupB2.getRetainedTailMutation(bucketId, memberP, 6L).isCanonicalConfirmed())
        .isFalse();
    assertThat(backupB2.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(5L);

    // Further subscription churn on B2 before promotion: sub-promoted added under term-2 gen g2
    backupB2.registerSubscription("sub-promoted", q, 0.90f);
    long g2 = backupB2.getSubscriptionGeneration();
    // Wire promoted B2's canonical replicator to surviving backup B1 so B1 converges to B2's term-2
    // canonical decision
    backupB2.setCanonicalAdmissionMatchReplicator(
        (b, m, v, canonicalMatches, subGen) -> backupB1.applyReplicatedCanonicalAdmissionMatches(
            b, m, v, canonicalMatches, subGen));

    // B2 promotes: preserves CANONICAL v=1..5 ({sub-persist, sub-old}) and cleanly finalizes
    // SPECULATIVE v=6 under B2's current RouterSnapshot g2 ({sub-persist, sub-new, sub-promoted})!
    List<ContinuousVectorEvent> promotedB2Events = backupB2.onPrimaryPromotion(bucketId);
    for (long v = 1L; v <= 5L; v++) {
      final long ver = v;
      assertThat(promotedB2Events).filteredOn(ev -> ev.getRegionVersion() == ver)
          .extracting(ContinuousVectorEvent::getSubscriptionId)
          .containsExactlyInAnyOrder("sub-persist", "sub-old");
    }
    assertThat(promotedB2Events).filteredOn(ev -> ev.getRegionVersion() == 6L)
        .extracting(ContinuousVectorEvent::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");

    RvvMonotonicVectorDispatcher.TailMutation finalizedV6 =
        backupB2.getRetainedTailMutation(bucketId, memberP, 6L);
    assertThat(finalizedV6.isCanonicalConfirmed()).isTrue();
    assertThat(finalizedV6.getAdmissionMatchState())
        .isEqualTo(RvvMonotonicVectorDispatcher.TailMutation.AdmissionMatchState.CANONICAL);
    assertThat(finalizedV6.getSubscriptionGeneration()).isEqualTo(g2);
    assertThat(backupB2.getSpeculativeEntriesFinalizedOnPromotionCount()).isEqualTo(1L);
    assertThat(backupB2.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(6L);
    assertThat(backupB2.getEnqueuedHeadVersion(bucketId, memberP)).isEqualTo(6L);
    // Surviving backup B1 also converged to B2's term-2 canonical decision for v=6
    assertThat(backupB1.getRetainedTailMutation(bucketId, memberP, 6L).getAdmissionMatches())
        .extracting(ChordalVoronoiRouter.MatchResult::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");
    assertThat(backupB1.getRetainedTailMutation(bucketId, memberP, 6L).getSubscriptionGeneration())
        .isEqualTo(g2);

    // --- Part (b): Reverse arrival (CANONICAL arrives BEFORE mutation entry on backup) ---
    List<ChordalVoronoiRouter.MatchResult> v7Canonical = Arrays.asList(
        new ChordalVoronoiRouter.MatchResult("sub-persist", 1.0f),
        new ChordalVoronoiRouter.MatchResult("sub-new", 1.0f));
    boolean updatedInPlace =
        backupB1.applyReplicatedCanonicalAdmissionMatches(bucketId, memberP, 7L, v7Canonical, g2);
    assertThat(updatedInPlace).isFalse(); // staged in pendingCanonicalMatchesByMember
    assertThat(backupB1.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(6L);

    // Local subscription churn on B1 before v=7 bucket entry arrives cannot alter canonical v=7!
    assertThat(backupB1.unregisterSubscription("sub-new")).isTrue();
    backupB1.onBucketMutation(bucketId, memberP, 7L, "doc-7", q, false);
    RvvMonotonicVectorDispatcher.TailMutation b1V7 =
        backupB1.getRetainedTailMutation(bucketId, memberP, 7L);
    assertThat(b1V7).isNotNull();
    assertThat(b1V7.isCanonicalConfirmed()).isTrue();
    assertThat(b1V7.getAdmissionMatchState())
        .isEqualTo(RvvMonotonicVectorDispatcher.TailMutation.AdmissionMatchState.CANONICAL);
    assertThat(b1V7.getSubscriptionGeneration()).isEqualTo(g2);
    assertThat(b1V7.getAdmissionMatches())
        .extracting(ChordalVoronoiRouter.MatchResult::getSubscriptionId)
        .containsExactlyInAnyOrder("sub-persist", "sub-new");
    assertThat(backupB1.getDurableCanonicalFrontier(bucketId, memberP)).isEqualTo(7L);

    // --- Part (c): Partial lower-pin + sessionEpoch update across B1/B2 ---
    ContinuousVectorQueryService pinPrimary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService pinB1 = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService pinB2 = new ContinuousVectorQueryService(4);
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {pinPrimary, pinB1,
        pinB2}) {
      node.registerSubscription("sub-main", q, 0.90f);
    }
    for (long v = 1L; v <= 10L; v++) {
      pinB1.onBucketMutation(bucketId, memberP, v, "pin-doc-" + v, q, false);
      pinB2.onBucketMutation(bucketId, memberP, v, "pin-doc-" + v, q, false);
      pinPrimary.onBucketMutation(bucketId, memberP, v, "pin-doc-" + v, q, true);
    }
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {pinPrimary, pinB1,
        pinB2}) {
      node.applyReplicatedFloorAndCheckpoint(bucketId, memberP, 4L, 8L);
      node.registerSubscriberForCheckpoint("sub-fast");
      node.acknowledgeSubscriberCheckpoint("sub-fast", bucketId, memberP, 4L, 1L);
    }

    // P begins lower-pin replication for sub-ret (V_client=5, epoch=2): updates B1 ONLY, crashes
    // before B2 (strictly before P admits sub-ret or emits any replay)
    pinPrimary.setCheckpointPinReplicator(
        new RvvMonotonicVectorDispatcher.CheckpointPinReplicator() {
          @Override
          public void replicateFloorAndCheckpointPin(int b, String m, String sub, long floor,
              long ckpt) {
            replicateFloorAndCheckpointPinWithAck(b, m, sub, floor, ckpt, 0L);
          }

          @Override
          public RvvMonotonicVectorDispatcher.LowerPinAck replicateFloorAndCheckpointPinWithAck(
              int b, String m, String sub, long floor, long ckpt, long epoch) {
            pinB1.applyReplicatedLowerPinWithAck(b, m, sub, floor, ckpt, epoch);
            throw new IllegalStateException("Simulated primary crash before B2 lower-pin epoch");
          }
        });

    assertThatThrownBy(() -> pinPrimary.admitAndReplayForReconnectWithResult("sub-ret", bucketId,
        Collections.singletonMap(memberP, 5L), 2L, null, null))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("before B2 lower-pin epoch");

    // Partial state: B1 applied lower-pin + epoch=2 (rejects stale epoch=1 ACKs), while B2 still
    // has V_ckpt=8, epoch=0
    assertThat(pinB1.getCheckpointVersion(bucketId, memberP)).isEqualTo(5L);
    assertThat(pinB1.getSubscriberSessionEpoch("sub-ret", bucketId)).isEqualTo(2L);
    assertThat(pinB1.acknowledgeSubscriberCheckpoint("sub-ret", bucketId, memberP, 10L, 1L))
        .isEqualTo(5L);
    assertThat(pinB1.getStaleSessionAcksRejectedCount()).isEqualTo(1L);
    assertThat(pinB2.getCheckpointVersion(bucketId, memberP)).isEqualTo(8L);
    assertThat(pinB2.getSubscriberSessionEpoch("sub-ret", bucketId)).isZero();

    // Unconfirmed backup B2 promotes, wires its replicator to B1, and client retries reconnect in
    // bumped epoch=3 at V_client=5 -> B2 lower-pins to 5, bumps B1 monotonically from epoch 2 -> 3,
    // replays (5, 10], and BOTH B2 and B1 reject stale epoch=1 and epoch=2 ACKs!
    pinB2.setCheckpointPinReplicator(new RvvMonotonicVectorDispatcher.CheckpointPinReplicator() {
      @Override
      public void replicateFloorAndCheckpointPin(int b, String m, String sub, long floor,
          long ckpt) {
        pinB1.applyReplicatedLowerPinWithAck(b, m, sub, floor, ckpt, 0L);
      }

      @Override
      public RvvMonotonicVectorDispatcher.LowerPinAck replicateFloorAndCheckpointPinWithAck(int b,
          String m, String sub, long floor, long ckpt, long epoch) {
        return pinB1.applyReplicatedLowerPinWithAck(b, m, sub, floor, ckpt, epoch);
      }
    });
    RvvMonotonicVectorDispatcher.ReconnectAdmissionResult b2Admission =
        pinB2.admitAndReplayForReconnectWithResult("sub-ret", bucketId,
            Collections.singletonMap(memberP, 5L), 3L, null, null);
    assertThat(b2Admission.isAdmitted()).isTrue();
    assertThat(b2Admission.getReplayedEvents())
        .extracting(ContinuousVectorEvent::getRegionVersion)
        .containsExactly(6L, 7L, 8L, 9L, 10L);
    assertThat(pinB2.getCheckpointVersion(bucketId, memberP)).isEqualTo(5L);
    assertThat(pinB2.getSubscriberSessionEpoch("sub-ret", bucketId)).isEqualTo(3L);
    assertThat(pinB1.getCheckpointVersion(bucketId, memberP)).isEqualTo(5L);
    assertThat(pinB1.getSubscriberSessionEpoch("sub-ret", bucketId)).isEqualTo(3L);

    // Stale epoch=1 and epoch=2 ACKs are deterministically rejected on BOTH B2 and B1
    pinB2.acknowledgeSubscriberCheckpoint("sub-fast", bucketId, memberP, 10L, 1L);
    pinB1.acknowledgeSubscriberCheckpoint("sub-fast", bucketId, memberP, 10L, 1L);
    assertThat(pinB2.acknowledgeSubscriberCheckpoint("sub-ret", bucketId, memberP, 10L, 1L))
        .isEqualTo(5L);
    assertThat(pinB2.acknowledgeSubscriberCheckpoint("sub-ret", bucketId, memberP, 10L, 2L))
        .isEqualTo(5L);
    assertThat(pinB1.acknowledgeSubscriberCheckpoint("sub-ret", bucketId, memberP, 10L, 2L))
        .isEqualTo(5L);
    assertThat(pinB2.getStaleSessionAcksRejectedCount()).isEqualTo(2L);
    assertThat(pinB1.getStaleSessionAcksRejectedCount()).isEqualTo(2L);

    // Current epoch=3 ACK advances V_ckpt cleanly to 10 on BOTH B2 and B1
    assertThat(pinB2.acknowledgeSubscriberCheckpoint("sub-ret", bucketId, memberP, 10L, 3L))
        .isEqualTo(10L);
    assertThat(pinB1.acknowledgeSubscriberCheckpoint("sub-ret", bucketId, memberP, 10L, 3L))
        .isEqualTo(10L);
  }

  /**
   * R2 M4 JUnit test verifying the client WAL explicit {@code OrderedIngressBarrier} ({@code L1})
   * invariant end-to-end across BOTH crash points:
   * <ol>
   * <li>Match frame {@code v=10} pauses strictly BEFORE durable {@code OP_FRAME_COMMIT} +
   * {@code FileChannel.force(true)} while {@code HB(10)} arrives concurrently -> {@code L1} blocks
   * {@code HB(10)} so {@code W_cov} and {@code V_client} stay strictly {@code < 10} ({@code 9}) ->
   * abrupt crash before {@code v=10} commits -> WAL reopen truncates incomplete frame -> reconnect
   * replays {@code v=10} + {@code HB(10)};</li>
   * <li>Frame {@code v=10} commits {@code OP_FRAME_COMMIT} + {@code force(true)}, {@code L1}
   * releases {@code HB(10)} which durably records {@code W_cov = 10} while {@code V_client} stays
   * strictly {@code 9} (blocked by {@code lowestPending = 10}), then client crashes strictly BEFORE
   * {@code OP_APPLIED} -> WAL reopen recovers {@code pending=3, applied=27, W_cov=10, V_client=9}
   * -> {@code recover()} applies {@code v=10}, advances {@code V_client=10}, and emits
   * {@code ACK(10)} to server!</li>
   * <li>Verifies the handler non-reentrancy contract rejects re-entrant calls from inside
   * {@link IdempotentRvvConsumer.EffectHandler#apply}.</li>
   * </ol>
   */
  @Test
  public void delayedFrameAdmissionFollowedByCoveringHeartbeatCrashAndReconnectPreservesWalOrdering()
      throws Exception {
    final int bucketId = 0;
    final String memberId = "mP";
    final List<String> subs = Arrays.asList("sub-1", "sub-2", "sub-3");
    final float[] queryVec = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    Path walPath = Files.createTempFile("rvv-wal-barrier-v31-", ".wal");

    ContinuousVectorQueryService server = new ContinuousVectorQueryService(4);
    server.setHeartbeatIntervalEvents(64);
    for (String sub : subs) {
      server.registerSubscription(sub, queryVec, 0.90f);
    }
    for (long v = 1L; v <= 10L; v++) {
      server.onBucketMutation(bucketId, memberId, v, "doc-" + v, queryVec, true);
    }

    Set<IdempotentRvvConsumer.EventDeliveryId> sinkApplied = ConcurrentHashMap.newKeySet();
    AtomicInteger sinkInvocations = new AtomicInteger();
    IdempotentRvvConsumer.EffectHandler sinkHandler = (ev, id) -> {
      sinkInvocations.incrementAndGet();
      sinkApplied.add(id);
    };

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      // Step 1: Process v=1..9 + HB(9) durably on consumer1 (epoch=1)
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal1 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      RvvClientGate gate1 = new RvvClientGate();
      subs.forEach(gate1::registerSubscription);
      IdempotentRvvConsumer consumer1 = new IdempotentRvvConsumer(gate1, wal1, sinkHandler);
      long seq = 0L;
      for (long v = 1L; v <= 9L; v++) {
        List<ContinuousVectorEvent> frame = new ArrayList<>(3);
        for (String sub : subs) {
          frame.add(new ContinuousVectorEvent(sub, "doc-" + v, 1.0f, bucketId, memberId, v, 1,
              v * 100L, false));
        }
        assertThat(consumer1.processOrderedFrameBatch(frame, 1L, ++seq)).isEqualTo(3);
      }
      assertThat(consumer1.processOrderedFrame(
          ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 9L, 900L), 1L, ++seq))
              .isTrue();
      // Durable WAL state after v=1..9 + HB(9): pending=0, applied=27, W_cov=9, V_client=9
      assertThat(wal1.getPendingIntentsOrdered()).isEmpty();
      assertThat(sinkApplied).hasSize(27);
      assertThat(wal1.getCoveringWatermark(bucketId, memberId)).isEqualTo(9L);
      assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 9L);
      server.acknowledgeCheckpoint(bucketId, memberId, 9L, 1L);
      assertThat(server.getCheckpointVersion(bucketId, memberId)).isEqualTo(9L);

      // Step 2 (Sub-case A): Match frame v=10 (seq=11) pauses strictly BEFORE OP_FRAME_COMMIT +
      // force(true) while HB(10) (seq=12) arrives concurrently -> L1 blocks HB(10)!
      List<ContinuousVectorEvent> frameV10 = new ArrayList<>(3);
      for (String sub : subs) {
        frameV10.add(new ContinuousVectorEvent(sub, "doc-10", 1.0f, bucketId, memberId, 10L, 1,
            1000L, false));
      }
      ContinuousVectorEvent hb10 =
          ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 10L, 1001L);

      CountDownLatch v10PausedBeforeFrameCommit = new CountDownLatch(1);
      CountDownLatch releaseV10Crash = new CountDownLatch(1);
      long v10Seq = ++seq;
      long hb10Seq = ++seq;
      consumer1.setBeforeFrameCommitAndForceHookForTest(() -> {
        v10PausedBeforeFrameCommit.countDown();
        try {
          releaseV10Crash.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        throw new IllegalStateException("Simulated abrupt crash before OP_FRAME_COMMIT + force");
      });

      Future<?> v10Future = exec.submit(() -> consumer1.processOrderedFrameBatch(frameV10, 1L,
          v10Seq));
      assertThat(v10PausedBeforeFrameCommit.await(5, TimeUnit.SECONDS)).isTrue();

      // Launch HB(10) concurrently on thread 2 -> MUST block on OrderedIngressBarrier (L1)!
      Future<Boolean> hb10Future =
          exec.submit(() -> consumer1.processOrderedFrame(hb10, 1L, hb10Seq));
      assertThatThrownBy(() -> hb10Future.get(150, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      // Prove W_cov and V_client stay strictly < 10 while v=10 is paused before OP_FRAME_COMMIT!
      assertThat(wal1.getCoveringWatermark(bucketId, memberId)).isEqualTo(9L);
      assertThat(consumer1.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 9L);

      // Flush uncommitted OP_FRAME_BEGIN + OP_PENDING bytes to channel WITHOUT OP_FRAME_COMMIT and
      // simulate abrupt SIGKILL crash!
      wal1.flushBufferToChannelWithoutForce();
      wal1.simulateCrashCloseWithoutFlush();
      // Disconnect epoch bump unblocks & rejects HB(10) cleanly without ever writing W_cov=10
      consumer1.advanceSessionEpoch(bucketId);
      releaseV10Crash.countDown();
      assertThat(hb10Future.get(5, TimeUnit.SECONDS)).isFalse();
      assertThat(consumer1.getStaleSessionEventsRejectedCount()).isGreaterThanOrEqualTo(1L);
      assertThatThrownBy(() -> v10Future.get(5, TimeUnit.SECONDS))
          .hasCauseInstanceOf(IllegalStateException.class);

      // Step 3: Reopen WAL from disk -> incomplete v=10 frame truncated cleanly!
      // Durable WAL state: pending=0, applied=27, W_cov=9, V_client=9
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal2 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      assertThat(wal2.getIncompleteFramesTruncatedOnOpen()).isEqualTo(1L);
      assertThat(wal2.getPendingIntentsOrdered()).isEmpty();
      assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isEqualTo(9L);
      for (String sub : subs) {
        assertThat(wal2.getCommittedWatermark(sub, bucketId, memberId)).isEqualTo(9L);
        assertThat(wal2.isEffectApplied(
            new IdempotentRvvConsumer.EventDeliveryId(sub, bucketId, memberId, 10L))).isFalse();
      }

      // Step 4 (Sub-case B): Reconnect in epoch=2 at V_client=9 -> server replays v=10 + HB(10).
      // Client commits v=10 (OP_FRAME_COMMIT + force(true)), L1 releases HB(10) which persists
      // W_cov=10 while V_client stays strictly 9, then client crashes strictly BEFORE OP_APPLIED!
      RvvClientGate gate2 = new RvvClientGate();
      subs.forEach(gate2::registerSubscription);
      CountDownLatch v10CommittedPendingBeforeApply = new CountDownLatch(1);
      CountDownLatch releaseCrashBeforeApplied = new CountDownLatch(1);
      IdempotentRvvConsumer consumer2 = new IdempotentRvvConsumer(gate2, wal2, sinkHandler,
          (phase, ev, id) -> {
            if (phase == IdempotentRvvConsumer.CrashPhase.AFTER_WATERMARK_PERSIST_BEFORE_EFFECT
                && ev.getRegionVersion() == 10L) {
              v10CommittedPendingBeforeApply.countDown();
              try {
                releaseCrashBeforeApplied.await(10, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              throw new IllegalStateException("Simulated crash after OP_FRAME_COMMIT before APPLY");
            }
          });
      assertThat(consumer2.recover()).isZero();
      Map<String, Long> reconnectHw = consumer2.getCommittedHighWaterByMember(bucketId);
      assertThat(reconnectHw).containsEntry(memberId, 9L);

      RvvMonotonicVectorDispatcher.ReconnectAdmissionResult replayRes =
          server.admitAndReplayForReconnectWithResult("wal-client", bucketId, reconnectHw, 2L,
              null, null);
      assertThat(replayRes.isAdmitted()).isTrue();
      List<ContinuousVectorEvent> replayedV10 = replayRes.getReplayedEvents();
      assertThat(replayedV10).hasSize(3);
      assertThat(replayedV10).allMatch(ev -> ev.getRegionVersion() == 10L);

      long epoch2 = consumer2.advanceSessionEpoch(bucketId);
      Future<?> replayV10Future =
          exec.submit(() -> consumer2.processOrderedFrameBatch(replayedV10, epoch2, 1L));
      assertThat(v10CommittedPendingBeforeApply.await(5, TimeUnit.SECONDS)).isTrue();

      // Now v=10 is durably committed (OP_FRAME_COMMIT + force(true)) and L1 has released seq=2:
      // HB(10) runs and durably persists OP_COVERING_WM(10), while V_client stays strictly 9!
      assertThat(consumer2.processOrderedFrame(
          ContinuousVectorEvent.watermarkHeartbeat(bucketId, memberId, 10L, 2000L, true), epoch2,
          2L)).isTrue();
      assertThat(wal2.getPendingIntentsOrdered()).hasSize(3);
      assertThat(wal2.getCoveringWatermark(bucketId, memberId)).isEqualTo(10L);
      assertThat(consumer2.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 9L);

      // Crash strictly BEFORE OP_APPLIED!
      wal2.simulateCrashCloseWithoutFlush();
      releaseCrashBeforeApplied.countDown();
      assertThatThrownBy(() -> replayV10Future.get(5, TimeUnit.SECONDS))
          .hasCauseInstanceOf(IllegalStateException.class);

      // Step 5: Reopen WAL from disk -> verify durable state: pending=3, applied=27, W_cov=10,
      // V_client=9 -> recover() applies v=10, retires PENDING, advances V_client=10, emits ACK(10)!
      IdempotentRvvConsumer.FileBackedDurableDeliveryStore wal3 =
          IdempotentRvvConsumer.FileBackedDurableDeliveryStore.open(walPath);
      try {
        assertThat(wal3.getIncompleteFramesTruncatedOnOpen()).isZero();
        assertThat(wal3.getPendingIntentsOrdered()).hasSize(3);
        assertThat(wal3.getCoveringWatermark(bucketId, memberId)).isEqualTo(10L);
        for (String sub : subs) {
          assertThat(wal3.getCommittedWatermark(sub, bucketId, memberId)).isEqualTo(9L);
          assertThat(wal3.isEffectApplied(
              new IdempotentRvvConsumer.EventDeliveryId(sub, bucketId, memberId, 10L))).isFalse();
        }

        RvvClientGate gate3 = new RvvClientGate();
        subs.forEach(gate3::registerSubscription);
        List<Long> emittedAcks = new ArrayList<>();
        IdempotentRvvConsumer consumer3 = new IdempotentRvvConsumer(gate3, wal3, sinkHandler);
        consumer3.setCheckpointAckListener((b, m, safeHw) -> {
          emittedAcks.add(safeHw);
          server.acknowledgeSubscriberCheckpoint("wal-client", b, m, safeHw, 2L);
          server.acknowledgeCheckpoint(b, m, safeHw, 2L);
        });

        assertThat(consumer3.recover()).isEqualTo(3);
        // Final durable WAL state: pending=0, applied=30 (exact-once), W_cov=10, V_client=10,
        // ACK(10)
        assertThat(wal3.getPendingIntentsOrdered()).isEmpty();
        assertThat(sinkApplied).hasSize(30);
        assertThat(sinkInvocations.get()).isEqualTo(30);
        assertThat(wal3.getCoveringWatermark(bucketId, memberId)).isEqualTo(10L);
        assertThat(consumer3.getCommittedHighWaterByMember(bucketId)).containsEntry(memberId, 10L);
        assertThat(emittedAcks).containsExactly(10L);
        assertThat(server.getCheckpointVersion(bucketId, memberId)).isEqualTo(10L);
        assertThat(server.getTailSize(bucketId, memberId)).isZero();

        // Step 6: Verify handler non-reentrancy contract rejects re-entry into
        // IdempotentRvvConsumer!
        RvvClientGate reentGate = new RvvClientGate();
        reentGate.registerSubscription("sub-reent");
        IdempotentRvvConsumer.InMemoryDurableDeliveryStore reentStore =
            new IdempotentRvvConsumer.InMemoryDurableDeliveryStore();
        AtomicReference<IdempotentRvvConsumer> consumerRef = new AtomicReference<>();
        IdempotentRvvConsumer reentConsumer =
            new IdempotentRvvConsumer(reentGate, reentStore, (ev, id) -> {
              consumerRef.get().advanceSessionEpoch(bucketId);
            });
        consumerRef.set(reentConsumer);
        ContinuousVectorEvent reentEv = new ContinuousVectorEvent("sub-reent", "doc-r", 1.0f,
            bucketId, memberId, 1L, 1, 100L, false);
        assertThatThrownBy(() -> reentConsumer.processEvent(reentEv))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("must not re-enter IdempotentRvvConsumer");
      } finally {
        wal3.close();
      }
    } finally {
      exec.shutdownNow();
      Files.deleteIfExists(walPath);
    }
  }

  /**
   * Term-fenced fan-out replicator applying {@code (C, subGen, term)} on every surviving backup.
   */
  private static RvvMonotonicVectorDispatcher.TermFencedCanonicalAdmissionMatchReplicator termFencedFanOut(
      ContinuousVectorQueryService... survivingBackups) {
    return (b, m, v, matches, subGen, term) -> {
      for (ContinuousVectorQueryService backup : survivingBackups) {
        backup.applyReplicatedCanonicalAdmissionMatches(b, m, v, matches, subGen, term);
      }
    };
  }

  private static List<String> subscriptionIdsAt(List<ContinuousVectorEvent> events, long version) {
    List<String> ids = new ArrayList<>();
    for (ContinuousVectorEvent ev : events) {
      if (!ev.isHeartbeat() && ev.getRegionVersion() == version) {
        ids.add(ev.getSubscriptionId());
      }
    }
    return ids;
  }

  private static List<String> idsOf(List<ChordalVoronoiRouter.MatchResult> matches) {
    List<String> ids = new ArrayList<>();
    for (ChordalVoronoiRouter.MatchResult m : matches) {
      ids.add(m.getSubscriptionId());
    }
    return ids;
  }

  /**
   * Shared {@code r = 3} prefix for the v32 Theorem 3 term-fencing tests: P (term 1) admits
   * {@code v = 1..5} canonically on P, B1, B2; then {@code v = 6} is replicated SPECULATIVE to B1
   * and
   * B2, subscription churn commits ({@code sub-old -> sub-new}), and P publishes its term-1
   * canonical {@code C1 = {sub-persist, sub-new}} to B1 ONLY before crashing (pre-dispatch,
   * pre-ACK). The P -> B1 message is also captured for delayed old-term redelivery.
   */
  private static List<ChordalVoronoiRouter.MatchResult> admitPrefixAndCrashPrimaryAfterPartialC1(
      ContinuousVectorQueryService primary, ContinuousVectorQueryService b1,
      ContinuousVectorQueryService b2, List<ContinuousVectorEvent> primarySink,
      AtomicReference<Runnable> delayedOldTermC1ToB1) {
    float[] q = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, b1, b2}) {
      node.registerSubscription("sub-persist", q, 0.90f);
      node.registerSubscription("sub-old", q, 0.90f);
    }
    primary.addEventSink(primarySink::add);
    AtomicBoolean crashBeforeB2OnV6 = new AtomicBoolean(false);
    List<List<ChordalVoronoiRouter.MatchResult>> c1Holder = new ArrayList<>();
    RvvMonotonicVectorDispatcher.TermFencedCanonicalAdmissionMatchReplicator pRepl =
        (b, m, v, matches, subGen, term) -> {
          b1.applyReplicatedCanonicalAdmissionMatches(b, m, v, matches, subGen, term);
          if (crashBeforeB2OnV6.get() && v == 6L) {
            c1Holder.add(matches);
            delayedOldTermC1ToB1.set(
                () -> b1.applyReplicatedCanonicalAdmissionMatches(b, m, v, matches, subGen, term));
            throw new IllegalStateException("Simulated P crash after C1->B1, before C1->B2");
          }
          b2.applyReplicatedCanonicalAdmissionMatches(b, m, v, matches, subGen, term);
        };
    primary.setCanonicalAdmissionMatchReplicator(pRepl);
    for (long v = 1L; v <= 5L; v++) {
      b1.onBucketMutation(0, "mP", v, "doc-" + v, q, false);
      b2.onBucketMutation(0, "mP", v, "doc-" + v, q, false);
      primary.onBucketMutation(0, "mP", v, "doc-" + v, q, true);
    }
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, b1, b2}) {
      assertThat(node.getDurableCanonicalFrontier(0, "mP")).isEqualTo(5L);
      assertThat(node.getRetainedTailMutation(0, "mP", 5L).getCanonicalTerm())
          .isEqualTo(RvvMonotonicVectorDispatcher.INITIAL_CANONICAL_TERM);
    }
    b1.onBucketMutation(0, "mP", 6L, "doc-6", q, false);
    b2.onBucketMutation(0, "mP", 6L, "doc-6", q, false);
    for (ContinuousVectorQueryService node : new ContinuousVectorQueryService[] {primary, b1, b2}) {
      assertThat(node.unregisterSubscription("sub-old")).isTrue();
      node.registerSubscription("sub-new", q, 0.90f);
    }
    crashBeforeB2OnV6.set(true);
    assertThatThrownBy(() -> primary.onBucketMutation(0, "mP", 6L, "doc-6", q, true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Simulated P crash after C1->B1");
    assertThat(primarySink).noneMatch(ev -> ev.getRegionVersion() == 6L);
    assertThat(c1Holder).hasSize(1);
    List<ChordalVoronoiRouter.MatchResult> c1 = c1Holder.get(0);
    assertThat(idsOf(c1)).containsExactlyInAnyOrder("sub-persist", "sub-new");
    RvvMonotonicVectorDispatcher.TailMutation b1v6 = b1.getRetainedTailMutation(0, "mP", 6L);
    assertThat(b1v6.isCanonicalConfirmed()).isTrue();
    assertThat(b1v6.getCanonicalTerm()).isEqualTo(1L);
    assertThat(b2.getRetainedTailMutation(0, "mP", 6L).isCanonicalConfirmed()).isFalse();
    assertThat(b2.getRetainedTailMutation(0, "mP", 6L).getCanonicalTerm()).isZero();
    return c1;
  }

  /**
   * v32 R1 M2 + R2 M3 (Theorem 3 Rule 1, first successor = B2): with {@code C1 != C2}, subscription
   * churn, delayed old-term delivery, and a second primary crash ({@code f = 2 < r = 3}). B2
   * promotes first (term 2), derives {@code C2 != C1} for its speculative {@code v = 6}, and
   * replicates {@code (C2, term=2)}, which OVERWRITES B1's stale term-1 {@code C1}; a delayed
   * {@code (C1, term=1)} is then REJECTED. B2 crashes and B1 promotes (term 3), replaying strictly
   * {@code C2} despite further local churn.
   */
  @Test
  public void canonicalTermFencingB2PromotesFirstOverwritesStaleC1RejectsDelayedOldTermAndSecondCrashReplaysC2() {
    float[] q = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService b1 = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService b2 = new ContinuousVectorQueryService(4);
    List<ContinuousVectorEvent> primarySink = new ArrayList<>();
    AtomicReference<Runnable> delayedC1 = new AtomicReference<>();
    List<ChordalVoronoiRouter.MatchResult> c1 =
        admitPrefixAndCrashPrimaryAfterPartialC1(primary, b1, b2, primarySink, delayedC1);

    // More churn on the survivors before B2 promotes -> B2 derives C2 != C1
    b1.registerSubscription("sub-promoted", q, 0.90f);
    b2.registerSubscription("sub-promoted", q, 0.90f);

    // First failure: B2 promotes (term 2) with surviving backup B1
    b2.setCanonicalAdmissionMatchReplicator(termFencedFanOut(b1));
    List<ContinuousVectorEvent> b2Events = b2.onPrimaryPromotion(0);
    assertThat(b2.getCanonicalTerm(0)).isEqualTo(2L);
    RvvMonotonicVectorDispatcher.TailMutation b2v6 = b2.getRetainedTailMutation(0, "mP", 6L);
    List<ChordalVoronoiRouter.MatchResult> c2 = b2v6.getAdmissionMatches();
    assertThat(idsOf(c2)).containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");
    assertThat(idsOf(c2)).isNotEqualTo(idsOf(c1));
    assertThat(b2v6.getCanonicalTerm()).isEqualTo(2L);
    assertThat(subscriptionIdsAt(b2Events, 6L))
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");
    assertThat(b2.getSpeculativeEntriesFinalizedOnPromotionCount()).isEqualTo(1L);
    assertThat(b2.getInheritedCanonicalRepublishedCount()).isEqualTo(5L);
    assertThat(b2.getDurableCanonicalFrontier(0, "mP")).isEqualTo(6L);

    // Rule 1: B2's higher-term (C2, term=2) overwrote B1's stale term-1 C1
    RvvMonotonicVectorDispatcher.TailMutation b1v6 = b1.getRetainedTailMutation(0, "mP", 6L);
    assertThat(idsOf(b1v6.getAdmissionMatches()))
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");
    assertThat(b1v6.getCanonicalTerm()).isEqualTo(2L);
    assertThat(b1.getCanonicalTerm(0)).isEqualTo(2L);
    assertThat(b1.getRetainedTailMutation(0, "mP", 5L).getCanonicalTerm()).isEqualTo(2L);

    // Delayed P -> B1 (C1, term=1) arrives late: REJECTED as stale, C2 retained
    delayedC1.get().run();
    assertThat(b1.getStaleCanonicalTermRejectedCount()).isEqualTo(1L);
    b1v6 = b1.getRetainedTailMutation(0, "mP", 6L);
    assertThat(idsOf(b1v6.getAdmissionMatches()))
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");
    assertThat(b1v6.getCanonicalTerm()).isEqualTo(2L);
    // A same-term re-delivery is an idempotent no-op (not counted as stale)
    assertThat(b1.applyReplicatedCanonicalAdmissionMatches(0, "mP", 6L, c1, 0L, 2L)).isFalse();
    assertThat(b1.getStaleCanonicalTermRejectedCount()).isEqualTo(1L);
    assertThat(idsOf(b1.getRetainedTailMutation(0, "mP", 6L).getAdmissionMatches()))
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");

    // Second failure (f = 2 < r = 3): B2 crashes; further churn on B1 so re-derivation would differ
    assertThat(b1.unregisterSubscription("sub-new")).isTrue();
    List<ContinuousVectorEvent> b1Events = b1.onPrimaryPromotion(0);
    assertThat(b1.getCanonicalTerm(0)).isEqualTo(3L);
    // B1 replays STRICTLY C2 (never C1, never a fresh re-derivation)
    assertThat(subscriptionIdsAt(b1Events, 6L))
        .containsExactlyInAnyOrder("sub-persist", "sub-new", "sub-promoted");
    for (long v = 1L; v <= 5L; v++) {
      assertThat(subscriptionIdsAt(b1Events, v)).containsExactlyInAnyOrder("sub-persist",
          "sub-old");
    }
    assertThat(b1.getSpeculativeEntriesFinalizedOnPromotionCount()).isZero();
    assertThat(b1.getInheritedCanonicalRepublishedCount()).isEqualTo(6L);
    assertThat(b1.getRetainedTailMutation(0, "mP", 6L).getCanonicalTerm()).isEqualTo(3L);
    assertThat(b1.getDurableCanonicalFrontier(0, "mP")).isEqualTo(6L);
  }

  /**
   * v32 R1 M2 + R2 M3 (Theorem 3 Rule 2, first successor = B1): B1 inherited P's un-committed
   * term-1
   * {@code C1} (absent from B2). On promotion to term 2, the publication guard replicates
   * {@code (C1, term=2)} to B2 strictly BEFORE {@code v = 6} is dispatched, before
   * {@code durableCanonicalFrontier} advances past 5, and before the covering promotion heartbeat;
   * a delayed {@code (C1, term=1)} to B2 is rejected. B1 then crashes and B2 promotes (term 3),
   * replaying strictly {@code C1} although B2's own router would now derive {@code C2 != C1}.
   */
  @Test
  public void publicationGuardB1PromotesFirstReplicatesInheritedC1BeforeExposureAndSecondCrashReplaysC1() {
    float[] q = new float[] {1.0f, 0.0f, 0.0f, 0.0f};
    ContinuousVectorQueryService primary = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService b1 = new ContinuousVectorQueryService(4);
    ContinuousVectorQueryService b2 = new ContinuousVectorQueryService(4);
    List<ContinuousVectorEvent> primarySink = new ArrayList<>();
    AtomicReference<Runnable> delayedC1ToB1 = new AtomicReference<>();
    List<ChordalVoronoiRouter.MatchResult> c1 =
        admitPrefixAndCrashPrimaryAfterPartialC1(primary, b1, b2, primarySink, delayedC1ToB1);

    // Churn on survivors: B2's own router would now derive C2 = {persist, new, promoted} != C1
    b1.registerSubscription("sub-promoted", q, 0.90f);
    b2.registerSubscription("sub-promoted", q, 0.90f);

    // Instrument ordering: replication of v=6 to B2 vs. exposure (data / covering HB) on B1
    List<String> order = new ArrayList<>();
    long[] frontierAtV6Replication = new long[] {-1L};
    b1.addEventSink(ev -> order.add((ev.isHeartbeat() ? "HB" : "D") + ev.getRegionVersion()));
    RvvMonotonicVectorDispatcher.TermFencedCanonicalAdmissionMatchReplicator fanOutB2 =
        termFencedFanOut(b2);
    b1.setCanonicalAdmissionMatchReplicator(
        (RvvMonotonicVectorDispatcher.TermFencedCanonicalAdmissionMatchReplicator) (b, m, v,
            matches, subGen, term) -> {
          if (v == 6L) {
            frontierAtV6Replication[0] = b1.getDurableCanonicalFrontier(0, "mP");
          }
          order.add("R" + v + "@t" + term);
          fanOutB2.replicateCanonicalAdmissionMatches(b, m, v, matches, subGen, term);
        });

    // First failure: B1 promotes (term 2)
    List<ContinuousVectorEvent> b1Events = b1.onPrimaryPromotion(0);
    assertThat(b1.getCanonicalTerm(0)).isEqualTo(2L);
    assertThat(subscriptionIdsAt(b1Events, 6L)).containsExactlyInAnyOrder("sub-persist",
        "sub-new");
    assertThat(b1.getSpeculativeEntriesFinalizedOnPromotionCount()).isZero();
    assertThat(b1.getInheritedCanonicalRepublishedCount()).isEqualTo(6L);
    // Publication guard: (C1, term=2) reached B2 strictly BEFORE D6 and the covering HB(6), and
    // strictly before durableCanonicalFrontier advanced past 5
    int r6 = order.indexOf("R6@t2");
    assertThat(r6).isGreaterThanOrEqualTo(0);
    assertThat(order.indexOf("D6")).isGreaterThan(r6);
    assertThat(order.indexOf("HB6")).isGreaterThan(r6);
    assertThat(order.subList(0, r6)).doesNotContain("D6", "HB6");
    assertThat(frontierAtV6Replication[0]).isEqualTo(5L);
    assertThat(b1.getDurableCanonicalFrontier(0, "mP")).isEqualTo(6L);
    RvvMonotonicVectorDispatcher.TailMutation b2v6 = b2.getRetainedTailMutation(0, "mP", 6L);
    assertThat(b2v6.isCanonicalConfirmed()).isTrue();
    assertThat(b2v6.getCanonicalTerm()).isEqualTo(2L);
    assertThat(idsOf(b2v6.getAdmissionMatches())).containsExactlyInAnyOrder("sub-persist",
        "sub-new");
    assertThat(b2.getCanonicalTerm(0)).isEqualTo(2L);

    // Delayed old-term (C1, term=1) to B2 is rejected as stale
    assertThat(b2.applyReplicatedCanonicalAdmissionMatches(0, "mP", 6L, c1, 0L, 1L)).isFalse();
    assertThat(b2.getStaleCanonicalTermRejectedCount()).isEqualTo(1L);
    assertThat(b2.getRetainedTailMutation(0, "mP", 6L).getCanonicalTerm()).isEqualTo(2L);

    // Second failure (f = 2 < r = 3): B1 crashes; B2 promotes (term 3) and replays strictly C1
    List<ContinuousVectorEvent> b2Events = b2.onPrimaryPromotion(0);
    assertThat(b2.getCanonicalTerm(0)).isEqualTo(3L);
    assertThat(subscriptionIdsAt(b2Events, 6L)).containsExactlyInAnyOrder("sub-persist",
        "sub-new");
    assertThat(subscriptionIdsAt(b2Events, 6L)).doesNotContain("sub-promoted");
    assertThat(b2.getSpeculativeEntriesFinalizedOnPromotionCount()).isZero();
    assertThat(b2.getRetainedTailMutation(0, "mP", 6L).getCanonicalTerm()).isEqualTo(3L);
    assertThat(b2.getDurableCanonicalFrontier(0, "mP")).isEqualTo(6L);
  }

  private static void assertDataStrictlyBeforeEqualVersionHeartbeat(
      List<ContinuousVectorEvent> wireEvents) {
    Set<String> seenHeartbeats = new HashSet<>();
    for (ContinuousVectorEvent ev : wireEvents) {
      String coord = ev.getBucketId() + "|" + ev.getMemberId() + "|" + ev.getRegionVersion();
      if (ev.isHeartbeat()) {
        seenHeartbeats.add(coord);
      } else {
        assertThat(seenHeartbeats).doesNotContain(coord);
      }
    }
  }
}
