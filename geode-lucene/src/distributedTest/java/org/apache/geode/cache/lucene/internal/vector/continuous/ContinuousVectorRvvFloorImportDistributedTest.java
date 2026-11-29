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

import static org.apache.geode.test.awaitility.GeodeAwaitility.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.PartitionAttributesFactory;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionShortcut;
import org.apache.geode.cache.lucene.internal.vector.continuous.ChordalVoronoiRouter.RouterConfig;
import org.apache.geode.internal.cache.PartitionedRegion;
import org.apache.geode.test.dunit.rules.ClusterStartupRule;
import org.apache.geode.test.dunit.rules.MemberVM;
import org.apache.geode.test.junit.categories.LuceneTest;

/**
 * 3-server {@code rf=2} DUnit test validating Theorem 3's atomic backup-compaction floor-import
 * transition across two surviving replicas after primary crash.
 */
@Category({LuceneTest.class})
public class ContinuousVectorRvvFloorImportDistributedTest implements Serializable {
  private static final long serialVersionUID = 1L;

  private static final String REGION_NAME = "continuousVectorFloorImportDocs";
  private static final int VECTOR_DIM = 32;

  private static volatile ContinuousVectorQueryService serverService;
  private static volatile ExecutorService serverReplayExecutor;
  private static volatile TcpEventSink serverTcpSink;

  @Rule
  public transient ClusterStartupRule cluster = new ClusterStartupRule();

  private transient ClientEventReceiver receiver;

  @After
  public void tearDown() {
    if (receiver != null) {
      receiver.close();
      receiver = null;
    }
  }

  /**
   * R2 M2 3-server {@code rf=2} DUnit test: after primary {@code P} crashes with {@code 68}
   * replicated writes, promoted primary {@code B1} sits at {@code (V_floor=60, V_ckpt=63,
   * V_enq=68)} with active healthy subscribers {@code S_low=62} and {@code S_high=65}, while
   * surviving promotable backup {@code B2} has compacted to {@code V_floor=64}. When a returning
   * subscriber {@code S_retry} retries at {@code V_client=63}, synchronous cross-JVM lower-pin
   * replication to {@code B2} throws {@code ReplayFloorExceededException(64)}, and {@code B1}
   * atomically advances {@code V_floor=64}, compacts tail {@code <=64}, evicts BOTH {@code S_retry}
   * and healthy {@code S_low} into {@code RESYNC_REQUIRED}, recomputes {@code V_ckpt=65}
   * ({@code 64 <= 65 <= 68}), keeps {@code S_high} live (advancing cleanly through post-promotion
   * {@code m_S} writes), and reconciles the heartbeat age timer cleanly.
   */
  @Test
  public void backupCompactionFloorImportAcrossTwoSurvivingReplicasPreservesFloorCheckpointAndSubscribers()
      throws Exception {
    RvvClientGate clientGate = new RvvClientGate();
    clientGate.registerSubscription("sub-main");
    List<ContinuousVectorEvent> delivered = new CopyOnWriteArrayList<>();
    clientGate.addListener(delivered::add);
    receiver = new ClientEventReceiver(clientGate);
    int receiverPort = receiver.getPort();

    MemberVM locator = cluster.startLocatorVM(0);
    int locatorPort = locator.getPort();
    MemberVM server1 = cluster.startServerVM(1, locatorPort);
    MemberVM server2 = cluster.startServerVM(2, locatorPort);
    MemberVM server3 = cluster.startServerVM(3, locatorPort);
    MemberVM[] servers = new MemberVM[] {server1, server2, server3};
    boolean[] alive = new boolean[] {true, true, true};

    try {
      Random rng = new Random(20261227L);
      float[] queryVec = randomUnitVector(rng, VECTOR_DIM);
      List<VectorSubscription> subscriptions =
          Collections.singletonList(new VectorSubscription("sub-main", queryVec, 0.90f));

      for (MemberVM server : servers) {
        server.invoke(() -> initializeServerNode(subscriptions, receiverPort));
      }

      // Write 68 live mutations replicated across all 3 rf=2 nodes (P, B1, B2)
      server1.invoke(() -> {
        Region<String, float[]> region = ClusterStartupRule.getCache().getRegion(REGION_NAME);
        for (int i = 1; i <= 68; i++) {
          region.put("r2m2-doc-" + i, queryVec);
        }
      });

      int primaryIdx = -1;
      String primaryMemberId = null;
      for (int idx = 0; idx < servers.length; idx++) {
        String candidate = servers[idx].invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          if (pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)) {
            return pr.getDataStore().getLocalBucketById(0).getVersionMember().toString();
          }
          return null;
        });
        if (candidate != null) {
          primaryIdx = idx;
          primaryMemberId = candidate;
          break;
        }
      }
      assertThat(primaryIdx).isGreaterThanOrEqualTo(0);
      final String mP = primaryMemberId;

      int backupIdxA = (primaryIdx + 1) % 3;
      int backupIdxB = (primaryIdx + 2) % 3;
      MemberVM backupAVm = servers[backupIdxA];
      MemberVM backupBVm = servers[backupIdxB];

      await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
        assertThat(backupAVm.invoke(() -> serverService.getTailSize(0, mP)))
            .isGreaterThanOrEqualTo(68);
        assertThat(backupBVm.invoke(() -> serverService.getTailSize(0, mP)))
            .isGreaterThanOrEqualTo(68);
      });

      // Crash primary P -> one surviving backup promotes to B1 while the other remains backup B2
      alive[primaryIdx] = false;
      cluster.crashVM(primaryIdx + 1);

      await().atMost(30, TimeUnit.SECONDS).until(() -> {
        boolean aPrim = backupAVm.invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
              && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
        });
        boolean bPrim = backupBVm.invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
              && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
        });
        return aPrim || bPrim;
      });

      boolean aIsPromoted = backupAVm.invoke(() -> {
        PartitionedRegion pr =
            (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
        return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0);
      });
      MemberVM promotedB1 = aIsPromoted ? backupAVm : backupBVm;
      MemberVM survivingB2 = aIsPromoted ? backupBVm : backupAVm;

      // Establish exact R2 M2 state:
      // B1 (promoted primary): V_floor=60, V_ckpt=63, V_enq=68, healthy S_low=62 & S_high=65
      long timerBeforeImport = promotedB1.invoke(() -> {
        RvvMonotonicVectorDispatcher d = serverService.getDispatcher();
        d.acknowledgeCheckpoint(0, mP, 60L);
        d.applyReplicatedLowerPin(0, mP, "S_low", 60L, 62L);
        d.applyReplicatedLowerPin(0, mP, "S_high", 60L, 65L);
        d.recordReplicatedCheckpoint(0, mP, 63L);
        return d.getOldestUncoveredMutationTimeMs(0, mP);
      });
      assertThat(timerBeforeImport).isGreaterThan(0L);
      assertThat(
          promotedB1.invoke(() -> serverService.getDispatcher().getReplayFloorVersion(0, mP)))
              .isEqualTo(60L);
      assertThat(promotedB1.invoke(() -> serverService.getDispatcher().getCheckpointVersion(0, mP)))
          .isEqualTo(63L);
      assertThat(promotedB1.invoke(() -> serverService.getEnqueuedHeadVersion(0, mP)))
          .isEqualTo(68L);

      // B2 (surviving promotable backup): compacted to V_floor=64 + synchronous cross-JVM RPC
      int b2PinPort = survivingB2.invoke(() -> {
        serverService.getDispatcher().acknowledgeCheckpoint(0, mP, 64L);
        ServerSocket ss = new ServerSocket(0, 4, InetAddress.getLoopbackAddress());
        Thread rpcThread = new Thread(() -> {
          try (ServerSocket serverSock = ss;
              Socket client = serverSock.accept();
              ObjectOutputStream out = new ObjectOutputStream(client.getOutputStream())) {
            out.flush();
            try (ObjectInputStream in = new ObjectInputStream(client.getInputStream())) {
              int b = in.readInt();
              String m = in.readUTF();
              String sub = in.readUTF();
              long floor = in.readLong();
              long ckpt = in.readLong();
              try {
                serverService.getDispatcher().applyReplicatedLowerPinOrThrow(b, m, sub, floor,
                    ckpt);
                out.writeUTF("OK");
                out.writeLong(0L);
              } catch (RvvMonotonicVectorDispatcher.ReplayFloorExceededException ex) {
                out.writeUTF("EXCEEDED");
                out.writeLong(ex.getBackupFloor());
              }
              out.flush();
            }
          } catch (Exception ignored) {
          }
        }, "b2-lower-pin-rpc");
        rpcThread.setDaemon(true);
        rpcThread.start();
        return ss.getLocalPort();
      });

      // Wire B1's synchronous CheckpointPinReplicator over loopback TCP to surviving B2 JVM
      promotedB1.invoke(() -> serverService.getDispatcher().setCheckpointPinReplicator(
          (b, m, sub, floor, pinnedCkpt) -> {
            try (Socket s = new Socket(InetAddress.getLoopbackAddress(), b2PinPort);
                ObjectOutputStream out = new ObjectOutputStream(s.getOutputStream())) {
              out.flush();
              try (ObjectInputStream in = new ObjectInputStream(s.getInputStream())) {
                out.writeInt(b);
                out.writeUTF(m);
                out.writeUTF(sub);
                out.writeLong(floor);
                out.writeLong(pinnedCkpt);
                out.flush();
                String status = in.readUTF();
                long backupFloor = in.readLong();
                if ("EXCEEDED".equals(status)) {
                  throw new RvvMonotonicVectorDispatcher.ReplayFloorExceededException(b, m,
                      pinnedCkpt, backupFloor);
                }
              }
            } catch (IOException e) {
              throw new RuntimeException("Lower-pin RPC to B2 failed", e);
            }
          }));

      // S_retry retries reconnect at V_client=63 -> B2 rejects (64 > 63) -> B1 imports 64!
      int replayedCount = promotedB1.invoke(() -> serverService
          .admitAndReplayForReconnect("S_retry", 0, Collections.singletonMap(mP, 63L)).size());
      assertThat(replayedCount).isZero();

      // Verify ALL atomic floor-import invariants on live promoted primary B1:
      long vFloor =
          promotedB1.invoke(() -> serverService.getDispatcher().getReplayFloorVersion(0, mP));
      long vCkpt =
          promotedB1.invoke(() -> serverService.getDispatcher().getCheckpointVersion(0, mP));
      long vEnq = promotedB1.invoke(() -> serverService.getEnqueuedHeadVersion(0, mP));
      assertThat(vFloor).isEqualTo(64L);
      assertThat(vCkpt).isEqualTo(65L);
      assertThat(vEnq).isEqualTo(68L);
      assertThat(promotedB1.invoke(() -> serverService.getTailSize(0, mP))).isEqualTo(4);
      assertThat(promotedB1.invoke(
          () -> serverService.getDispatcher().isSubscriberResyncRequired("S_retry", 0, mP)))
              .isTrue();
      assertThat(promotedB1.invoke(
          () -> serverService.getDispatcher().isSubscriberResyncRequired("S_low", 0, mP)))
              .isTrue();
      assertThat(promotedB1.invoke(
          () -> serverService.getDispatcher().isSubscriberResyncRequired("S_high", 0, mP)))
              .isFalse();
      assertThat(promotedB1.invoke(
          () -> new ArrayList<>(
              serverService.getDispatcher().getRegisteredCheckpointSubscribers())))
                  .containsExactly("S_high");
      long timerAfterImport =
          promotedB1.invoke(() -> serverService.getOldestUncoveredMutationTimeMs(0, mP));
      assertThat(timerAfterImport).isGreaterThan(0L).isLessThanOrEqualTo(timerBeforeImport);

      // S_high advances cleanly to 68 -> compacts tail and clears heartbeat timer; live post-
      // promotion write on m_S delivers cleanly!
      promotedB1.invoke(() -> {
        long ckpt =
            serverService.getDispatcher().acknowledgeSubscriberCheckpoint("S_high", 0, mP, 68L);
        assertThat(ckpt).isEqualTo(68L);
      });
      assertThat(promotedB1.invoke(() -> serverService.getTailSize(0, mP))).isZero();
      assertThat(promotedB1.invoke(() -> serverService.getOldestUncoveredMutationTimeMs(0, mP)))
          .isZero();

      promotedB1.invoke(() -> {
        Region<String, float[]> region = ClusterStartupRule.getCache().getRegion(REGION_NAME);
        region.put("r2m2-post-promotion-1", queryVec);
      });
      await().atMost(15, TimeUnit.SECONDS).untilAsserted(
          () -> assertThat(delivered).anyMatch(ev -> "r2m2-post-promotion-1".equals(ev.getKey())));
    } finally {
      for (int idx = 0; idx < servers.length; idx++) {
        if (alive[idx]) {
          servers[idx].invoke(ContinuousVectorRvvFloorImportDistributedTest::shutdownServerNode);
        }
      }
    }
  }

  /**
   * R1 M2 + R2 M2 3-server {@code rf=2} DUnit test: after primary {@code P} crashes with {@code 64}
   * replicated writes, promoted primary {@code B1} receives an unacknowledged {@code B1}-only
   * version {@code 65} (absent on surviving backup {@code B2}). On reconnect admission of
   * {@code S_ret} at {@code V_client=63}, synchronous cross-JVM lower-pin RPC to {@code B2}
   * returns {@code LowerPinAck(backupFloor=60, backupContiguousEnq=64)}, so {@code B1} admits
   * strictly with shared durable replay frontier {@code V_enq_dur = 64} (NOT {@code 65}). When
   * {@code B1} fails strictly AFTER lower-pin ACK and strictly BEFORE dispatch, {@code B2}
   * promotes and losslessly replays version {@code 64} (100% of {@code V_enq_dur}) plus live
   * post-promotion writes.
   */
  @Test
  public void postLowerPinAckPreDispatchPrimaryCrashReplaysSharedDurableFrontierOnSurvivingBackup()
      throws Exception {
    RvvClientGate clientGate = new RvvClientGate();
    clientGate.registerSubscription("sub-main");
    List<ContinuousVectorEvent> delivered = new CopyOnWriteArrayList<>();
    clientGate.addListener(delivered::add);
    receiver = new ClientEventReceiver(clientGate);
    int receiverPort = receiver.getPort();

    MemberVM locator = cluster.startLocatorVM(0);
    int locatorPort = locator.getPort();
    MemberVM server1 = cluster.startServerVM(1, locatorPort);
    MemberVM server2 = cluster.startServerVM(2, locatorPort);
    MemberVM server3 = cluster.startServerVM(3, locatorPort);
    MemberVM[] servers = new MemberVM[] {server1, server2, server3};
    boolean[] alive = new boolean[] {true, true, true};

    try {
      Random rng = new Random(20261228L);
      float[] queryVec = randomUnitVector(rng, VECTOR_DIM);
      List<VectorSubscription> subscriptions =
          Collections.singletonList(new VectorSubscription("sub-main", queryVec, 0.90f));

      for (MemberVM server : servers) {
        server.invoke(() -> initializeServerNode(subscriptions, receiverPort));
      }

      // 64 replicated acknowledged writes across all 3 rf=2 servers (P, B1, B2)
      server1.invoke(() -> {
        Region<String, float[]> region = ClusterStartupRule.getCache().getRegion(REGION_NAME);
        for (int i = 1; i <= 64; i++) {
          region.put("dur-doc-" + i, queryVec);
        }
      });

      int primaryIdx = -1;
      String primaryMemberId = null;
      for (int idx = 0; idx < servers.length; idx++) {
        String candidate = servers[idx].invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          if (pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)) {
            return pr.getDataStore().getLocalBucketById(0).getVersionMember().toString();
          }
          return null;
        });
        if (candidate != null) {
          primaryIdx = idx;
          primaryMemberId = candidate;
          break;
        }
      }
      assertThat(primaryIdx).isGreaterThanOrEqualTo(0);
      final String mP = primaryMemberId;

      int backupIdxA = (primaryIdx + 1) % 3;
      int backupIdxB = (primaryIdx + 2) % 3;
      MemberVM backupAVm = servers[backupIdxA];
      MemberVM backupBVm = servers[backupIdxB];

      await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
        assertThat(backupAVm.invoke(() -> serverService.getTailSize(0, mP)))
            .isGreaterThanOrEqualTo(64);
        assertThat(backupBVm.invoke(() -> serverService.getTailSize(0, mP)))
            .isGreaterThanOrEqualTo(64);
      });

      // Crash P -> B1 promotes while B2 stays promotable backup
      alive[primaryIdx] = false;
      cluster.crashVM(primaryIdx + 1);

      await().atMost(30, TimeUnit.SECONDS).until(() -> {
        boolean aPrim = backupAVm.invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
              && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
        });
        boolean bPrim = backupBVm.invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
              && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
        });
        return aPrim || bPrim;
      });

      boolean aIsPromoted = backupAVm.invoke(() -> {
        PartitionedRegion pr =
            (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
        return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0);
      });
      int b1Idx = aIsPromoted ? backupIdxA : backupIdxB;
      MemberVM promotedB1 = aIsPromoted ? backupAVm : backupBVm;
      MemberVM survivingB2 = aIsPromoted ? backupBVm : backupAVm;

      // Both B1 & B2 at (V_floor=60, V_ckpt=63); inject unacked B1-only version 65 on B1!
      promotedB1.invoke(() -> {
        serverService.getDispatcher().acknowledgeCheckpoint(0, mP, 60L);
        serverService.getDispatcher().recordReplicatedCheckpoint(0, mP, 63L);
        serverService.onBucketMutation(0, mP, 65L, "dur-doc-65-b1-only", queryVec, true);
      });
      assertThat(promotedB1.invoke(() -> serverService.getEnqueuedHeadVersion(0, mP)))
          .isEqualTo(65L);

      // Start cross-JVM LowerPinAck RPC endpoint on B2 (returning backupFloor=60, backupEnq=64)
      int b2PinAckPort = survivingB2.invoke(() -> {
        serverService.getDispatcher().acknowledgeCheckpoint(0, mP, 60L);
        serverService.getDispatcher().recordReplicatedCheckpoint(0, mP, 63L);
        ServerSocket ss = new ServerSocket(0, 4, InetAddress.getLoopbackAddress());
        Thread rpcThread = new Thread(() -> {
          try (ServerSocket serverSock = ss;
              Socket client = serverSock.accept();
              ObjectOutputStream out = new ObjectOutputStream(client.getOutputStream())) {
            out.flush();
            try (ObjectInputStream in = new ObjectInputStream(client.getInputStream())) {
              int b = in.readInt();
              String m = in.readUTF();
              String sub = in.readUTF();
              long floor = in.readLong();
              long ckpt = in.readLong();
              try {
                RvvMonotonicVectorDispatcher.LowerPinAck ack = serverService
                    .applyReplicatedLowerPinWithAck(b, m, sub, floor, ckpt);
                out.writeUTF("OK");
                out.writeLong(ack.getBackupFloor());
                out.writeLong(ack.getBackupContiguousEnq());
              } catch (RvvMonotonicVectorDispatcher.ReplayFloorExceededException ex) {
                out.writeUTF("EXCEEDED");
                out.writeLong(ex.getBackupFloor());
                out.writeLong(0L);
              }
              out.flush();
            }
          } catch (Exception ignored) {
          }
        }, "b2-lower-pin-ack-rpc");
        rpcThread.setDaemon(true);
        rpcThread.start();
        return ss.getLocalPort();
      });

      // Wire B1's AckCheckpointPinReplicator over loopback TCP to B2, and abort strictly AFTER
      // lower-pin ACK and BEFORE replay dispatch (capturing V_enq_dur=64 vs local V_enq=65)!
      long[] observedFrontiers = promotedB1.invoke(() -> {
        serverService.setCheckpointPinReplicator(
            (RvvMonotonicVectorDispatcher.AckCheckpointPinReplicator) (b, m, sub, floor,
                pinnedCkpt) -> {
              try (Socket s = new Socket(InetAddress.getLoopbackAddress(), b2PinAckPort);
                  ObjectOutputStream out = new ObjectOutputStream(s.getOutputStream())) {
                out.flush();
                try (ObjectInputStream in = new ObjectInputStream(s.getInputStream())) {
                  out.writeInt(b);
                  out.writeUTF(m);
                  out.writeUTF(sub);
                  out.writeLong(floor);
                  out.writeLong(pinnedCkpt);
                  out.flush();
                  String status = in.readUTF();
                  long bFloor = in.readLong();
                  long bEnq = in.readLong();
                  if ("EXCEEDED".equals(status)) {
                    throw new RvvMonotonicVectorDispatcher.ReplayFloorExceededException(b, m,
                        pinnedCkpt, bFloor);
                  }
                  return new RvvMonotonicVectorDispatcher.LowerPinAck(b, m, bFloor, bEnq);
                }
              } catch (IOException e) {
                throw new RuntimeException("LowerPinAck RPC to B2 failed", e);
              }
            });
        long[] frontiers = new long[2];
        serverService.getDispatcher().setAfterLowerPinAckBeforeDispatchHookForTest(admission -> {
          frontiers[0] = admission.getDurableReplayFrontier(mP);
          frontiers[1] = admission.getLocalContiguousEnq(mP);
          throw new IllegalStateException("B1 crashed after lower-pin ACK, before dispatch");
        });
        boolean aborted = false;
        try {
          serverService.admitAndReplayForReconnectWithResult("S_ret", 0,
              Collections.singletonMap(mP, 63L));
        } catch (IllegalStateException expected) {
          aborted = true;
        }
        assertThat(aborted).isTrue();
        return frontiers;
      });
      assertThat(observedFrontiers[0]).isEqualTo(64L); // V_enq_dur = 64 (excludes B1-only 65!)
      assertThat(observedFrontiers[1]).isEqualTo(65L); // local V_enq = 65

      // Now fail B1 (graceful departure preserving single surviving quorum) -> B2 promotes!
      alive[b1Idx] = false;
      promotedB1.invoke(() -> {
        shutdownServerNode();
        ClusterStartupRule.getCache().close();
      });
      await().atMost(30, TimeUnit.SECONDS).until(() -> survivingB2.invoke(() -> {
        PartitionedRegion pr =
            (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
        return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
            && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
      }));

      // B2 losslessly replays version 64 (100% of V_enq_dur=64) with zero resync!
      List<Long> replayedOnB2 = survivingB2.invoke(() -> {
        RvvMonotonicVectorDispatcher.ReconnectAdmissionResult res =
            serverService.admitAndReplayForReconnectWithResult("S_ret", 0,
                Collections.singletonMap(mP, 63L));
        assertThat(res.isAdmitted()).isTrue();
        assertThat(res.getDurableReplayFrontier(mP)).isEqualTo(64L);
        List<Long> versions = new ArrayList<>();
        for (ContinuousVectorEvent ev : res.getReplayedEvents()) {
          versions.add(ev.getRegionVersion());
        }
        return versions;
      });
      assertThat(replayedOnB2).containsExactly(64L);
      assertThat(survivingB2.invoke(() -> serverService.isResyncRequired(0, mP))).isFalse();

      // Post-promotion live write on B2 delivers cleanly
      survivingB2.invoke(() -> {
        Region<String, float[]> region = ClusterStartupRule.getCache().getRegion(REGION_NAME);
        region.put("dur-post-b2-promotion-1", queryVec);
      });
      await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(delivered)
          .anyMatch(ev -> "dur-post-b2-promotion-1".equals(ev.getKey())));
    } finally {
      for (int idx = 0; idx < servers.length; idx++) {
        if (alive[idx]) {
          servers[idx].invoke(ContinuousVectorRvvFloorImportDistributedTest::shutdownServerNode);
        }
      }
    }
  }

  /**
   * R1 M3 3-server {@code rf=2} DUnit test: verifies that each replicated {@code TailMutation}
   * retains its immutable admission match set across failover with intervening subscription churn
   * ({@code unregisterSubscription("sub-old")} + {@code registerSubscription("sub-new")} strictly
   * between original mutation admission on primary/backups and promoted-backup replay). Pre-churn
   * mutations replayed from the promoted backup reproduce the EXACT admission-time tuple set
   * ({@code sub-persist} + {@code sub-old}, ZERO spurious {@code sub-new}), whereas post-promotion
   * live writes reproduce the updated subscription set ({@code sub-persist} + {@code sub-new},
   * ZERO {@code sub-old}).
   */
  @Test
  public void promotedBackupReplayReproducesExactAdmissionMatchSetUnderInterveningSubscriptionChurn()
      throws Exception {
    RvvClientGate clientGate = new RvvClientGate();
    clientGate.registerSubscription("sub-persist");
    clientGate.registerSubscription("sub-old");
    clientGate.registerSubscription("sub-new");
    List<ContinuousVectorEvent> delivered = new CopyOnWriteArrayList<>();
    clientGate.addListener(delivered::add);
    receiver = new ClientEventReceiver(clientGate);
    int receiverPort = receiver.getPort();

    MemberVM locator = cluster.startLocatorVM(0);
    int locatorPort = locator.getPort();
    MemberVM server1 = cluster.startServerVM(1, locatorPort);
    MemberVM server2 = cluster.startServerVM(2, locatorPort);
    MemberVM server3 = cluster.startServerVM(3, locatorPort);
    MemberVM[] servers = new MemberVM[] {server1, server2, server3};
    boolean[] alive = new boolean[] {true, true, true};

    try {
      Random rng = new Random(20261229L);
      float[] queryVec = randomUnitVector(rng, VECTOR_DIM);
      List<VectorSubscription> initialSubs = new ArrayList<>();
      initialSubs.add(new VectorSubscription("sub-persist", queryVec, 0.90f));
      initialSubs.add(new VectorSubscription("sub-old", queryVec, 0.90f));

      for (MemberVM server : servers) {
        server.invoke(() -> initializeServerNode(initialSubs, receiverPort));
      }

      // Admit 10 mutations across primary P and both rf=2 backups (B1, B2)
      server1.invoke(() -> {
        Region<String, float[]> region = ClusterStartupRule.getCache().getRegion(REGION_NAME);
        for (int i = 1; i <= 10; i++) {
          region.put("churn-doc-" + i, queryVec);
        }
      });

      int primaryIdx = -1;
      String primaryMemberId = null;
      for (int idx = 0; idx < servers.length; idx++) {
        String candidate = servers[idx].invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          if (pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)) {
            return pr.getDataStore().getLocalBucketById(0).getVersionMember().toString();
          }
          return null;
        });
        if (candidate != null) {
          primaryIdx = idx;
          primaryMemberId = candidate;
          break;
        }
      }
      assertThat(primaryIdx).isGreaterThanOrEqualTo(0);
      final String mP = primaryMemberId;

      int backupIdxA = (primaryIdx + 1) % 3;
      int backupIdxB = (primaryIdx + 2) % 3;
      MemberVM backupAVm = servers[backupIdxA];
      MemberVM backupBVm = servers[backupIdxB];

      await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
        assertThat(backupAVm.invoke(() -> serverService.getTailSize(0, mP)))
            .isGreaterThanOrEqualTo(10);
        assertThat(backupBVm.invoke(() -> serverService.getTailSize(0, mP)))
            .isGreaterThanOrEqualTo(10);
      });

      // Intervening subscription churn on BOTH backups strictly BEFORE primary crash & promotion!
      for (MemberVM backup : new MemberVM[] {backupAVm, backupBVm}) {
        backup.invoke(() -> {
          assertThat(serverService.unregisterSubscription("sub-old")).isTrue();
          serverService.registerSubscription("sub-new", queryVec, 0.90f);
        });
      }

      // Crash primary P -> one surviving backup promotes to B1
      alive[primaryIdx] = false;
      cluster.crashVM(primaryIdx + 1);

      await().atMost(30, TimeUnit.SECONDS).until(() -> {
        boolean aPrim = backupAVm.invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
              && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
        });
        boolean bPrim = backupBVm.invoke(() -> {
          PartitionedRegion pr =
              (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
          return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0)
              && serverService.getDispatcher().getTotalPromotionsHandled() >= 1L;
        });
        return aPrim || bPrim;
      });

      boolean aIsPromoted = backupAVm.invoke(() -> {
        PartitionedRegion pr =
            (PartitionedRegion) ClusterStartupRule.getCache().getRegion(REGION_NAME);
        return pr.getDataStore().getAllLocalPrimaryBucketIds().contains(0);
      });
      MemberVM promotedB1 = aIsPromoted ? backupAVm : backupBVm;

      // Verify reconnect replay on promoted B1 for pre-churn versions (5, 10] reproduces EXACT
      // admission match set {sub-persist, sub-old} with ZERO spurious sub-new!
      List<String> replayedTuples = promotedB1.invoke(() -> {
        List<ContinuousVectorEvent> replayed = serverService.admitAndReplayForReconnect(
            "churn-reconnect-client", 0, Collections.singletonMap(mP, 5L));
        List<String> tuples = new ArrayList<>();
        for (ContinuousVectorEvent ev : replayed) {
          if (!ev.isHeartbeat()) {
            tuples.add(ev.getSubscriptionId() + "|" + ev.getKey() + "|" + ev.getRegionVersion());
          }
        }
        return tuples;
      });
      List<String> expectedPreChurnTuples = new ArrayList<>();
      for (int i = 6; i <= 10; i++) {
        expectedPreChurnTuples.add("sub-persist|churn-doc-" + i + "|" + i);
        expectedPreChurnTuples.add("sub-old|churn-doc-" + i + "|" + i);
      }
      assertThat(replayedTuples).containsExactlyInAnyOrderElementsOf(expectedPreChurnTuples);
      assertThat(replayedTuples).noneMatch(t -> t.startsWith("sub-new|"));

      // Verify live TCP delivery from promotion replay ALSO never emitted sub-new for pre-churn
      // churn-doc-1..10
      await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
        assertThat(delivered).anyMatch(
            ev -> "sub-persist".equals(ev.getSubscriptionId()) && "churn-doc-10".equals(
                ev.getKey()));
      });
      assertThat(delivered)
          .noneMatch(ev -> "sub-new".equals(ev.getSubscriptionId())
              && String.valueOf(ev.getKey()).startsWith("churn-doc-"));

      // Post-promotion live writes reflect updated subscriptions: sub-persist + sub-new (NOT
      // sub-old)
      promotedB1.invoke(() -> {
        Region<String, float[]> region = ClusterStartupRule.getCache().getRegion(REGION_NAME);
        region.put("post-churn-doc-1", queryVec);
        region.put("post-churn-doc-2", queryVec);
      });
      await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
        assertThat(delivered).anyMatch(ev -> "sub-persist".equals(ev.getSubscriptionId())
            && "post-churn-doc-2".equals(ev.getKey()));
        assertThat(delivered).anyMatch(ev -> "sub-new".equals(ev.getSubscriptionId())
            && "post-churn-doc-2".equals(ev.getKey()));
      });
      assertThat(delivered)
          .noneMatch(ev -> "sub-old".equals(ev.getSubscriptionId())
              && String.valueOf(ev.getKey()).startsWith("post-churn-doc-"));
    } finally {
      for (int idx = 0; idx < servers.length; idx++) {
        if (alive[idx]) {
          servers[idx].invoke(ContinuousVectorRvvFloorImportDistributedTest::shutdownServerNode);
        }
      }
    }
  }

  private static void initializeServerNode(List<VectorSubscription> subscriptions,
      int receiverPort) throws IOException {
    RouterConfig config = RouterConfig.builder(VECTOR_DIM)
        .numClusters(8)
        .expectedSurvivalFraction(0.20d)
        .hysteresisDelta(0.15d)
        .randomSeed(777L)
        .build();
    ChordalVoronoiRouter router = new ChordalVoronoiRouter(config);
    RvvMonotonicVectorDispatcher dispatcher = new RvvMonotonicVectorDispatcher(router, 1024);
    serverService = new ContinuousVectorQueryService(router, dispatcher);
    serverService.setHeartbeatIntervalEvents(128);
    serverService.registerSubscriptions(subscriptions);

    serverTcpSink = new TcpEventSink(receiverPort);
    serverService.addEventSink(serverTcpSink);

    serverReplayExecutor = Executors.newSingleThreadExecutor(r -> {
      Thread t = new Thread(r, "rvv-floor-import-replay");
      t.setDaemon(true);
      return t;
    });

    Cache cache = ClusterStartupRule.getCache();
    PartitionAttributesFactory<String, float[]> paf = new PartitionAttributesFactory<>();
    paf.setRedundantCopies(2);
    paf.setTotalNumBuckets(1);
    paf.addPartitionListener(
        serverService.createPartitionListener(val -> (float[]) val, serverReplayExecutor));

    cache.<String, float[]>createRegionFactory(RegionShortcut.PARTITION_REDUNDANT)
        .setPartitionAttributes(paf.create())
        .addCacheListener(serverService.createCacheListener(val -> (float[]) val))
        .create(REGION_NAME);
  }

  private static void shutdownServerNode() {
    if (serverReplayExecutor != null) {
      serverReplayExecutor.shutdownNow();
      serverReplayExecutor = null;
    }
    if (serverTcpSink != null) {
      serverTcpSink.close();
      serverTcpSink = null;
    }
    if (serverService != null) {
      serverService.stopIdleHeartbeatScheduler();
      serverService = null;
    }
  }

  private static float[] randomUnitVector(Random rng, int dim) {
    float[] v = new float[dim];
    for (int i = 0; i < dim; i++) {
      v[i] = (float) rng.nextGaussian();
    }
    return VectorSubscription.normalize(v);
  }

  private static final class TcpEventSink implements ContinuousVectorEventSink {
    private final Socket socket;
    private final ObjectOutputStream out;

    TcpEventSink(int port) throws IOException {
      this.socket = new Socket(InetAddress.getLoopbackAddress(), port);
      this.out = new ObjectOutputStream(socket.getOutputStream());
      this.out.flush();
    }

    @Override
    public synchronized void onEvent(ContinuousVectorEvent event) {
      try {
        out.writeObject(event);
        out.flush();
        out.reset();
      } catch (IOException ignored) {
      }
    }

    synchronized void close() {
      try {
        out.close();
      } catch (IOException ignored) {
      }
      try {
        socket.close();
      } catch (IOException ignored) {
      }
    }
  }

  private static final class ClientEventReceiver {
    private final ServerSocket serverSocket;
    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
      Thread t = new Thread(r, "rvv-floor-import-client-receiver");
      t.setDaemon(true);
      return t;
    });
    private final AtomicBoolean running = new AtomicBoolean(true);

    ClientEventReceiver(RvvClientGate gate) throws IOException {
      this.serverSocket = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
      executor.submit(() -> {
        while (running.get()) {
          try {
            Socket client = serverSocket.accept();
            executor.submit(() -> handleConnection(client, gate));
          } catch (SocketException e) {
            if (!running.get()) {
              break;
            }
          } catch (IOException ignored) {
          }
        }
      });
    }

    int getPort() {
      return serverSocket.getLocalPort();
    }

    private void handleConnection(Socket socket, RvvClientGate gate) {
      try (Socket s = socket; ObjectInputStream in = new ObjectInputStream(s.getInputStream())) {
        while (running.get()) {
          Object obj = in.readObject();
          if (obj instanceof ContinuousVectorEvent) {
            gate.tryAccept((ContinuousVectorEvent) obj);
          }
        }
      } catch (EOFException | SocketException ignored) {
      } catch (IOException | ClassNotFoundException ignored) {
      }
    }

    void close() {
      running.set(false);
      try {
        serverSocket.close();
      } catch (IOException ignored) {
      }
      executor.shutdownNow();
    }
  }
}
