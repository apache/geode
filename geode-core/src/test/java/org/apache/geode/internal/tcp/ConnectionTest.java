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
package org.apache.geode.internal.tcp;

import static org.apache.geode.internal.inet.LocalHostUtil.getLocalHost;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.geode.CancelCriterion;
import org.apache.geode.alerting.internal.spi.AlertingAction;
import org.apache.geode.distributed.internal.DMStats;
import org.apache.geode.distributed.internal.Distribution;
import org.apache.geode.distributed.internal.DistributionConfig;
import org.apache.geode.distributed.internal.DistributionManager;
import org.apache.geode.distributed.internal.DistributionMessage;
import org.apache.geode.distributed.internal.membership.InternalDistributedMember;
import org.apache.geode.internal.HeapDataOutputStream;
import org.apache.geode.internal.InternalDataSerializer;
import org.apache.geode.internal.monitoring.ThreadsMonitoring;
import org.apache.geode.internal.monitoring.executor.AbstractExecutor;
import org.apache.geode.internal.net.BufferPool;
import org.apache.geode.internal.net.SocketCloser;
import org.apache.geode.internal.serialization.KnownVersion;
import org.apache.geode.internal.serialization.VersioningIO;
import org.apache.geode.test.junit.categories.MembershipTest;

@Category(MembershipTest.class)
public class ConnectionTest {

  @After
  public void tearDown() {
    Connection.clearP2PConnectTimeout();
  }

  @SuppressWarnings("ConstantConditions")
  @Test
  public void canBeMocked() throws Exception {
    Connection mockConnection = mock(Connection.class);
    SocketChannel channel = null;
    ByteBuffer buffer = null;
    boolean forceAsync = true;
    DistributionMessage mockDistributionMessage = mock(DistributionMessage.class);

    mockConnection.writeFully(channel, buffer, forceAsync, mockDistributionMessage);

    verify(mockConnection, times(1)).writeFully(channel, buffer, forceAsync,
        mockDistributionMessage);
  }

  /**
   * Test whether suspicion is raised about a member that closes its shared/unordered TCPConduit
   * connection
   */
  @Test
  public void testSuspicionRaised() throws Exception {
    ConnectionTable connectionTable = mock(ConnectionTable.class);
    Distribution distribution = mock(Distribution.class);
    DistributionManager distributionManager = mock(DistributionManager.class);
    DMStats dmStats = mock(DMStats.class);
    CancelCriterion stopper = mock(CancelCriterion.class);
    SocketCloser socketCloser = mock(SocketCloser.class);
    TCPConduit tcpConduit = mock(TCPConduit.class);
    ThreadsMonitoring threadMonitoring = mock(ThreadsMonitoring.class);
    AbstractExecutor abstractExecutor = mock(AbstractExecutor.class);

    when(connectionTable.getBufferPool()).thenReturn(new BufferPool(dmStats));
    when(connectionTable.getConduit()).thenReturn(tcpConduit);
    when(connectionTable.getDM()).thenReturn(distributionManager);
    when(connectionTable.getSocketCloser()).thenReturn(socketCloser);
    when(distributionManager.getDistribution()).thenReturn(distribution);
    when(stopper.cancelInProgress()).thenReturn(null);
    when(tcpConduit.getCancelCriterion()).thenReturn(stopper);
    when(tcpConduit.getDM()).thenReturn(distributionManager);
    when(tcpConduit.getSocketId()).thenReturn(new InetSocketAddress(getLocalHost(), 10337));
    when(tcpConduit.getStats()).thenReturn(dmStats);
    when(distributionManager.getThreadMonitoring()).thenReturn(threadMonitoring);
    when(threadMonitoring.createAbstractExecutor(any())).thenReturn(abstractExecutor);

    SocketChannel channel = SocketChannel.open();

    Connection connection = new Connection(connectionTable, channel.socket());
    connection.setSharedUnorderedForTest();
    connection.run();

    verify(distribution).suspectMember(isNull(), anyString());
  }

  @Test
  public void connectTimeoutIsShortWhenAlerting() throws UnknownHostException {
    ConnectionTable connectionTable = mock(ConnectionTable.class);
    DistributionConfig distributionConfig = mock(DistributionConfig.class);
    TCPConduit tcpConduit = mock(TCPConduit.class);

    when(connectionTable.getConduit()).thenReturn(tcpConduit);
    when(connectionTable.getBufferPool()).thenReturn(mock(BufferPool.class));
    when(distributionConfig.getMemberTimeout()).thenReturn(100);
    when(tcpConduit.getSocketId()).thenReturn(new InetSocketAddress(getLocalHost(), 12345));

    Connection connection = new Connection(connectionTable, mock(Socket.class));

    int normalTimeout = connection.getP2PConnectTimeout(distributionConfig);
    assertThat(normalTimeout).isEqualTo(600);

    AlertingAction.execute(
        () -> assertThat(connection.getP2PConnectTimeout(distributionConfig)).isEqualTo(100));
  }

  private Connection createSpiedConnection() throws IOException {
    ConnectionTable connectionTable = mock(ConnectionTable.class);
    Distribution distribution = mock(Distribution.class);
    DistributionManager distributionManager = mock(DistributionManager.class);
    DMStats dmStats = mock(DMStats.class);
    CancelCriterion stopper = mock(CancelCriterion.class);
    SocketCloser socketCloser = mock(SocketCloser.class);
    TCPConduit tcpConduit = mock(TCPConduit.class);

    when(connectionTable.getBufferPool()).thenReturn(new BufferPool(dmStats));
    when(connectionTable.getConduit()).thenReturn(tcpConduit);
    when(connectionTable.getDM()).thenReturn(distributionManager);
    when(connectionTable.getSocketCloser()).thenReturn(socketCloser);
    when(distributionManager.getDistribution()).thenReturn(distribution);
    when(stopper.cancelInProgress()).thenReturn(null);
    when(tcpConduit.getCancelCriterion()).thenReturn(stopper);
    when(tcpConduit.getDM()).thenReturn(distributionManager);
    when(tcpConduit.getSocketId()).thenReturn(new InetSocketAddress(getLocalHost(), 10337));
    when(tcpConduit.getStats()).thenReturn(dmStats);

    SocketChannel channel = SocketChannel.open();

    Connection connection = new Connection(connectionTable, channel.socket());
    connection = spy(connection);
    return connection;
  }

  @Test
  public void firstCallToNotifyHandshakeWaiterWillClearSSLInputBuffer() throws Exception {
    Connection connection = createSpiedConnection();
    connection.notifyHandshakeWaiter(true);
    verify(connection, times(1)).clearSSLInputBuffer();
  }

  @Test
  public void secondCallWithTrueToNotifyHandshakeWaiterShouldNotClearSSLInputBuffer()
      throws Exception {
    Connection connection = createSpiedConnection();
    connection.notifyHandshakeWaiter(true);
    connection.notifyHandshakeWaiter(true);
    verify(connection, times(1)).clearSSLInputBuffer();
  }

  @Test
  public void secondCallWithFalseToNotifyHandshakeWaiterShouldNotClearSSLInputBuffer()
      throws Exception {
    Connection connection = createSpiedConnection();
    connection.notifyHandshakeWaiter(true);
    connection.notifyHandshakeWaiter(false);
    verify(connection, times(1)).clearSSLInputBuffer();
  }

  @Test
  public void checkHandshakeInitialByteAccepts0() throws IOException {
    final DataInput dataInput = mock(DataInput.class);
    when(dataInput.readByte()).thenReturn((byte) 0);

    Connection.checkHandshakeInitialByte(dataInput);

    verify(dataInput).readByte();
    verifyNoMoreInteractions(dataInput);
  }

  @Test
  public void checkHandshakeInitialByteThrowsNot0() throws IOException {
    final DataInput dataInput = mock(DataInput.class);
    when(dataInput.readByte()).thenReturn((byte) 1);

    assertThatThrownBy(() -> Connection.checkHandshakeInitialByte(dataInput))
        .isInstanceOf(IllegalStateException.class);

    verify(dataInput).readByte();
    verifyNoMoreInteractions(dataInput);
  }

  @Test
  public void checkHandshakeVersionAcceptsCurrentVersion() throws IOException {
    final DataInput dataInput = mock(DataInput.class);
    when(dataInput.readByte()).thenReturn(Connection.HANDSHAKE_VERSION);

    Connection.checkHandshakeVersion(dataInput);

    verify(dataInput).readByte();
    verifyNoMoreInteractions(dataInput);
  }

  @Test
  public void checkHandshakeVersionThrowsWhenNotCurrentVersion() throws IOException {
    final DataInput dataInput = mock(DataInput.class);
    when(dataInput.readByte()).thenReturn((byte) 1);

    assertThatThrownBy(() -> Connection.checkHandshakeVersion(dataInput))
        .isInstanceOf(IllegalStateException.class);

    verify(dataInput).readByte();
    verifyNoMoreInteractions(dataInput);
  }

  @Test
  public void readDominoNumberSharedResourceTrueReturns0() throws IOException {
    final DataInput dataInput = mock(DataInput.class);
    when(dataInput.readInt()).thenReturn(1);

    final int dominoNumber = Connection.readDominoNumber(dataInput, true);
    assertThat(dominoNumber).isEqualTo(0);

    verify(dataInput).readInt();
    verifyNoMoreInteractions(dataInput);
  }

  @Test
  public void readDominoNumberSharedResourceFalseReturnsValue() throws IOException {
    final DataInput dataInput = mock(DataInput.class);
    when(dataInput.readInt()).thenReturn(1);

    final int dominoNumber = Connection.readDominoNumber(dataInput, false);
    assertThat(dominoNumber).isEqualTo(1);

    verify(dataInput).readInt();
    verifyNoMoreInteractions(dataInput);
  }

  @Test
  public void readHandshakeForReceiverDoesNotReplyWhenMemberKeyDiffers() throws Exception {
    final TCPConduit tcpConduit = mock(TCPConduit.class);
    final SocketChannel channel = SocketChannel.open();
    final Connection connection = receiverFor(tcpConduit, channel);
    final InternalDistributedMember remoteMember =
        new InternalDistributedMember("localhost", 41000);
    final byte[] memberKey = new byte[] {1, 2, 3, 4};
    when(tcpConduit.isMemberKeyMismatch(memberKey)).thenReturn(true);

    final boolean stopped =
        connection.readHandshakeForReceiver(handshakeFor(remoteMember, memberKey));

    assertThat(stopped).isTrue();
    verify(tcpConduit).isMemberKeyMismatch(memberKey);
    verify(connection, never()).writeFully(any(), any(), anyBoolean(), any());

    channel.close();
  }

  @Test
  public void readHandshakeForReceiverDoesNotReplyWhenMemberKeyIsMissing() throws Exception {
    final TCPConduit tcpConduit = mock(TCPConduit.class);
    final SocketChannel channel = SocketChannel.open();
    final Connection connection = receiverFor(tcpConduit, channel);
    final InternalDistributedMember remoteMember =
        new InternalDistributedMember("localhost", 41000);
    when(tcpConduit.isMemberKeyMismatch(null)).thenReturn(true);

    final boolean stopped = connection.readHandshakeForReceiver(handshakeFor(remoteMember, null));

    assertThat(stopped).isTrue();
    verify(tcpConduit).isMemberKeyMismatch(null);
    verify(connection, never()).writeFully(any(), any(), anyBoolean(), any());

    channel.close();
  }

  @Test
  public void readHandshakeForReceiverRepliesWhenMemberKeyMatches() throws Exception {
    final TCPConduit tcpConduit = mock(TCPConduit.class);
    final SocketChannel channel = SocketChannel.open();
    final Connection connection = receiverFor(tcpConduit, channel);
    final InternalDistributedMember remoteMember =
        new InternalDistributedMember("localhost", 41000);
    final byte[] memberKey = new byte[] {1, 2, 3, 4};
    when(tcpConduit.isMemberKeyMismatch(memberKey)).thenReturn(false);

    final boolean stopped =
        connection.readHandshakeForReceiver(handshakeFor(remoteMember, memberKey));

    assertThat(stopped).isFalse();
    verify(tcpConduit).isMemberKeyMismatch(memberKey);
    verify(connection).writeFully(any(), any(), anyBoolean(), any());

    channel.close();
  }

  private static Connection receiverFor(final TCPConduit tcpConduit, final SocketChannel channel)
      throws Exception {
    final ConnectionTable connectionTable = mock(ConnectionTable.class);
    when(connectionTable.getConduit()).thenReturn(tcpConduit);
    when(connectionTable.getDM()).thenReturn(mock(DistributionManager.class));
    when(connectionTable.getBufferPool()).thenReturn(new BufferPool(mock(DMStats.class)));
    when(connectionTable.getSocketCloser()).thenReturn(mock(SocketCloser.class));
    when(tcpConduit.getSocketId()).thenReturn(new InetSocketAddress(getLocalHost(), 10337));
    when(tcpConduit.getConfig()).thenReturn(mock(DistributionConfig.class));
    when(tcpConduit.getCancelCriterion()).thenReturn(mock(CancelCriterion.class));
    when(tcpConduit.getMemberId()).thenReturn(new InternalDistributedMember("localhost", 2345));
    when(tcpConduit.getStats()).thenReturn(mock(DMStats.class));

    final Connection connection = spy(new Connection(connectionTable, channel.socket()));
    doNothing().when(connection).writeFully(any(), any(), anyBoolean(), any());
    return connection;
  }

  /**
   * Builds a connect handshake in the layout the sender writes.
   */
  private static DataInputStream handshakeFor(final InternalDistributedMember member,
      final byte[] memberKey) throws IOException {
    final HeapDataOutputStream out = new HeapDataOutputStream(512);
    out.writeByte(0);
    out.writeByte(Connection.HANDSHAKE_VERSION);
    InternalDataSerializer.invokeToData(member, out);
    out.writeBoolean(true); // sharedResource
    out.writeBoolean(true); // preserveOrder
    out.writeLong(1L); // uniqueId
    VersioningIO.writeOrdinal(out, KnownVersion.CURRENT.ordinal(), true);
    out.writeInt(1); // domino count
    if (memberKey != null) {
      out.write(memberKey);
    }
    return new DataInputStream(new ByteArrayInputStream(out.toByteArray()));
  }

}
