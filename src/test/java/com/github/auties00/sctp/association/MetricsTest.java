// Copyright 2025 The dcSCTP Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.receive.ReassemblyQueue;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for socket telemetry metrics: packet/message counters, retransmission
 * counters, congestion window and receiver window sizes. The negotiation facts split out of the
 * metrics snapshot are covered by {@link NegotiatedCapabilitiesTest}. Ported from
 * {@code socket/socket_tests.rs}.
 */
class MetricsTest {
    @Test
    void initialMetricsAreUnset() {
        var socketA = createSocket("A");
        assertTrue(socketA.metrics().isEmpty());
    }

    @Test
    void rxAndTxPacketMetricsIncrease() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var initialARwnd = (long) ((float) options.maxReceiverWindowBufferSize()
                * ReassemblyQueue.HIGH_WATERMARK_FRACTION);

        var metrics = socketA.metrics().orElseThrow();
        assertEquals(2, metrics.sentPackets());
        assertEquals(2, metrics.receivedPackets());
        assertEquals(0, metrics.sentMessages());
        assertEquals(options.cwndMtusInitial() * options.mtu(), metrics.congestionWindowBytes());
        assertEquals(0, metrics.unacknowledgedDataCount());

        metrics = socketZ.metrics().orElseThrow();
        assertEquals(2, metrics.receivedPackets());
        assertEquals(0, metrics.receivedMessages());

        var payloadSize = 2;
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[payloadSize])),
                SendOptions.defaults());

        metrics = socketA.metrics().orElseThrow();
        assertEquals(1, metrics.unacknowledgedDataCount());

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertEquals(1, socketZ.messagesReadyCount());

        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        metrics = socketA.metrics().orElseThrow();
        // The reassembled message is still in the socket, and not consumed, so the receiver window
        // size doesn't recover to its initial value; a message this small is charged the minimum.
        assertEquals(initialARwnd - ReassemblyQueue.MIN_ENTRY_CHARGE_BYTES, metrics.peerReceiverWindowBytes());
        assertEquals(0, metrics.unacknowledgedDataCount());
        assertEquals(3, metrics.sentPackets());
        assertEquals(3, metrics.receivedPackets());
        assertEquals(1, metrics.sentMessages());

        metrics = socketZ.metrics().orElseThrow();
        assertEquals(3, metrics.receivedPackets());
        assertEquals(1, metrics.receivedMessages());

        // Send one more (large, fragmented), and receive the delayed SACK.
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() * 2 + 1])),
                SendOptions.defaults());
        metrics = socketA.metrics().orElseThrow();
        assertEquals(3, metrics.unacknowledgedDataCount());

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectNoEvent(socketZ.pollEvent());
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        metrics = socketA.metrics().orElseThrow();
        assertEquals(1, metrics.unacknowledgedDataCount());
        assertTrue(metrics.peerReceiverWindowBytes() > 0 && metrics.peerReceiverWindowBytes() < initialARwnd);

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertEquals(2, socketZ.messagesReadyCount());
        socketZ.nextMessage().orElseThrow();
        socketZ.nextMessage().orElseThrow();

        // Delayed sack
        var now = socketZ.pollTimeout();
        socketA.advanceTime(now);
        socketZ.advanceTime(now);

        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        metrics = socketA.metrics().orElseThrow();
        assertEquals(0, metrics.unacknowledgedDataCount());
        assertEquals(5, metrics.receivedPackets());
        // With all reassembled messages consumed from `socketZ`, the receiver window recovers.
        assertEquals(initialARwnd, metrics.peerReceiverWindowBytes());
    }

    @Test
    void retransmitsLostPacketOnlyOnceInLargeBurst() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // A message large enough that many packets are still in flight when the second packet is
        // detected as lost and fast retransmitted. The SACKs for those in-flight packets reach A
        // before the retransmission reaches Z, and they must not cause the lost packet to be
        // retransmitted again.
        var payloadSize = options.mtu() * 20;
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[payloadSize])),
                SendOptions.defaults());

        // Receive first packet, drop second, receive the rest in order.
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA -> /lost/ Z
        expectSentPacket(socketA.pollEvent());
        exchangePackets(socketA, socketZ);

        assertEquals(payloadSize, socketZ.nextMessage().orElseThrow().payload().remaining());
        var metrics = socketA.metrics().orElseThrow();
        assertEquals(1, metrics.retransmittedPackets());
        assertEquals(
                SctpMath.roundDownTo4(options.mtu() - SctpPacket.COMMON_HEADER_SIZE),
                metrics.retransmittedBytes());
    }

    @Test
    void retransmissionMetricsAreSetForFastRetransmit() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Enough to trigger fast retransmit of the missing second packet.
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() * 5])),
                SendOptions.defaults());

        // Receive first packet, drop second, receive and retransmit the remaining.
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectSentPacket(socketA.pollEvent()); // (lost)
        exchangePackets(socketA, socketZ);

        var metrics = socketA.metrics().orElseThrow();
        assertEquals(1, metrics.retransmittedPackets());
        assertEquals(
                SctpMath.roundDownTo4(options.mtu() - SctpPacket.COMMON_HEADER_SIZE),
                metrics.retransmittedBytes());
    }

    @Test
    void retransmissionMetricsAreSetForNormalRetransmit() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[12])), SendOptions.defaults());

        expectSentPacket(socketA.pollEvent()); // (lost)
        exchangePackets(socketA, socketZ);

        var metrics = socketA.metrics().orElseThrow();
        assertEquals(1, metrics.retransmittedPackets());
        assertEquals(12 + DataChunk.HEADER_SIZE, metrics.retransmittedBytes());
    }

    @Test
    void unackDataAlsoIncludesSendQueue() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var messageBytes = options.mtu() * 10;
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[messageBytes])),
                SendOptions.defaults());

        var payloadBytes = options.mtu() - SctpPacket.COMMON_HEADER_SIZE - DataChunk.HEADER_SIZE;
        var expectedSentPackets = options.cwndMtusInitial();
        var expectedQueuedBytes = messageBytes - (expectedSentPackets * payloadBytes);
        var expectedQueuedPackets = expectedQueuedBytes / payloadBytes;

        // Due to alignment, padding etc, it's hard to calculate the exact number, but it should be
        // in this range.
        var unacknowledgedDataCount = socketA.metrics().orElseThrow().unacknowledgedDataCount();
        assertTrue(unacknowledgedDataCount >= expectedSentPackets + expectedQueuedPackets);
        assertTrue(unacknowledgedDataCount <= expectedSentPackets + expectedQueuedPackets + 2);
    }
}
