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
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatAckChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatRequestChunk;
import com.github.auties00.sctp.packet.parameter.HeartbeatInfoParameter;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;

import static com.github.auties00.sctp.ErrorKind.TOO_MANY_RETRIES;
import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnAborted;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-peer integration tests for the heartbeat mechanism: request/ack round-trips, interval timer
 * restarts, error-counter recovery, and connection aborts after too many lost heartbeats. Ported
 * from {@code socket/socket_tests.rs}.
 */
class HeartbeatTest {
    @Test
    void sendingHeartbeatAnswersWithAck() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        final byte[] heartbeatPayload = {1, 2, 3, 4};
        var packet = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatRequestChunk(List.of(
                        new HeartbeatInfoParameter(heartbeatPayload.clone()))))
                .build();
        socketA.handleInput(packet);
        var response = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertEquals(1, response.chunks().size());
        var ack = assertInstanceOf(HeartbeatAckChunk.class, response.chunks().get(0));
        assertEquals(1, ack.parameters().size());

        var info = assertInstanceOf(HeartbeatInfoParameter.class, ack.parameters().get(0));
        assertArrayEquals(heartbeatPayload, info.info());
    }

    @Test
    void expectHeartbeatToBeSent() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .build();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // There should only be the heartbeat timer running.
        var expectedTimeout = SocketTime.zero().plus(options.heartbeatInterval());
        assertEquals(expectedTimeout, socketA.pollTimeout());
        socketA.advanceTime(expectedTimeout);
        var requestPacket = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(requestPacket, options);
        assertEquals(1, packet.chunks().size());
        assertInstanceOf(HeartbeatRequestChunk.class, packet.chunks().get(0));

        // Feed it to Sock-z and expect a HEARTBEAT_ACK that will be propagated back.
        socketZ.handleInput(requestPacket);
        var ackPacket = expectSentPacket(socketZ.pollEvent());
        var ackParsed = SctpPacket.fromBytes(ackPacket, options);
        assertEquals(1, ackParsed.chunks().size());
        assertInstanceOf(HeartbeatAckChunk.class, ackParsed.chunks().get(0));

        socketA.handleInput(ackPacket);
    }

    @Test
    void expectHeartbeatsNotSentWhenSendingData() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .build();

        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Verify that the heartbeat timer is restarted when sending any data.
        var originalHeartbeatTimeout = now.plus(options.heartbeatInterval());
        now = now.plus(Duration.ofSeconds(20));
        var restartedHeartbeatTimeout = now.plus(options.heartbeatInterval());

        socketA.advanceTime(now);
        socketZ.advanceTime(now);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertTrue(socketZ.nextMessage().isPresent());
        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // Verify that the heartbeat timer was restarted by the sent DATA.
        socketA.advanceTime(originalHeartbeatTimeout);
        expectNoEvent(socketA.pollEvent());

        socketA.advanceTime(restartedHeartbeatTimeout);
        var requestPacket = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(requestPacket, options);
        assertEquals(1, packet.chunks().size());
        assertInstanceOf(HeartbeatRequestChunk.class, packet.chunks().get(0));
    }

    @Test
    void closeConnectionAfterFirstLostHeartbeat() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .maxRetransmissions(0)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Dropping heartbeat
        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);
        var hbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, hbPacket.chunks().get(0));

        // Letting the heartbeat expire
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        var abortPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(AbortChunk.class, abortPacket.chunks().get(0));

        assertEquals(TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void closeConnectionIfHeartbeatAckIsInvalid() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .maxRetransmissions(0)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);
        var hbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, hbPacket.chunks().get(0));

        // An invalid HEARTBEAT ACK, with the wrong nonce.
        var invalidAckPacket = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatAckChunk(List.of(new HeartbeatInfoParameter(
                        new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF}))))
                .build();
        socketA.handleInput(invalidAckPacket);

        // Letting the heartbeat expire, as the invalid ack must not have stopped the timeout.
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        var abortPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(AbortChunk.class, abortPacket.chunks().get(0));

        assertEquals(TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void closeConnectionAfterSecondLostHeartbeat() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .maxRetransmissions(1)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Dropping heartbeat
        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);
        var hbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, hbPacket.chunks().get(0));

        // Letting the heartbeat expire
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        // Dropping second heartbeat
        now = now.plus(options.heartbeatInterval()).minus(options.rtoInitial());
        socketA.advanceTime(now);
        var secondHbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, secondHbPacket.chunks().get(0));

        // Letting the heartbeat expire
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        var abortPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(AbortChunk.class, abortPacket.chunks().get(0));

        assertEquals(TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void closeConnectionAfterTooManyLostHeartbeats() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .maxRetransmissions(10)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Force-close socket Z so that it doesn't interfere from now on.
        socketZ.close();

        var timeToNextHeartbeat = options.heartbeatInterval();
        for (var i = 0; i < options.maxRetransmissions().getAsInt(); i++) {
            now = now.plus(timeToNextHeartbeat);
            socketA.advanceTime(now);

            // Dropping every heartbeat.
            var hbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
            assertInstanceOf(HeartbeatRequestChunk.class, hbPacket.chunks().get(0));

            // Letting the heartbeat expire
            now = now.plus(Duration.ofSeconds(1));
            socketA.advanceTime(now);

            timeToNextHeartbeat = options.heartbeatInterval().minus(Duration.ofSeconds(1));
        }

        // Letting HEARTBEAT interval timer expire, sending...
        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);

        // Last heartbeat
        var lastHbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, lastHbPacket.chunks().get(0));

        now = now.plus(Duration.ofSeconds(1));
        socketA.advanceTime(now);

        var abortPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(AbortChunk.class, abortPacket.chunks().get(0));

        assertEquals(TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
    }

    @Test
    void recoversAfterASuccessfulAck() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .maxRetransmissions(10)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Force-close socket Z so that it doesn't interfere from now on.
        socketZ.close();

        var timeToNextHeartbeat = options.heartbeatInterval();
        for (var i = 0; i < options.maxRetransmissions().getAsInt() - 1; i++) {
            now = now.plus(timeToNextHeartbeat);
            socketA.advanceTime(now);

            // Dropping every heartbeat.
            var hbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
            assertInstanceOf(HeartbeatRequestChunk.class, hbPacket.chunks().get(0));

            // Letting the heartbeat expire
            now = now.plus(Duration.ofSeconds(1));
            socketA.advanceTime(now);

            timeToNextHeartbeat = options.heartbeatInterval().minus(Duration.ofSeconds(1));
        }

        // Letting HEARTBEAT interval timer expire, sending...
        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);

        // Last heartbeat
        var lastHbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        var req = assertInstanceOf(HeartbeatRequestChunk.class, lastHbPacket.chunks().removeLast());

        // Ack the very last request.
        var ackPacket = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatAckChunk(req.parameters()))
                .build();
        socketA.handleInput(ackPacket);

        // Should suffice as exceeding RTO, which will not fire.
        now = now.plus(Duration.ofSeconds(1));
        socketA.advanceTime(now);
        expectNoEvent(socketA.pollEvent());

        // Verify that we get new heartbeats again.
        now = now.plus(timeToNextHeartbeat);
        socketA.advanceTime(now);

        var hbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, hbPacket.chunks().get(0));
    }

    @Test
    void errorCounterIsResetOnHeartbeatAck() throws Exception {
        var options = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofSeconds(30))
                .maxRetransmissions(1)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Drop first heartbeat.
        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);

        var firstHbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, firstHbPacket.chunks().get(0));

        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        // Ack second heartbeat. This will clear the TX error counter.
        now = now.plus(options.heartbeatInterval()).minus(options.rtoInitial());
        socketA.advanceTime(now);

        var secondHbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        var req = assertInstanceOf(HeartbeatRequestChunk.class,
                secondHbPacket.chunks().removeLast());
        socketA.handleInput(
                SctpPacket.builder(
                        socketA.verificationTag(),
                        options.localPort(),
                        options.remotePort(),
                        options.mtu())
                        .add(new HeartbeatAckChunk(req.parameters()))
                        .build());

        // Drop third heartbeat. As it's recovered on previous ack, this is okey.
        now = now.plus(options.heartbeatInterval());
        socketA.advanceTime(now);

        var thirdHbPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(HeartbeatRequestChunk.class, thirdHbPacket.chunks().get(0));

        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        // The socket should not abort.
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void bothSidesSendHeartbeats() throws PacketParseException {
        // On an idle connection, both sides send heartbeats, and both sides acks. Make them have
        // slightly different heartbeat intervals, to validate that sending an ack by Z doesn't
        // restart its heartbeat timer.
        var optionsA = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofMillis(1000))
                .build();
        var optionsZ = defaultOptions().toBuilder()
                .heartbeatInterval(Duration.ofMillis(1100))
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", optionsA);
        var socketZ = createSocket("Z", optionsZ);
        connectSockets(socketA, socketZ);

        now = now.plus(optionsA.heartbeatInterval());
        socketA.advanceTime(now);
        socketZ.advanceTime(now);
        var packet = expectSentPacket(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
        assertInstanceOf(HeartbeatRequestChunk.class,
                SctpPacket.fromBytes(packet, optionsA).chunks().getFirst());

        socketZ.handleInput(packet);
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        now = now.plus(optionsZ.heartbeatInterval().minus(optionsA.heartbeatInterval()));
        socketA.advanceTime(now);
        socketZ.advanceTime(now);
        packet = expectSentPacket(socketZ.pollEvent());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
        assertInstanceOf(HeartbeatRequestChunk.class,
                SctpPacket.fromBytes(packet, optionsA).chunks().getFirst());
    }
}
