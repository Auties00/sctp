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

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownChunk;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnAborted;
import static com.github.auties00.sctp.support.EventAssertions.expectOnClosed;
import static com.github.auties00.sctp.support.EventAssertions.expectOnConnected;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Two-peer integration tests for the graceful shutdown handshake (SHUTDOWN / SHUTDOWN_ACK /
 * SHUTDOWN_COMPLETE): its retry, timeout-abort and duplicate-request paths in every shutdown
 * state. Ported from {@code socket/socket_tests.rs}.
 */
class ShutdownTest {
    @Test
    void shuttingDownWhileEstablishingConnection() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();

        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> COOKIE_ECHO -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());
        // A /lost/ <- COOKIE_ACK <- Z
        expectSentPacket(socketZ.pollEvent());

        // As Socket A has received INIT_ACK, it has a TCB and is connected, while Socket Z needs to
        // receive COOKIE_ECHO to get there. Socket A still has timers running at this point.
        assertEquals(SocketState.CONNECTING, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        // Socket A is shutting down, which should make it stop those timers.
        socketA.shutdown();

        // A -> SHUTDOWN -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- SHUTDOWN_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> SHUTDOWN_COMPLETE -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        expectOnClosed(socketA.pollEvent());
        expectOnClosed(socketZ.pollEvent());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        assertEquals(SocketState.CLOSED, socketA.state());
        assertEquals(SocketState.CLOSED, socketZ.state());
    }

    @Test
    void shutdownConnection() {
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        socketA.shutdown();

        // A -> SHUTDOWN -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- SHUTDOWN_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> SHUTDOWN_COMPLETE -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        expectOnClosed(socketA.pollEvent());
        expectOnClosed(socketZ.pollEvent());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        assertEquals(SocketState.CLOSED, socketA.state());
        assertEquals(SocketState.CLOSED, socketZ.state());
    }

    @Test
    void shutdownTimerExpiresTooManyTimeClosesConnection() throws Exception {
        var now = SocketTime.zero();
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.shutdown();
        assertEquals(SocketState.SHUTTING_DOWN, socketA.state());

        // Drop first SHUTDOWN packet.
        // A -> SHUTDOWN -> /lost/ Z
        expectSentPacket(socketA.pollEvent());

        for (var i = 0; i < options.maxRetransmissions().orElseThrow(); i++) {
            // Dropping every shutdown chunk.
            now = now.plus(options.rtoInitial().multipliedBy(1 << i));
            socketA.advanceTime(now);

            var packetBytes = expectSentPacket(socketA.pollEvent());
            var packet = SctpPacket.fromBytes(packetBytes, options);
            assertInstanceOf(ShutdownChunk.class, packet.chunks().get(0));
            expectNoEvent(socketA.pollEvent());
        }

        // The last expiry, makes it abort the connection.
        now = now.plus(options.rtoInitial()
                .multipliedBy(1 << options.maxRetransmissions().orElseThrow()));
        socketA.advanceTime(now);

        assertEquals(SocketState.CLOSED, socketA.state());

        assertInstanceOf(AbortChunk.class,
                SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options)
                        .chunks()
                        .get(0));
        assertEquals(ErrorKind.TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void shutdownAckSentTimerExpiresResendsShutdownAck() throws Exception {
        var now = SocketTime.zero();
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketZ.shutdown();

        // Z -> SHUTDOWN -> A
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A -> SHUTDOWN_ACK -> /lost/ Z
        var packetBytes = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(ShutdownAckChunk.class, packet.chunks().get(0));

        assertEquals(SocketState.SHUTTING_DOWN, socketA.state());

        // Let the timer expire.
        var expectedTimeout = now.plus(options.rtoInitial());
        assertEquals(expectedTimeout, socketA.pollTimeout());
        socketA.advanceTime(expectedTimeout);

        // A should resend SHUTDOWN_ACK.
        packetBytes = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(ShutdownAckChunk.class, packet.chunks().get(0));
    }

    @Test
    void receiveShutdownInShutdownAckSentResendsShutdownAck() throws Exception {
        var now = SocketTime.zero();
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketZ.shutdown();

        // Z -> SHUTDOWN -> A
        var shutdownPacket = expectSentPacket(socketZ.pollEvent());
        socketA.handleInput(shutdownPacket);

        // A -> SHUTDOWN_ACK -> /lost/ Z
        var packetBytes = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(ShutdownAckChunk.class, packet.chunks().get(0));

        assertEquals(SocketState.SHUTTING_DOWN, socketA.state());

        // Z doesn't get SHUTDOWN_ACK, so its T2-shutdown timer expires.
        var expectedTimeout = now.plus(options.rtoInitial());
        assertEquals(expectedTimeout, socketZ.pollTimeout());
        socketZ.advanceTime(expectedTimeout);

        // Z retransmits SHUTDOWN.
        var resentShutdownPacket = expectSentPacket(socketZ.pollEvent());
        socketA.handleInput(resentShutdownPacket);

        // A immediately resends SHUTDOWN_ACK.
        packetBytes = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(ShutdownAckChunk.class, packet.chunks().get(0));
    }

    @Test
    void shutdownIgnoredInShutdownReceived() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketZ.shutdown();

        // Z -> SHUTDOWN -> A
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A produces SHUTDOWN ACK
        var packetBytes = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(ShutdownAckChunk.class, packet.chunks().get(0));

        assertEquals(SocketState.SHUTTING_DOWN, socketA.state());

        // Second shutdown while already shutting down, must be ignored.
        socketA.shutdown();
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void shutdownIgnoredInShutdownPending() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Send a message that will remain outstanding (unacknowledged) which
        // transitions the socket to SHUTDOWN-PENDING instead of SHUTDOWN-SENT.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());
        socketA.shutdown();

        var packet = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertInstanceOf(DataChunk.class, packet.chunks().get(0));

        assertEquals(SocketState.SHUTTING_DOWN, socketA.state());

        // Second shutdown while already shutting down, must be ignored.
        socketA.shutdown();
        expectNoEvent(socketA.pollEvent());
    }
}
