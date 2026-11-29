// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatAckChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatRequestChunk;
import com.github.auties00.sctp.packet.parameter.HeartbeatInfoParameter;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownCompleteChunk;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnAborted;
import static com.github.auties00.sctp.support.EventAssertions.expectOnError;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-peer integration tests for the verification tag validation of received packets: the
 * standard tag rule and the ABORT, SHUTDOWN COMPLETE, SHUTDOWN ACK, COOKIE ECHO and INIT
 * exceptions of <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-8.5.1">RFC 9260,
 * section 8.5.1</a>.
 */
class VerificationTagValidationTest {
    private static int generateInvalidTag(int tag) {
        return tag == 1 ? 2 : tag ^ 1;
    }

    @Test
    void testVerifyVtagWithClosedState() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);

        // Closed State Validation (only INIT with tag 0 accepted).
        var packet = SctpPacket.builder(
                123,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(new byte[]{1, 2, 3, 4}))))
                .build();
        socketA.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketA.pollEvent()));

        packet = SctpPacket.builder(
                0,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(new byte[]{1, 2, 3, 4}))))
                .build();
        socketA.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketA.pollEvent()));
    }

    @Test
    void testVerifyVtagWithEstablishedState() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var myTag = socketA.verificationTag();
        // Correct tag:
        var packet = SctpPacket.builder(
                myTag,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(new byte[]{1, 2, 3, 4}))))
                .build();
        socketA.handleInput(packet);
        var response = expectSentPacket(socketA.pollEvent());
        var parsed = SctpPacket.fromBytes(response, options);
        assertInstanceOf(HeartbeatAckChunk.class, parsed.chunks().get(0));

        // Incorrect tag:
        packet = SctpPacket.builder(
                generateInvalidTag(myTag),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(new byte[]{1, 2, 3, 4}))))
                .build();
        socketA.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketA.pollEvent()));
    }

    @Test
    void testVerifyVtagWithAbortExceptions() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var myTag = socketA.verificationTag();
        var peerTag = socketZ.verificationTag();

        // Correct ABORT with T-bit = 0: MUST match own (local) verification tag.
        var packet = SctpPacket.builder(
                myTag,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new AbortChunk(false, List.of()))
                .build();
        socketA.handleInput(packet);
        assertEquals(ErrorKind.PEER_REPORTED, expectOnAborted(socketA.pollEvent()));

        // Incorrect ABORT with T-bit = 0.
        packet = SctpPacket.builder(
                generateInvalidTag(peerTag),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new AbortChunk(false, List.of()))
                .build();
        socketZ.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketZ.pollEvent()));
        assertEquals(SocketState.CONNECTED, socketZ.state());

        // Correct packet with T-bit = 1: MUST match peer's verification tag.
        packet = SctpPacket.builder(
                myTag,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new AbortChunk(true, List.of()))
                .build();
        socketZ.handleInput(packet);
        assertEquals(ErrorKind.PEER_REPORTED, expectOnAborted(socketZ.pollEvent()));

        // ABORT bundled as second chunk.
        var socketA2 = createSocket("A2", options);
        var socketZ2 = createSocket("Z2", options);
        connectSockets(socketA2, socketZ2);
        var myTag2 = socketA2.verificationTag();

        packet = SctpPacket.builder(
                myTag2,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(new byte[]{1, 2, 3, 4}))))
                .add(new AbortChunk(false, List.of()))
                .build();
        socketA2.handleInput(packet);
        assertInstanceOf(SocketEvent.SendPacket.class, socketA2.pollEvent().orElseThrow());
        assertEquals(ErrorKind.PEER_REPORTED, expectOnAborted(socketA2.pollEvent()));

        // ABORT with random tag and T-bit = 1 in CookieWait.
        var socketA3 = createSocket("A3", options);
        socketA3.connect(); // Transition to CookieWait
        expectSentPacket(socketA3.pollEvent());

        packet = SctpPacket.builder(
                999,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new AbortChunk(true, List.of()))
                .build();
        socketA3.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketA3.pollEvent()));
    }

    @Test
    void testVerifyVtagWithShutdownCompleteExceptions() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var myTag = socketA.verificationTag();
        // Correct SHUTDOWN COMPLETE with T-bit = 0: MUST match own (local) verification tag.
        var packet = SctpPacket.builder(
                myTag,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ShutdownCompleteChunk(false))
                .build();
        socketA.handleInput(packet);
        expectNoEvent(socketA.pollEvent());

        // Incorrect SHUTDOWN COMPLETE with T-bit = 0.
        packet = SctpPacket.builder(
                generateInvalidTag(myTag),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ShutdownCompleteChunk(false))
                .build();
        socketA.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketA.pollEvent()));

        // Correct SHUTDOWN COMPLETE with T-bit = 1: MUST match peer's verification tag.
        packet = SctpPacket.builder(
                myTag,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ShutdownCompleteChunk(true))
                .build();
        socketZ.handleInput(packet);
        expectNoEvent(socketZ.pollEvent());

        // Incorrect SHUTDOWN COMPLETE with T-bit = 1:
        packet = SctpPacket.builder(
                generateInvalidTag(myTag),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ShutdownCompleteChunk(true))
                .build();
        socketZ.handleInput(packet);
        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketZ.pollEvent()));
    }

    @Test
    void testVerifyVtagWithShutdownAckExceptions() throws Exception {
        var options = defaultOptions();
        var socket = createSocket("A", options);

        // Transition to CookieWait
        socket.connect();
        expectSentPacket(socket.pollEvent());

        // Receive an out-of-the-blue SHUTDOWN ACK.
        var packet = SctpPacket.builder(
                999,
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ShutdownAckChunk())
                .build();
        socket.handleInput(packet);

        // Expect a SHUTDOWN COMPLETE.
        var response = expectSentPacket(socket.pollEvent());
        var parsed = SctpPacket.fromBytes(response, options);
        var complete = assertInstanceOf(ShutdownCompleteChunk.class, parsed.chunks().get(0));
        assertTrue(complete.tagReflected());
    }
}
