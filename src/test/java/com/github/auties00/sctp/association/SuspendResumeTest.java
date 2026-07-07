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
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectOnIncomingStreamReset;
import static com.github.auties00.sctp.support.EventAssertions.expectOnStreamsResetPerformed;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.handoverSocket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for suspend/resume, the point-in-time association state capture that a new
 * socket resumes from (called "handover" in upstream dcsctp and in the internal core, the
 * cross-implementation contract vocabulary): readiness, and preservation of message flow, stream
 * priorities and stream-reset sequence numbers across the transfer. Ported from
 * {@code socket/socket_tests.rs}.
 */
class SuspendResumeTest {
    @Test
    void isReadyForHandoverWhenEstablished() {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");

        // A closed socket is ready.
        assertTrue(socketA.handoverReadiness().isReady());

        socketA.connect();
        // A connecting socket is not ready.
        assertFalse(socketA.handoverReadiness().isReady());

        exchangePackets(socketA, socketZ);

        assertTrue(socketA.state() == SocketState.CONNECTED);

        // An established socket is ready.
        assertTrue(socketA.handoverReadiness().isReady());
    }

    @Test
    void sendMessagesAfterHandover() throws Exception {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);

        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[100])), s);

        // Send message before handover to move socket to a not initial state
        exchangePackets(socketA, socketZ);

        var newSocketZ = createSocket("Z2");
        handoverSocket(socketZ, newSocketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);

        exchangePackets(socketA, newSocketZ);
        var msg = newSocketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), msg.streamId());
        msg = newSocketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(2), msg.streamId());
        msg = newSocketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), msg.streamId());
        assertTrue(newSocketZ.nextMessage().isEmpty());
    }

    @Test
    void willHandoverPriority() throws SendException {
        // This is an issue found by fuzzing, and doesn't really make sense in WebRTC data channels
        // as a SCTP connection is never ever closed and then reconnected. SCTP connections are
        // closed when the peer connection is deleted, and then it doesn't do more with SCTP.
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        socketA.setStreamPriority(new StreamId(1), 43);
        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[100])), s);
        socketA.setStreamPriority(new StreamId(2), 34);

        exchangePackets(socketA, socketZ);

        var newSocketA = createSocket("A2", defaultOptions());
        handoverSocket(socketA, newSocketA);

        assertEquals(43, newSocketA.streamPriority(new StreamId(1)));
        assertEquals(34, newSocketA.streamPriority(new StreamId(2)));
    }

    @Test
    void handoverPreservesStreamResetState() throws ResetStreamsException {
        var options = defaultOptions();
        var socketA1 = createSocket("A1", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA1, socketZ);

        // 1. Z resets stream 1. A1 processes it.
        socketZ.resetStreams(List.of(new StreamId(1)));
        // Z -> RECONFIG -> A1
        socketA1.handleInput(expectSentPacket(socketZ.pollEvent()));
        var streams = expectOnIncomingStreamReset(socketA1.pollEvent());
        assertEquals(List.of(new StreamId(1)), streams);
        // Z <- RECONFIG (Response) <- A1
        socketZ.handleInput(expectSentPacket(socketA1.pollEvent()));
        streams = expectOnStreamsResetPerformed(socketZ.pollEvent());
        assertEquals(List.of(new StreamId(1)), streams);

        // 2. A1 resets stream 1. Z processes it.
        socketA1.resetStreams(List.of(new StreamId(1)));
        // A1 -> RECONFIG -> Z
        socketZ.handleInput(expectSentPacket(socketA1.pollEvent()));
        streams = expectOnIncomingStreamReset(socketZ.pollEvent());
        assertEquals(List.of(new StreamId(1)), streams);
        // A1 <- RECONFIG (Response) <- Z
        socketA1.handleInput(expectSentPacket(socketZ.pollEvent()));
        streams = expectOnStreamsResetPerformed(socketA1.pollEvent());
        assertEquals(List.of(new StreamId(1)), streams);

        // Handover A1 -> A2
        var socketA2 = createSocket("A2", options);
        handoverSocket(socketA1, socketA2);

        // 3. Verify A2 has correct next outgoing sequence number.
        // A2 resets stream 2.
        // If A2 lost state, it would reuse the old sequence number, which Z would treat as a
        // retransmission (and thus NOT trigger on_incoming_stream_reset).
        socketA2.resetStreams(List.of(new StreamId(2)));
        // A2 -> RECONFIG -> Z
        socketZ.handleInput(expectSentPacket(socketA2.pollEvent()));
        streams = expectOnIncomingStreamReset(socketZ.pollEvent());
        assertEquals(List.of(new StreamId(2)), streams);
        // A2 <- RECONFIG (Response) <- Z
        socketA2.handleInput(expectSentPacket(socketZ.pollEvent()));
        streams = expectOnStreamsResetPerformed(socketA2.pollEvent());
        assertEquals(List.of(new StreamId(2)), streams);

        // 4. Verify A2 has correct last processed sequence number.
        // Z resets stream 2.
        // If A2 lost state, it would see a gap in sequence numbers (expecting initial, getting
        // initial+1), and would return an error.
        socketZ.resetStreams(List.of(new StreamId(2)));
        // Z -> RECONFIG -> A2
        socketA2.handleInput(expectSentPacket(socketZ.pollEvent()));
        streams = expectOnIncomingStreamReset(socketA2.pollEvent());
        assertEquals(List.of(new StreamId(2)), streams);
        // Z <- RECONFIG (Response) <- A2
        socketZ.handleInput(expectSentPacket(socketA2.pollEvent()));
        streams = expectOnStreamsResetPerformed(socketZ.pollEvent());
        assertEquals(List.of(new StreamId(2)), streams);
    }
}
