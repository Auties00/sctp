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
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.cause.ProtocolViolationErrorCause;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.StreamId;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectOnAborted;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * A peer that sends a chunk the negotiated capabilities do not allow (DATA or I-DATA, FORWARD-TSN
 * or I-FORWARD-TSN, not matching message interleaving, or FORWARD-TSN without partial
 * reliability) gets its association aborted with a Protocol Violation. Ported from {@code socket/socket_tests.rs}.
 */
class NegotiatedChunkTypesTest {
    private static DataFragment fragment() {
        return new DataFragment(StreamKey.ordered(new StreamId(1)), new StreamSequenceNumber(0),
                new MessageId(0), new FragmentSequenceNumber(0), new PayloadProtocolId(53),
                "hello".getBytes(StandardCharsets.US_ASCII), true, true);
    }

    private static void sendChunk(Socket socket, SctpOptions options, Chunk chunk) {
        var packet = SctpPacket.builder(
                socket.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(chunk)
                .build();
        socket.handleInput(packet);
    }

    private static void assertAbortedWithProtocolViolation(Socket socket, SctpOptions options) throws Exception {
        var abortPacket = expectSentPacket(socket.pollEvent());
        var abort = assertInstanceOf(AbortChunk.class, SctpPacket.fromBytes(abortPacket, options).chunks().getFirst());
        assertInstanceOf(ProtocolViolationErrorCause.class, abort.errorCauses().getFirst());
        assertEquals(ErrorKind.PROTOCOL_VIOLATION, expectOnAborted(socket.pollEvent()));
    }

    private static Socket connected(SctpOptions options) {
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        return socketA;
    }

    @Test
    void messageInterleavingDisabledRejectsIData() throws Exception {
        var options = defaultOptions();
        var socketA = connected(options);

        sendChunk(socketA, options, new IDataChunk(new TransmissionSequenceNumber(10), fragment()));

        assertAbortedWithProtocolViolation(socketA, options);
    }

    @Test
    void messageInterleavingDisabledRejectsIForwardTsn() throws Exception {
        var options = defaultOptions();
        var socketA = connected(options);

        sendChunk(socketA, options, new IForwardTsnChunk(new TransmissionSequenceNumber(10), List.of()));

        assertAbortedWithProtocolViolation(socketA, options);
    }

    @Test
    void messageInterleavingEnabledRejectsData() throws Exception {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(true).build();
        var socketA = connected(options);

        sendChunk(socketA, options, new DataChunk(new TransmissionSequenceNumber(10), fragment()));

        assertAbortedWithProtocolViolation(socketA, options);
    }

    @Test
    void messageInterleavingEnabledRejectsForwardTsn() throws Exception {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(true).build();
        var socketA = connected(options);

        sendChunk(socketA, options, new ForwardTsnChunk(new TransmissionSequenceNumber(10), List.of()));

        assertAbortedWithProtocolViolation(socketA, options);
    }

    @Test
    void handleForwardTsnWithoutPartialReliabilityAborts() throws Exception {
        var optionsA = defaultOptions().toBuilder().enablePartialReliability(false).build();
        var socketA = createSocket("A", optionsA);
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        sendChunk(socketA, optionsA, new ForwardTsnChunk(new TransmissionSequenceNumber(10), List.of()));

        assertAbortedWithProtocolViolation(socketA, optionsA);
    }

    @Test
    void handleIForwardTsnWithoutPartialReliabilityAborts() throws Exception {
        var optionsA = defaultOptions().toBuilder()
                .enablePartialReliability(false)
                .enableMessageInterleaving(true)
                .build();
        var socketA = createSocket("A", optionsA);
        var socketZ = createSocket("Z", defaultOptions().toBuilder().enableMessageInterleaving(true).build());
        connectSockets(socketA, socketZ);

        sendChunk(socketA, optionsA, new IForwardTsnChunk(new TransmissionSequenceNumber(10), List.of()));

        assertAbortedWithProtocolViolation(socketA, optionsA);
    }
}
