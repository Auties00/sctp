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
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.cause.ErrorCause;
import com.github.auties00.sctp.packet.cause.UnrecognizedChunkErrorCause;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ErrorChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import com.github.auties00.sctp.packet.chunk.UnknownChunk;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnError;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-peer integration tests for established-association data transfer: single and batched message
 * delivery, max-burst pacing, delayed-SACK behavior, and the handling of unknown or ERROR chunks
 * received from the peer. Ported from {@code socket/socket_tests.rs}.
 */
class DataTransferTest {
    private static byte[] bytes(String payload) {
        return payload.getBytes(StandardCharsets.US_ASCII);
    }

    @Test
    void sendManyApiMethod() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        connectSockets(socketA, socketZ);

        var messages = List.of(
                new Message(new StreamId(1), new PayloadProtocolId(1), ByteBuffer.wrap(bytes("hello"))),
                new Message(new StreamId(2), new PayloadProtocolId(2), ByteBuffer.wrap(bytes("world"))));
        socketA.sendMany(messages, SendOptions.defaults());

        exchangePackets(socketA, socketZ);

        var msg1 = socketZ.nextMessage().orElseThrow();
        assertArrayEquals(bytes("hello"), toArray(msg1.payload()));
        assertEquals(new StreamId(1), msg1.streamId());

        var msg2 = socketZ.nextMessage().orElseThrow();
        assertArrayEquals(bytes("world"), toArray(msg2.payload()));
        assertEquals(new StreamId(2), msg2.streamId());
    }

    @Test
    void sendMessageAfterEstablished() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketZ.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());
        // A <- DATA <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        var msg = socketA.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), msg.streamId());
        assertArrayEquals(new byte[]{1, 2}, toArray(msg.payload()));

        // A -> SACK -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void receivingUnknownChunkRespondsWithError() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var packet = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new UnknownChunk(0x49, 0, new byte[0]))
                .build();
        socketA.handleInput(packet);

        assertEquals(ErrorKind.PARSE_FAILED, expectOnError(socketA.pollEvent()));
    }

    @Test
    void receivingErrorChunkReportsAsCallback() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var packet = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ErrorChunk(List.<ErrorCause>of(
                        new UnrecognizedChunkErrorCause(new byte[]{1, 2, 3, 4}))))
                .build();
        socketA.handleInput(packet);

        assertEquals(ErrorKind.PEER_REPORTED, expectOnError(socketA.pollEvent()));
    }

    @Test
    void sendManyMessages() throws SendException {
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        final var iterations = 100;
        for (var i = 0; i < iterations; i++) {
            socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                    SendOptions.defaults());
        }

        exchangePackets(socketA, socketZ);

        assertEquals(iterations, socketZ.messagesReadyCount());
    }

    @Test
    void doesntSendMoreThanMaxBurstPackets() throws Exception {
        var options = defaultOptions().toBuilder()
                .maxBurst(3)
                .cwndMtusInitial(500)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() * 10])),
                SendOptions.defaults());

        expectSentPacket(socketA.pollEvent()); // (lost)
        expectSentPacket(socketA.pollEvent()); // (lost)
        expectSentPacket(socketA.pollEvent()); // (lost)
        // A fourth packet should not be attempted to be sent, until an ack is received.
        expectNoEvent(socketA.pollEvent());

        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(53), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void advanceTimeDoesNotTriggerSpuriousAck() throws SendException, PacketParseException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        connectSockets(socketA, socketZ);

        // Send a message from A to Z. This will be the first packet, which will trigger an
        // immediate SACK.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(1),
                ByteBuffer.wrap("hello".getBytes(StandardCharsets.UTF_8))), SendOptions.defaults());

        var packet = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(packet);

        packet = expectSentPacket(socketZ.pollEvent());
        var parsed = SctpPacket.fromBytes(packet, options);
        assertTrue(parsed.chunks().stream().anyMatch(c -> c instanceof SackChunk));

        // Send a second message from A to Z. This will be the second packet, which should trigger
        // a delayed SACK.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(1),
                ByteBuffer.wrap("hello".getBytes(StandardCharsets.UTF_8))), SendOptions.defaults());
        packet = expectSentPacket(socketA.pollEvent());

        socketZ.handleInput(packet);
        expectNoEvent(socketZ.pollEvent());

        var nextTimeout = socketZ.pollTimeout();
        assertEquals(SocketTime.zero().plus(options.delayedAckMaxTimeout()), nextTimeout);

        // Advancing time by a small amount should NOT trigger it to send.
        socketZ.advanceTime(SocketTime.zero().plus(Duration.ofMillis(1)));
        expectNoEvent(socketZ.pollEvent());

        // Advancing time by the SACK timeout should however trigger it to send.
        socketZ.advanceTime(nextTimeout);
        packet = expectSentPacket(socketZ.pollEvent());
        parsed = SctpPacket.fromBytes(packet, options);
        assertTrue(parsed.chunks().stream().anyMatch(c -> c instanceof SackChunk));
    }

    @Test
    void handleForwardTsnRejectsInvalidTsn() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Z sends a message to A; the legitimate DATA chunk is captured.
        socketZ.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(bytes("hello"))),
                SendOptions.defaults());
        var packetBytes = expectSentPacket(socketZ.pollEvent());
        var packet = SctpPacket.fromBytes(packetBytes, options);
        var validTsn = ((DataChunk) packet.chunks().getFirst()).tsn();

        // A forged FORWARD-TSN with a TSN far outside the outstanding window.
        var invalidTsn = validTsn.plus(200_000);
        var forwardTsnPacket = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new ForwardTsnChunk(invalidTsn, List.of()))
                .build();
        socketA.handleInput(forwardTsnPacket);

        // Had the forged FORWARD-TSN moved the cumulative ack, the legitimate DATA chunk would be
        // dropped as a duplicate.
        socketA.handleInput(packetBytes);
        var message = socketA.nextMessage().orElseThrow();
        assertArrayEquals(bytes("hello"), toArray(message.payload()));
    }

    @Test
    void sendsImmediateSackWhenIBitIsSet() throws SendException, PacketParseException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // First DATA chunk triggers an immediate SACK.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(bytes("hello"))),
                SendOptions.defaults());
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        var sack1 = expectSentPacket(socketZ.pollEvent());
        assertInstanceOf(SackChunk.class, SctpPacket.fromBytes(sack1, options).chunks().getFirst());
        socketA.handleInput(sack1);

        // Second DATA chunk would normally delay the SACK, but setting the I bit triggers an
        // immediate SACK.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(bytes("world"))),
                SendOptions.defaults());
        var packet2 = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        var dataChunk = assertInstanceOf(DataChunk.class, packet2.chunks().getFirst());
        assertFalse(dataChunk.immediateAck());

        var packet2WithIBit = SctpPacket.builder(
                        socketZ.verificationTag(), options.localPort(), options.remotePort(), options.mtu())
                .add(new DataChunk(dataChunk.tsn(), dataChunk.data(), true))
                .build();

        socketZ.handleInput(packet2WithIBit);
        var sack2 = expectSentPacket(socketZ.pollEvent());
        assertInstanceOf(SackChunk.class, SctpPacket.fromBytes(sack2, options).chunks().getFirst());
        assertEquals(SocketTime.infiniteFuture(), socketZ.pollTimeout());
    }

    @Test
    void lowCongestionWindowSetsIsackBit() throws SendException, PacketParseException {
        // This test verifies the option `immediateSackUnderCwndMtus`.
        var options = defaultOptions().toBuilder()
                .cwndMtusInitial(4)
                .immediateSackUnderCwndMtus(2)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        assertEquals((long) options.cwndMtusInitial() * options.mtu(),
                socketA.metrics().orElseThrow().congestionWindowBytes());

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[1])),
                SendOptions.defaults());

        // Drop the first packet, and let T3-rtx fire, which lowers cwnd.
        var packet1 = onlyDataChunk(expectSentPacket(socketA.pollEvent()), options);
        assertEquals(StreamKey.ordered(new StreamId(1)), packet1.data().streamKey());
        assertFalse(packet1.immediateAck());

        var now = SocketTime.zero().plus(options.rtoInitial());
        socketA.advanceTime(now);
        socketZ.advanceTime(now);
        assertEquals(options.mtu(), socketA.metrics().orElseThrow().congestionWindowBytes());

        // Observe that the retransmission will have the I-SACK bit set.
        var packet2 = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(packet2);
        var chunk2 = onlyDataChunk(packet2, options);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk2.data().streamKey());
        assertTrue(chunk2.immediateAck());

        // The receiver immediately SACKS. It would even without this bit set.
        var packet3 = expectSentPacket(socketZ.pollEvent());
        socketA.handleInput(packet3);
        var chunks3 = SctpPacket.fromBytes(packet3, options).chunks();
        assertEquals(1, chunks3.size());
        assertInstanceOf(SackChunk.class, chunks3.getFirst());

        // Next sent chunk will also have the I-SACK bit set, as cwnd is low.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53),
                ByteBuffer.wrap(new byte[20 * options.mtu()])), SendOptions.defaults());
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[1])),
                SendOptions.defaults());

        var packet4 = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(packet4);
        var chunk4 = onlyDataChunk(packet4, options);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk4.data().streamKey());
        assertTrue(chunk4.immediateAck());

        // The receiver would normally delay this SACK, but now it's sent directly.
        var packet5 = expectSentPacket(socketZ.pollEvent());
        socketA.handleInput(packet5);
        var chunks5 = SctpPacket.fromBytes(packet5, options).chunks();
        assertEquals(1, chunks5.size());
        assertInstanceOf(SackChunk.class, chunks5.getFirst());

        // Transfer the rest of the message.
        exchangePackets(socketA, socketZ);

        // This will grow the cwnd, as the message was large.
        assertTrue(socketA.metrics().orElseThrow().congestionWindowBytes()
                > (long) options.immediateSackUnderCwndMtus() * options.mtu());

        // Future chunks will then not have the I-SACK bit set.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[1])),
                SendOptions.defaults());
        var chunk6 = onlyDataChunk(expectSentPacket(socketA.pollEvent()), options);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk6.data().streamKey());
        assertFalse(chunk6.immediateAck());
    }

    private static DataChunk onlyDataChunk(byte[] packet, SctpOptions options) throws PacketParseException {
        var chunks = SctpPacket.fromBytes(packet, options).chunks();
        assertEquals(1, chunks.size());
        return assertInstanceOf(DataChunk.class, chunks.getFirst());
    }
}
