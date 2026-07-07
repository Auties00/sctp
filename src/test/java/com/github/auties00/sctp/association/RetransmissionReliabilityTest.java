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
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnAborted;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-peer integration tests for retransmission and reliability: T3-RTX driven resends, limited
 * retransmissions with FORWARD-TSN abandonment, error-counter recovery on data acks, and aborts
 * after too many failed retransmissions. Ported from {@code socket/socket_tests.rs}.
 */
class RetransmissionReliabilityTest {
    @Test
    void timeoutResendsPacket() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketZ.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());
        // A /lost/ <- DATA <- Z
        expectSentPacket(socketZ.pollEvent());
        var expectedTimeout = SocketTime.zero().plus(options.rtoInitial());
        assertEquals(expectedTimeout, socketZ.pollTimeout());
        socketZ.advanceTime(expectedTimeout);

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
    void sendALotOfBytesMissedSecondPacket() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var payload = new byte[20 * options.mtu()];

        socketZ.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())),
                SendOptions.defaults());

        // A <- DATA <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A /lost/ <- DATA <- Z
        expectSentPacket(socketZ.pollEvent());

        exchangePackets(socketA, socketZ);

        var message = socketA.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), message.streamId());
        assertArrayEquals(payload, toArray(message.payload()));
        assertTrue(socketA.nextMessage().isEmpty());
    }

    @Test
    void sendMessageWithLimitedRtx() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        var s = SendOptions.builder().maxRetransmissions(0).build();
        var data = new byte[options.mtu() - 100];
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(data.clone())), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(52), ByteBuffer.wrap(data.clone())), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(data.clone())), s);

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertEquals(new PayloadProtocolId(51), socketZ.nextMessage().orElseThrow().payloadProtocol());

        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A -> DATA -> /lost/ Z
        expectSentPacket(socketA.pollEvent());
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        // A <- SACK <- Z (packet loss detected).
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        // Now the missing data chunk will be marked as nacked, but it might still be in-flight and
        // the reported gap could be due to out-of-order delivery. So the RetransmissionQueue will
        // not mark it as "to be retransmitted" until after the t3-rtx timer has expired.
        var now = socketA.pollTimeout();
        socketA.advanceTime(now);
        socketZ.advanceTime(now);

        // The chunk will be marked as retransmitted, and then as abandoned, which will trigger a
        // FORWARD-TSN to be sent.

        // A -> FORWARD-TSN -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertEquals(new PayloadProtocolId(53), socketZ.nextMessage().orElseThrow().payloadProtocol());

        // Delayed SACK
        now = socketZ.pollTimeout();
        socketZ.advanceTime(now);

        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void closeConnectionAfterFirstFailedTransmission() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .maxRetransmissions(0)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                SendOptions.defaults());

        // Dropping first transmission.
        var raw = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        // Letting it expire.
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        raw = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(AbortChunk.class, packet.chunks().getFirst());

        assertEquals(ErrorKind.TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void closeConnectionAfterOneFailedRetransmission() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .maxRetransmissions(1)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                SendOptions.defaults());
        // Dropping first transmission.
        var raw = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        // Dropping the one allowed re-transmission.
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        raw = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        now = now.plus(options.rtoInitial().multipliedBy(2));
        socketA.advanceTime(now);

        raw = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(AbortChunk.class, packet.chunks().getFirst());

        assertEquals(ErrorKind.TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void errorCounterIsResetOnDataAck() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .maxRetransmissions(1)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                SendOptions.defaults());
        // Dropping first transmission.
        var raw = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        // Acking the retransmission
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        raw = expectSentPacket(socketA.pollEvent());
        assertInstanceOf(DataChunk.class, SctpPacket.fromBytes(raw, options).chunks().getFirst());
        socketZ.handleInput(raw);
        assertTrue(socketZ.nextMessage().isPresent());

        raw = expectSentPacket(socketZ.pollEvent());
        assertInstanceOf(SackChunk.class, SctpPacket.fromBytes(raw, options).chunks().getFirst());
        socketA.handleInput(raw);

        // Send another message
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                SendOptions.defaults());

        // Dropping first transmission of second message. The TX error counter recovered before.
        raw = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);

        // The socket should not abort, but retransmit the packet.
        raw = expectSentPacket(socketA.pollEvent());
        assertInstanceOf(DataChunk.class, SctpPacket.fromBytes(raw, options).chunks().getFirst());
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void closeConnectionAfterTooManyRetransmissions() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .maxRetransmissions(10)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                SendOptions.defaults());
        // Dropping first transmission.
        var raw = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        for (var i = 0; i < options.maxRetransmissions().getAsInt(); i++) {
            // Dropping every re-transmission.
            now = now.plus(options.rtoInitial().multipliedBy(1L << i));
            socketA.advanceTime(now);

            raw = expectSentPacket(socketA.pollEvent());
            packet = SctpPacket.fromBytes(raw, options);
            assertInstanceOf(DataChunk.class, packet.chunks().getFirst());
        }

        // The last retransmission times out as well.
        // "Waiting for last retransmission to time out"
        now = now.plus(options.rtoInitial()
                .multipliedBy(1L << options.maxRetransmissions().getAsInt()));
        socketA.advanceTime(now);
        // "Done"

        raw = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(AbortChunk.class, packet.chunks().getFirst());

        assertEquals(ErrorKind.TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void recoverOnLastRetransmission() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .maxRetransmissions(10)
                .build();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])),
                SendOptions.defaults());
        // Dropping first transmission.
        var raw = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(raw, options);
        assertInstanceOf(DataChunk.class, packet.chunks().getFirst());

        for (var i = 0; i < options.maxRetransmissions().getAsInt() - 1; i++) {
            // Dropping every re-transmission.
            now = now.plus(options.rtoInitial().multipliedBy(1L << i));
            socketA.advanceTime(now);

            raw = expectSentPacket(socketA.pollEvent());
            packet = SctpPacket.fromBytes(raw, options);
            assertInstanceOf(DataChunk.class, packet.chunks().getFirst());
        }

        // The last retransmission is actually received and acked.
        now = now.plus(options.rtoInitial()
                .multipliedBy(1L << (options.maxRetransmissions().getAsInt() - 1)));
        socketA.advanceTime(now);

        exchangePackets(socketA, socketZ);
        var message = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), message.streamId());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void sendManyFragmentedMessagesWithLimitedRtx() throws SendException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var s = SendOptions.builder()
                .unordered(true)
                .maxRetransmissions(0)
                .build();
        var p = new byte[2 * options.mtu() - 100 /* margin */];
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(p.clone())), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(52), ByteBuffer.wrap(p.clone())), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(p.clone())), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(54), ByteBuffer.wrap(p.clone())), s);

        // A -> DATA (msg 1, fragment 1) -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA (msg 1, fragment 2) /lost/ -> Z
        expectSentPacket(socketA.pollEvent());
        // A -> DATA (msg 2, fragment 1) -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA (msg 2, fragment 2) /lost/ -> Z
        expectSentPacket(socketA.pollEvent());
        // A -> DATA (msg 3, fragment 1) -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA (msg 3, fragment 2) /lost/ -> Z
        expectSentPacket(socketA.pollEvent());
        // A -> DATA (msg 4, fragment 1) -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA (msg 4, fragment 2) -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(54), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void canLoseFirstOrderedMessage() throws SendException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var sendOptions = SendOptions.builder()
                .unordered(false)
                .maxRetransmissions(0)
                .build();

        // Send a first message (SID=1, SSN=0)
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                sendOptions);

        // First DATA is lost, and retransmission timer will delete it.
        // A -> DATA -> /lost/ Z
        expectSentPacket(socketA.pollEvent());
        exchangePackets(socketA, socketZ);

        // Send a second message (SID=0, SSN=1).
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(52), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                sendOptions);

        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(52), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }
}
