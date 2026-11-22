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
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.AddOutgoingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import com.github.auties00.sctp.SocketState;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnIncomingStreamReset;
import static com.github.auties00.sctp.support.EventAssertions.expectOnStreamsResetPerformed;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.unorderedEq;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-peer integration tests for RE-CONFIG stream resetting: request/response round-trips, SSN
 * restart at zero, deferred and queued reset requests, pause/resume of the sender, and interaction
 * with FORWARD-TSN. Ported from {@code socket/socket_tests.rs}.
 */
class StreamResetIntegrationTest {
    @Test
    void resetStream() throws Exception {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertTrue(socketZ.nextMessage().isPresent());
        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // Reset the outgoing stream. This will directly send a RE-CONFIG.
        socketA.resetStreams(List.of(new StreamId(1)));

        // Receiving the packet will trigger an event, indicating that A has reset its stream. It
        // will also send a RE-CONFIG with a response.
        expectNoEvent(socketZ.pollEvent());
        // A -> RECONFIG -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        var incomingStreams = expectOnIncomingStreamReset(socketZ.pollEvent());
        assertEquals(List.of(new StreamId(1)), incomingStreams);

        // Receiving a response will trigger a callback. Streams are now reset.
        expectNoEvent(socketA.pollEvent());
        // A <- RECONFIG <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        var performedStreams = expectOnStreamsResetPerformed(socketA.pollEvent());
        assertEquals(List.of(new StreamId(1)), performedStreams);
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void sendResetStreamWhenStreamsReady() throws Exception {
        var options = defaultOptions().toBuilder()
                .cwndMtusInitial(1)
                .build();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var ordered = SendOptions.builder().unordered(false).build();

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[3000])), ordered);

        socketA.resetStreams(List.of(new StreamId(1)));

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])), ordered);

        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(51), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(53), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void resetStreamWillMakeChunksStartAtZeroSsn() throws Exception {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.defaults());
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.defaults());
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- SACK <- Z
        assertTrue(socketZ.nextMessage().isPresent());
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        assertTrue(socketZ.nextMessage().isPresent());

        // Reset the outgoing stream. This will directly send a RE-CONFIG.
        socketA.resetStreams(List.of(new StreamId(1)));

        // TODO: Verify SSNs. Right now verified in Wireshark.
        // A -> RECONFIG -> Z
        var packet = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(packet);
        expectOnIncomingStreamReset(socketZ.pollEvent());
        // A <- RECONFIG + SACK (Bundled) <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnStreamsResetPerformed(socketA.pollEvent());

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.defaults());
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.defaults());

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        assertEquals(2, socketZ.messagesReadyCount());

        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void resetStreamWillOnlyResetTheRequestedStreams() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Send two ordered messages on SID 1
        var s = SendOptions.defaults();
        var payload = new byte[options.mtu() - 100];
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())), s);

        exchangePackets(socketA, socketZ);

        // Do the same, for SID 3
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())), s);
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())), s);

        exchangePackets(socketA, socketZ);

        // Reset SID 3. This will directly send a RE-CONFIG.
        socketA.resetStreams(List.of(new StreamId(3)));

        // RE-CONFIG, req, RE-CONFIG resp
        exchangePackets(socketA, socketZ);

        // Send a message on SID 1 and 3: SID 1 should not be reset, but 3 should.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())), s);
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())), s);

        var firstPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertEquals(1, firstPacket.chunks().size());
        var firstChunk = assertInstanceOf(DataChunk.class, firstPacket.chunks().get(0));
        assertEquals(StreamKey.ordered(new StreamId(1)), firstChunk.data().streamKey());
        assertEquals(new StreamSequenceNumber(2), firstChunk.data().ssn());

        var secondPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        assertEquals(1, secondPacket.chunks().size());
        var secondChunk = assertInstanceOf(DataChunk.class, secondPacket.chunks().get(0));
        assertEquals(StreamKey.ordered(new StreamId(3)), secondChunk.data().streamKey());
        assertEquals(new StreamSequenceNumber(0), secondChunk.data().ssn());
    }

    @Test
    void closeTwoStreamsAtTheSameTime() throws SendException, ResetStreamsException {
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);

        var result = exchangePackets(socketA, socketZ);
        expectNoEvent(result.pollEventA());

        socketA.resetStreams(List.of(new StreamId(1)));
        socketA.resetStreams(List.of(new StreamId(2)));

        result = exchangePackets(socketA, socketZ);
        assertEquals(List.of(new StreamId(1)), expectOnIncomingStreamReset(result.pollEventZ()));
        assertEquals(List.of(new StreamId(2)), expectOnIncomingStreamReset(result.pollEventZ()));
        assertEquals(List.of(new StreamId(1)), expectOnStreamsResetPerformed(result.pollEventA()));
        assertEquals(List.of(new StreamId(2)), expectOnStreamsResetPerformed(result.pollEventA()));
        expectNoEvent(result.pollEventA());
        expectNoEvent(result.pollEventZ());
    }

    @Test
    void closeThreeStreamsAtTheSameTime() throws SendException, ResetStreamsException {
        // Similar to `test_close_two_streams_at_the_same_time`, but ensuring that the two remaining
        // streams are reset at the same time in the second request.
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);

        var result = exchangePackets(socketA, socketZ);
        expectNoEvent(result.pollEventA());

        socketA.resetStreams(List.of(new StreamId(1)));
        socketA.resetStreams(List.of(new StreamId(2)));
        socketA.resetStreams(List.of(new StreamId(3)));

        result = exchangePackets(socketA, socketZ);
        assertEquals(List.of(new StreamId(1)), expectOnIncomingStreamReset(result.pollEventZ()));
        assertTrue(unorderedEq(
                expectOnIncomingStreamReset(result.pollEventZ()),
                List.of(new StreamId(2), new StreamId(3))));
        assertEquals(List.of(new StreamId(1)), expectOnStreamsResetPerformed(result.pollEventA()));
        assertTrue(unorderedEq(
                expectOnStreamsResetPerformed(result.pollEventA()),
                List.of(new StreamId(2), new StreamId(3))));
        expectNoEvent(result.pollEventA());
        expectNoEvent(result.pollEventZ());
    }

    @Test
    void closeStreamsWithPendingRequest() throws SendException, ResetStreamsException {
        // Checks that stream reset requests are properly paused when they can't be immediately
        // reset, i.e. when there is already an ongoing stream reset request (and there can only be
        // a single one in-flight).
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        var s = SendOptions.builder().unordered(false).build();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);

        var result = exchangePackets(socketA, socketZ);
        expectNoEvent(result.pollEventA());

        socketA.resetStreams(List.of(new StreamId(1)));
        socketA.resetStreams(List.of(new StreamId(2)));
        socketA.resetStreams(List.of(new StreamId(3)));

        exchangePackets(socketA, socketZ);
        // Drain any received messages.
        socketZ.nextMessage();
        socketZ.nextMessage();
        socketZ.nextMessage();

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2])), s);

        exchangePackets(socketA, socketZ);
        var msg = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), msg.streamId());
        msg = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(2), msg.streamId());
        msg = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(3), msg.streamId());
    }

    @Test
    void resetStreamsDeferred() throws SendException, ResetStreamsException, PacketParseException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Guaranteed to be fragmented into two fragments.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() + 100])),
                SendOptions.defaults());
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(54), ByteBuffer.wrap(new byte[100])),
                SendOptions.defaults());

        socketA.resetStreams(List.of(new StreamId(1)));

        var data1 = expectSentPacket(socketA.pollEvent());
        var data1Chunk = assertInstanceOf(DataChunk.class,
                SctpPacket.fromBytes(data1, options).chunks().getFirst());
        assertEquals(new StreamSequenceNumber(0), data1Chunk.data().ssn());
        var data2 = expectSentPacket(socketA.pollEvent());
        var data2Chunk = assertInstanceOf(DataChunk.class,
                SctpPacket.fromBytes(data2, options).chunks().getFirst());
        assertEquals(new StreamSequenceNumber(0), data2Chunk.data().ssn());
        var data3 = expectSentPacket(socketA.pollEvent());
        var data3Chunk = assertInstanceOf(DataChunk.class,
                SctpPacket.fromBytes(data3, options).chunks().getFirst());
        assertEquals(new StreamSequenceNumber(1), data3Chunk.data().ssn());
        var reconfig = expectSentPacket(socketA.pollEvent());
        assertInstanceOf(ReConfigChunk.class,
                SctpPacket.fromBytes(reconfig, options).chunks().getFirst());

        // Receive them slightly out of order to make stream resetting deferred.
        socketZ.handleInput(reconfig);
        // A <- RECONFIG RESPONSE(in progress) <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        socketZ.handleInput(data1);
        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        socketZ.handleInput(data2);
        assertEquals(new PayloadProtocolId(53), socketZ.nextMessage().orElseThrow().payloadProtocol());
        socketZ.handleInput(data3);
        assertEquals(new PayloadProtocolId(54), socketZ.nextMessage().orElseThrow().payloadProtocol());
        // A <- SACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // Z sent "in progress", which will make A buffer packets until it's sure that the
        // reconfiguration has been applied. A will retry. Wait for that.
        socketA.advanceTime(SocketTime.zero().plus(options.rtoInitial()));

        var packet = expectSentPacket(socketA.pollEvent());
        assertInstanceOf(ReConfigChunk.class,
                SctpPacket.fromBytes(packet, options).chunks().getFirst());
        socketZ.handleInput(packet);

        expectOnIncomingStreamReset(socketZ.pollEvent());

        packet = expectSentPacket(socketZ.pollEvent());
        assertInstanceOf(ReConfigChunk.class,
                SctpPacket.fromBytes(packet, options).chunks().getFirst());
        socketA.handleInput(packet);

        expectOnStreamsResetPerformed(socketA.pollEvent());

        // Send a new message after the stream has been reset.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(55), ByteBuffer.wrap(new byte[100])),
                SendOptions.defaults());
        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(55), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void resetStreamsWithPausedSenderResumesWhenPerformed()
            throws SendException, ResetStreamsException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Guaranteed to be fragmented into two fragments.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[options.mtu() + 10])),
                SendOptions.defaults());
        socketA.resetStreams(List.of(new StreamId(1)));

        // Will be queued, as the stream has an outstanding reset operation.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(52), ByteBuffer.wrap(new byte[10])),
                SendOptions.defaults());

        var events = exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(51), socketZ.nextMessage().orElseThrow().payloadProtocol());
        expectOnStreamsResetPerformed(events.pollEventA());
        expectOnIncomingStreamReset(events.pollEventZ());
        assertEquals(new PayloadProtocolId(52), socketZ.nextMessage().orElseThrow().payloadProtocol());
    }

    @Test
    void handlesForwardTsnOutOfOrderWithStreamResetting()
            throws SendException, ResetStreamsException, PacketParseException {
        var options = defaultOptions();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[10])),
                SendOptions.builder().maxRetransmissions(0).build());

        // Packet is lost.
        expectSentPacket(socketA.pollEvent());

        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);
        socketZ.advanceTime(now);

        var fwdTsnPacket = expectSentPacket(socketA.pollEvent());
        assertInstanceOf(ForwardTsnChunk.class,
                SctpPacket.fromBytes(fwdTsnPacket, options).chunks().getFirst());

        // Reset stream 1
        socketA.resetStreams(List.of(new StreamId(1)));
        var reconfigPacket = expectSentPacket(socketA.pollEvent());
        assertInstanceOf(ReConfigChunk.class,
                SctpPacket.fromBytes(reconfigPacket, options).chunks().getFirst());

        // These two packets are received in the wrong order.
        socketZ.handleInput(reconfigPacket);
        socketZ.handleInput(fwdTsnPacket);
        exchangePackets(socketA, socketZ);

        // Send two more messages.
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(52), ByteBuffer.wrap(new byte[10])),
                SendOptions.defaults());
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[10])),
                SendOptions.defaults());

        var dataPacket = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(dataPacket);
        var chunk = assertInstanceOf(DataChunk.class,
                SctpPacket.fromBytes(dataPacket, options).chunks().getFirst());
        assertEquals(new StreamSequenceNumber(0), chunk.data().ssn());
        assertEquals(new PayloadProtocolId(52), chunk.data().ppid());

        dataPacket = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(dataPacket);
        chunk = assertInstanceOf(DataChunk.class,
                SctpPacket.fromBytes(dataPacket, options).chunks().getFirst());
        assertEquals(new StreamSequenceNumber(1), chunk.data().ssn());
        assertEquals(new PayloadProtocolId(53), chunk.data().ppid());

        exchangePackets(socketA, socketZ);

        assertEquals(2, socketZ.messagesReadyCount());
        assertEquals(new PayloadProtocolId(52), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(53), socketZ.nextMessage().orElseThrow().payloadProtocol());
    }

    @org.junit.jupiter.api.DisplayName("answers a peer's Add Outgoing Streams request with Denied and keeps the association")
    @Test
    void addOutgoingStreamsRequestIsDenied() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var requestSeqNbr = socketZ.association().tcb().myInitialTsn().value();
        var request = SctpPacket.builder(socketA.verificationTag(), options.localPort(), options.remotePort(), options.mtu())
                .add(new ReConfigChunk(List.of(new AddOutgoingStreamsRequestParameter(requestSeqNbr, 2048))))
                .build();

        for (var attempt = 0; attempt < 2; attempt++) {
            socketA.handleInput(request);
            var answer = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
            var reconfig = assertInstanceOf(ReConfigChunk.class, answer.chunks().get(0));
            var response = assertInstanceOf(ReconfigurationResponseParameter.class, reconfig.parameters().get(0));
            assertEquals(requestSeqNbr, response.responseSeqNbr());
            assertEquals(ReconfigurationResponseParameter.Result.DENIED, response.result());
        }

        assertEquals(SocketState.CONNECTED, socketA.state());
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());
        exchangePackets(socketA, socketZ);
        assertTrue(socketZ.nextMessage().isPresent());
    }
}
