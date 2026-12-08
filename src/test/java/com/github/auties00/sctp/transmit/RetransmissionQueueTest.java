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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.Events;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.transmit.OutstandingData.ChunkStateEntry;
import com.github.auties00.sctp.transmit.RetransmissionQueue.SackResult;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;

import static com.github.auties00.sctp.packet.SctpMath.roundDownTo4;
import static com.github.auties00.sctp.packet.SctpMath.roundUpTo4;
import static com.github.auties00.sctp.support.EventAssertions.expectBufferedAmountLow;
import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleEnd;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleDelivered;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleFullySent;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleMaybeExpired;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetransmissionQueueTest {
    private static final int A_RWND = 100000;
    private static final int MTU = 1280;
    private static final SocketTime START_TIME = SocketTime.zero();

    // The Rust tests use a mutable local `now` that is captured by the produce closures; a
    // mutable instance field allows the Java lambdas to see reassignments the same way.
    private SocketTime now = START_TIME;

    private static Optional<SocketEvent> nextEvent(Events events) {
        return Optional.ofNullable(events.nextEvent());
    }

    private static RetransmissionQueue createQueue(boolean supportsPartialReliability,
                                                   boolean useMessageInterleaving,
                                                   Events events) {
        return new RetransmissionQueue(
                events,
                new TransmissionSequenceNumber(10),
                A_RWND,
                SctpOptions.defaults(),
                supportsPartialReliability,
                useMessageInterleaving);
    }

    private static List<TransmissionSequenceNumber> getTsns(List<SentChunk> chunks) {
        return chunks.stream().map(SentChunk::tsn).toList();
    }

    // The Java counterpart of the Rust (StreamId, Tsn) tuple used by get_sid_tsns.
    private record SidAndTsn(StreamId sid, TransmissionSequenceNumber tsn) {
    }

    private static List<SidAndTsn> getSidTsns(List<SentChunk> chunks) {
        return chunks.stream()
                .map(chunk -> new SidAndTsn(chunk.data().streamKey().id(), chunk.tsn()))
                .toList();
    }

    private void addMessage(SendQueue sq) {
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2, 4, 5, 6})),
                SendOptions.defaults());
    }

    private SackResult handleSackNow(RetransmissionQueue rtx, TransmissionSequenceNumber cumulativeTsnAck) {
        return rtx.handleSack(
                now,
                new SackChunk(cumulativeTsnAck, A_RWND, List.of(), List.of()));
    }

    @Test
    void initialAckedPrevTsn() {
        var events = new Events();
        var rtx = createQueue(false, false, events);
        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED)),
                rtx.chunkStates());
    }

    @Test
    void sendOneChunk() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        addMessage(sq);

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void sendOneChunkAndAck() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        addMessage(sq);

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        handleSackNow(rtx, new TransmissionSequenceNumber(10));

        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED)),
                rtx.chunkStates());
    }

    @Test
    void sendThreeChunksAndAckTwo() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        addMessage(sq);
        addMessage(sq);
        addMessage(sq);

        assertEquals(
                IntStream.rangeClosed(10, 12).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        handleSackNow(rtx, new TransmissionSequenceNumber(11));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void ackWithGapBlocksFromRfc9260Section334() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        for (var i = 0; i < 8; i++) {
            addMessage(sq);
        }

        assertEquals(
                IntStream.rangeClosed(10, 17).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 5)),
                        List.of()));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED)),
                rtx.chunkStates());
    }

    @Test
    void resendPacketsWhenNackedThreeTimes() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        for (var i = 0; i < 8; i++) {
            addMessage(sq);
        }
        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11), new TransmissionSequenceNumber(12), new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(14),
                        new TransmissionSequenceNumber(15), new TransmissionSequenceNumber(16), new TransmissionSequenceNumber(17)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Send more chunks, but leave some as gaps to force retransmission after three NACKs.
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(18)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-18
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 6)),
                        List.of()));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(18), ChunkState.ACKED)),
                rtx.chunkStates());

        // Send 19
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(19)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-19
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 7)),
                        List.of()));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(18), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(19), ChunkState.ACKED)),
                rtx.chunkStates());

        // Send 20
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(20)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-20
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 8)),
                        List.of()));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(18), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(19), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(20), ChunkState.ACKED)),
                rtx.chunkStates());

        // This will trigger "fast retransmit" mode and only chunks 13 and 16 will be resent.
        assertEquals(List.of(new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(16)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(18), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(19), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(20), ChunkState.ACKED)),
                rtx.chunkStates());
    }

    @Test
    void restartsT3RtxOnRetransmitFirstOutstandingTsn() {
        // Verifies that if fast retransmit is retransmitting the first outstanding TSN, it will
        // also restart T3-RTX.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        for (var i = 0; i < 3; i++) {
            addMessage(sq);
        }
        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11), new TransmissionSequenceNumber(12)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 10, 12, after 100ms.
        now = now.plus(Duration.ofMillis(100));
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(10), A_RWND, List.of(new GapAckBlock(2, 2)), List.of()));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED)),
                rtx.chunkStates());

        // Send 13
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(13)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 10, 12-13, after 100ms.
        now = now.plus(Duration.ofMillis(100));
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(10), A_RWND, List.of(new GapAckBlock(2, 3)), List.of()));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED)),
                rtx.chunkStates());

        // Send 14
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(14)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 10, 12-14, after 100ms.
        now = now.plus(Duration.ofMillis(100));
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(10), A_RWND, List.of(new GapAckBlock(2, 4)), List.of()));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED)),
                rtx.chunkStates());

        var prevTimeout = Objects.requireNonNull(rtx.nextTimeout()); // .unwrap()

        // This will trigger "fast retransmit" mode and only chunks 11 will be resent.
        assertEquals(List.of(new TransmissionSequenceNumber(11)), getTsns(rtx.getChunksForFastRetransmit(now, MTU)));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED)),
                rtx.chunkStates());

        // Verify that the timer was really restarted when fast-retransmitting.
        assertTrue(Objects.requireNonNull(rtx.nextTimeout()).compareTo(prevTimeout) > 0);
    }

    @Test
    void canOnlyProduceTwoPacketsButWantsToSendThree() {
        // Verifies that if fast retransmit is retransmitting the first outstanding TSN, it will
        // also restart T3-RTX.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        for (var i = 0; i < 2; i++) {
            addMessage(sq);
        }
        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void retransmitsOnT3Expiry() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        addMessage(sq);

        assertFalse(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Will force chunks to be retransmitted
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED)),
                rtx.chunkStates());

        assertFalse(rtx.shouldSendForwardTsn(now));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED)),
                rtx.chunkStates());

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void limitedRetransmissionOnlyWithRfc3758Support() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ false, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2, 4, 5, 6})),
                SendOptions.builder().maxRetransmissions(0).build());

        assertFalse(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Will force chunks to be retransmitted
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED)),
                rtx.chunkStates());
        assertFalse(rtx.shouldSendForwardTsn(now));
    }

    @Test
    void limitsRetransmissionsAsUdp() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2, 4, 5, 6})),
                SendOptions.builder().maxRetransmissions(0).build());

        assertFalse(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Will force chunks to be retransmitted
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED)),
                rtx.chunkStates());
        assertTrue(rtx.shouldSendForwardTsn(now));
        assertTrue(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes)).isEmpty());
    }

    @Test
    void limitsRetransmissionsToThreeSends() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2, 4, 5, 6})),
                SendOptions.builder().maxRetransmissions(3).build());

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Retransmission 1
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertFalse(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Retransmission 2
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertFalse(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Retransmission 3
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertFalse(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Retransmission 4: not allowed.
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertTrue(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED)),
                rtx.chunkStates());
    }

    @Test
    void retransmitsWhenSendBufferIsFullT3Expiry() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);
        final var cwnd = 1200;

        rtx.setCwnd(cwnd);
        assertEquals(cwnd, rtx.cwnd());
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])),
                SendOptions.builder().maxRetransmissions(3).build());

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, 1500, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
        assertEquals(1000 + DataChunk.HEADER_SIZE, rtx.unackedPacketBytes());
        assertEquals(1, rtx.unackedItems());

        // Will force chunks to be retransmitted
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED)),
                rtx.chunkStates());
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, 1500, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(1000 + DataChunk.HEADER_SIZE, rtx.unackedPacketBytes());
        assertEquals(1, rtx.unackedItems());
    }

    @Test
    void producesValidForwardTsn() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[4 * 4])),
                SendOptions.builder().maxRetransmissions(0).build());

        var bytes = 4 + DataChunk.HEADER_SIZE;
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(12)),
                getTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Chunk 10 is acked, but the remaining are lost
        handleSackNow(rtx, new TransmissionSequenceNumber(10));

        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                rtx.chunkStates());
        assertTrue(rtx.shouldSendForwardTsn(now));

        var fwd = assertInstanceOf(ForwardTsnChunk.class, rtx.createForwardTsn());
        assertEquals(new TransmissionSequenceNumber(13), fwd.newCumulativeTsn());
        assertEquals(
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))),
                fwd.skippedStreams());
    }

    @Test
    void producesValidForwardTsnWhenFullySent() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[3 * 4])),
                SendOptions.builder().maxRetransmissions(0).build());

        var bytes = 4 + DataChunk.HEADER_SIZE;
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(12)),
                getTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Chunk 10 is acked, but the remaining are lost
        handleSackNow(rtx, new TransmissionSequenceNumber(10));

        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED)),
                rtx.chunkStates());
        assertTrue(rtx.shouldSendForwardTsn(now));

        var fwd = assertInstanceOf(ForwardTsnChunk.class, rtx.createForwardTsn());
        assertEquals(new TransmissionSequenceNumber(12), fwd.newCumulativeTsn());
        assertEquals(
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))),
                fwd.skippedStreams());
    }

    @Test
    @Disabled("TODO: Continue migrating this test case.")
    void producesValidIForwardTsn() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(
                /* supportsPartialReliability */ true, /* useMessageInterleaving */ true,
                events);

        var s = SendOptions.builder().maxRetransmissions(0).build();

        sq.setPriority(new StreamId(1), 1);
        sq.setPriority(new StreamId(2), 1);
        sq.setPriority(new StreamId(3), 1);
        sq.setPriority(new StreamId(4), 1);
        sq.add(now, new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2 * MTU])), s);
        sq.add(now, new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2 * MTU])), s);
        sq.add(now, new Message(new StreamId(3), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2 * MTU])), s);
        sq.add(now, new Message(new StreamId(4), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[2 * MTU])), s);

        var bytes = MTU;
        assertEquals(
                List.of(new SidAndTsn(new StreamId(1), new TransmissionSequenceNumber(10))),
                getSidTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new SidAndTsn(new StreamId(2), new TransmissionSequenceNumber(11))),
                getSidTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new SidAndTsn(new StreamId(3), new TransmissionSequenceNumber(12))),
                getSidTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));
        assertEquals(
                List.of(new SidAndTsn(new StreamId(4), new TransmissionSequenceNumber(13))),
                getSidTsns(rtx.getChunksToSend(now, bytes, (size, _) -> sq.produce(now, size))));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Chunk 13 is acked, but the remaining are lost
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), A_RWND, List.of(new GapAckBlock(4, 4)), List.of()));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED)),
                rtx.chunkStates());

        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        // Representing end fragments of stream 1-3
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.ABANDONED)),
                rtx.chunkStates());
        assertTrue(rtx.shouldSendForwardTsn(now));

        var fwd = assertInstanceOf(IForwardTsnChunk.class, rtx.createForwardTsn());
        assertEquals(new TransmissionSequenceNumber(12), fwd.newCumulativeTsn());
        assertEquals(
                List.of(
                        new SkippedStream.IForwardTsn(
                                StreamKey.ordered(new StreamId(1)), new MessageId(0)),
                        new SkippedStream.IForwardTsn(
                                StreamKey.ordered(new StreamId(2)), new MessageId(0)),
                        new SkippedStream.IForwardTsn(
                                StreamKey.ordered(new StreamId(3)), new MessageId(0))),
                fwd.skippedStreams());

        // TODO: Continue migrating this test case.
    }

    @Test
    void measureRtt() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        now = now.plus(Duration.ofMillis(123));

        var valid = assertInstanceOf(SackResult.Valid.class,
                handleSackNow(rtx, new TransmissionSequenceNumber(10)));

        assertEquals(Duration.ofMillis(123), valid.rtt()); // rtt.unwrap()
    }

    @Test
    void validateCumTsnAtRest() {
        var events = new Events();
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        assertEquals(new SackResult.Invalid(), handleSackNow(rtx, new TransmissionSequenceNumber(8)));
        assertEquals(
                new SackResult.Valid(null /* None */, false),
                handleSackNow(rtx, new TransmissionSequenceNumber(9)));
        assertEquals(new SackResult.Invalid(), handleSackNow(rtx, new TransmissionSequenceNumber(10)));
    }

    @Test
    void validateCumTsnAckOnInflightData() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        addMessage(sq);
        addMessage(sq);

        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        assertEquals(new SackResult.Invalid(), handleSackNow(rtx, new TransmissionSequenceNumber(8)));
        assertEquals(
                new SackResult.Valid(null /* None */, false),
                handleSackNow(rtx, new TransmissionSequenceNumber(9)));
        assertEquals(
                new SackResult.Valid(Duration.ZERO, true),
                handleSackNow(rtx, new TransmissionSequenceNumber(10)));
        assertEquals(
                new SackResult.Valid(Duration.ZERO, true),
                handleSackNow(rtx, new TransmissionSequenceNumber(11)));
        assertEquals(new SackResult.Invalid(), handleSackNow(rtx, new TransmissionSequenceNumber(12)));
    }

    @Test
    void handleGapAckBlocksMatchingNoInflightData() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[4 * 8])),
                SendOptions.defaults());

        for (var i = 0; i < 8; i++) {
            rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                    (bytes, _) -> sq.produce(now, bytes));
        }

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Ack 9, 20-25. This is an invalid SACK, but should still be handled.
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), A_RWND, List.of(new GapAckBlock(11, 16)), List.of()));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void handleInvalidGapAckBlocks() {
        var events = new Events();
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        // Nothing produced: nothing in retransmission queue

        // Ack 9, 12-13
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), A_RWND, List.of(new GapAckBlock(3, 4)), List.of()));

        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED)),
                rtx.chunkStates());
    }

    @Test
    void gapAckBlocksDoNotMoveCumTsnAck() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        for (var i = 0; i < 8; i++) {
            addMessage(sq);
        }

        assertEquals(
                IntStream.rangeClosed(10, 17).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 9, 10-14. This is actually an invalid ACK as the first gap can't be adjacent to the
        // cum-tsn-ack, but it's not strictly forbidden. However, the cum-tsn-ack should not move,
        // as the gap-ack-blocks are just advisory.
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), A_RWND, List.of(new GapAckBlock(1, 5)), List.of()));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void staysWithinAvailableSize() {
        var events = new Events();
        final var mtu = 1191;
        var sq = new SendQueue(mtu, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        // Assume a MTU of 1191, which rounded down to even divisible by 4 becomes 1188, and
        // reserve space for the SCTP common header size (12 bytes), which leaves 1176 bytes.
        final var bytesRemainingStep0 = 1176;

        // Then a data payload of 183 bytes is to be produced.
        final var firstDataPayloadSize = 183;

        // This is the amount of space available in the packet after that has been added together
        // with its DATA chunk header.
        final var bytesRemainingStep1 = bytesRemainingStep0
                - roundUpTo4(firstDataPayloadSize + DataChunk.HEADER_SIZE);

        // Then a data payload of 957 is to be produced.
        final var secondDataPayloadSize = 957;

        // This is the amount of space available in the packet after that has been added together
        // with its DATA chunk header.
        final var bytesRemainingStep2 = bytesRemainingStep1
                - roundUpTo4(secondDataPayloadSize + DataChunk.HEADER_SIZE);

        // The numbers are crafted so that they should really fill the rest of the packet.
        assertEquals(0, bytesRemainingStep2);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[firstDataPayloadSize])),
                SendOptions.defaults());
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[secondDataPayloadSize])),
                SendOptions.defaults());

        var expectedSizes = new ArrayDeque<Integer>(List.of(
                bytesRemainingStep0 - DataChunk.HEADER_SIZE,
                bytesRemainingStep1 - DataChunk.HEADER_SIZE));
        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, bytesRemainingStep0, (bytes, _) -> {
                    int expected = expectedSizes.pollFirst(); // pop_front().unwrap()
                    assertEquals(expected, bytes);
                    return sq.produce(now, bytes);
                })));
        assertTrue(expectedSizes.isEmpty());
    }

    @Test
    void accountsNackedAbandonedChunksAsNotOutstanding() {
        // Verifies that unacked_packet_bytes/unacked_items are set correctly for abandoned items,
        // and when acking them.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[16])),
                SendOptions.builder().maxRetransmissions(0).build());

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                        (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                        (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(12)),
                getTsns(rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                        (bytes, _) -> sq.produce(now, bytes))));

        assertEquals(4, sq.totalBufferedAmount());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
        assertEquals((DataChunk.HEADER_SIZE + 4) * 3, rtx.unackedPacketBytes());
        assertEquals(3, rtx.unackedItems());

        // Will force chunks to be retransmitted
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                rtx.chunkStates());
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());

        assertEquals(
                List.of(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, discard) -> {
                    for (var entry : discard) {
                        sq.discard(entry.streamId(), entry.messageId());
                    }
                    return sq.produce(now, bytes);
                })));
        assertEquals(0, sq.totalBufferedAmount());

        // Now ACK those, one at a time.
        handleSackNow(rtx, new TransmissionSequenceNumber(10));
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());

        handleSackNow(rtx, new TransmissionSequenceNumber(11));
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());

        handleSackNow(rtx, new TransmissionSequenceNumber(12));
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());

        handleSackNow(rtx, new TransmissionSequenceNumber(13));
        assertEquals(0, rtx.unackedPacketBytes());
        assertEquals(0, rtx.unackedItems());
    }

    @Test
    void expireFromSendQueueWhenPartiallySent() {
        // Add a 16 byte message, consume 3*4 bytes, leave 4 bytes in the send queue, then expire
        // the message.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[16])),
                SendOptions.builder().maxRetransmissions(0).build());

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                        (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                        (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                List.of(new TransmissionSequenceNumber(12)),
                getTsns(rtx.getChunksToSend(now, DataChunk.HEADER_SIZE + 4,
                        (bytes, _) -> sq.produce(now, bytes))));

        assertEquals(4, sq.totalBufferedAmount());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        // Will force chunks to be abandoned.
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                rtx.chunkStates());
    }

    @Test
    void expireCorrectMessageFromSendQueue() {
        // Add two messages, interleaved, and make sure the right one is discarded when expired.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, /* useMessageInterleaving */ true, events);

        final var maxSizeInFragment = roundDownTo4(MTU - IDataChunk.HEADER_SIZE);
        sq.enableMessageInterleaving(true);
        sq.setPriority(new StreamId(1), 1);
        sq.setPriority(new StreamId(2), 1);
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[maxSizeInFragment * 2])),
                SendOptions.builder().maxRetransmissions(0).build());
        sq.add(
                now,
                new Message(new StreamId(2), new PayloadProtocolId(54), ByteBuffer.wrap(new byte[maxSizeInFragment * 2])),
                SendOptions.defaults());

        var chunk = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))
                .getLast().data(); // .pop().unwrap()
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.streamKey());
        assertFalse(chunk.isEnd());

        chunk = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))
                .getLast().data(); // .pop().unwrap()
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk.streamKey());
        assertFalse(chunk.isEnd());

        assertEquals(maxSizeInFragment * 2, sq.totalBufferedAmount());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED)),
                rtx.chunkStates());

        var discardedStreamIds = new ArrayList<StreamId>();
        ChunkProducer producer = (bytes, discard) -> {
            for (var entry : discard) {
                discardedStreamIds.add(entry.streamId());
                sq.discard(entry.streamId(), entry.messageId());
            }
            return sq.produce(now, bytes);
        };
        // TSN 11 is retransmitted before any new data is produced, and fills the packet.
        assertEquals(List.of(new TransmissionSequenceNumber(11)), getTsns(rtx.getChunksToSend(now, MTU, producer)));
        handleSackNow(rtx, new TransmissionSequenceNumber(12));
        rtx.getChunksToSend(now, MTU, producer);
        assertEquals(List.of(new StreamId(1)), discardedStreamIds);
    }

    @Test
    void insertsPlaceholderForEveryDiscardedStream() {
        // Add two messages, interleaved. They both expire, and placeholder end chunks should be
        // created for both messages
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, /* useMessageInterleaving */ true, events);

        final var maxSizeInFragment = roundDownTo4(MTU - IDataChunk.HEADER_SIZE);
        sq.enableMessageInterleaving(true);
        sq.setPriority(new StreamId(1), 1);
        sq.setPriority(new StreamId(2), 1);
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[maxSizeInFragment * 2])),
                SendOptions.builder().maxRetransmissions(0).build());
        sq.add(
                now,
                new Message(new StreamId(2), new PayloadProtocolId(54), ByteBuffer.wrap(new byte[maxSizeInFragment * 2])),
                SendOptions.builder().maxRetransmissions(0).build());

        var chunk = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))
                .getLast().data(); // .pop().unwrap()
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.streamKey());
        assertFalse(chunk.isEnd());

        chunk = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))
                .getLast().data(); // .pop().unwrap()
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk.streamKey());
        assertFalse(chunk.isEnd());

        assertEquals(maxSizeInFragment * 2, sq.totalBufferedAmount());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());

        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                rtx.chunkStates());

        var discardedStreamIds = new ArrayList<StreamId>();
        rtx.getChunksToSend(now, MTU, (bytes, discard) -> {
            for (var entry : discard) {
                discardedStreamIds.add(entry.streamId());
                sq.discard(entry.streamId(), entry.messageId());
            }
            return sq.produce(now, bytes);
        });
        discardedStreamIds.sort(Comparator.naturalOrder());
        assertEquals(List.of(new StreamId(1), new StreamId(2)), discardedStreamIds);
    }

    @Test
    void limitsRetransmissionsOnlyWhenNackedThreeTimes() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, false, events);

        for (var i = 0; i < 8; i++) {
            sq.add(
                    now,
                    new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[4])),
                    SendOptions.builder().maxRetransmissions(0).build());
        }
        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11), new TransmissionSequenceNumber(12), new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(14),
                        new TransmissionSequenceNumber(15), new TransmissionSequenceNumber(16), new TransmissionSequenceNumber(17)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Send more chunks, but leave some as gaps to force retransmission after three NACKs.
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(18)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-18
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 6)),
                        List.of()));
        assertFalse(rtx.shouldSendForwardTsn(now));

        // Send 19
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(19)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-19
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 7)),
                        List.of()));
        assertFalse(rtx.shouldSendForwardTsn(now));

        // Send 20
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(20)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-20
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 8)),
                        List.of()));

        assertTrue(rtx.shouldSendForwardTsn(now));
    }

    @Test
    void abandonsRtxLimit2WhenNackedNineTimes() {
        // TSN 10 is sent with maxRetransmissions=2 and is lost on every transmission. Nine chunks
        // (TSN 11..19) are sent in three batches of three (one batch after each transmission of
        // TSN 10) so that their SACKs produce 3 miss indications per transmission (9 NACKs in
        // total), triggering two retransmissions before abandoning TSN 10 on the 9th NACK.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, false, events);

        IntConsumer addMessages = count -> {
            for (var i = 0; i < count; i++) {
                sq.add(
                        now,
                        new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[4])),
                        SendOptions.builder().maxRetransmissions(2).build());
            }
        };
        // Acks TSN 11..=highestTsn, reporting TSN 10 as missing.
        IntConsumer sackWithTsn10Missing = highestTsn -> rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(9),
                        A_RWND,
                        List.of(new GapAckBlock(2, highestTsn - 9)),
                        List.of()));

        // Batch 1 (TSN 11..13), sent with the initial transmission of TSN 10.
        addMessages.accept(4);
        assertEquals(
                IntStream.rangeClosed(10, 13).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack TSN 11..13 - three NACKs for TSN 10, which will fast retransmit it.
        for (var tsn = 11; tsn <= 13; tsn++) {
            sackWithTsn10Missing.accept(tsn);
            assertFalse(rtx.shouldSendForwardTsn(now));
        }
        assertEquals(List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));

        // Batch 2 (TSN 14..16), sent after the first retransmission of TSN 10.
        addMessages.accept(3);
        assertEquals(
                IntStream.rangeClosed(14, 16).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack TSN 14..16 - three more NACKs - second and last retransmission.
        for (var tsn = 14; tsn <= 16; tsn++) {
            sackWithTsn10Missing.accept(tsn);
            assertFalse(rtx.shouldSendForwardTsn(now));
        }

        // The second retransmission is also a fast retransmission, even though the endpoint is in
        // fast recovery. New data (TSN 17..19) is sent after it.
        assertEquals(List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));
        addMessages.accept(3);
        assertEquals(
                IntStream.rangeClosed(17, 19).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack TSN 17..19 - the 9th NACK abandons TSN 10.
        for (var tsn = 17; tsn <= 18; tsn++) {
            sackWithTsn10Missing.accept(tsn);
            assertFalse(rtx.shouldSendForwardTsn(now));
        }
        sackWithTsn10Missing.accept(19);
        assertTrue(rtx.shouldSendForwardTsn(now));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(18), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(19), ChunkState.ACKED)),
                rtx.chunkStates());
    }

    @Test
    void fastRetransmitsLossDetectedWhileInFastRecovery() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, false, events);

        for (var i = 0; i < 8; i++) {
            addMessage(sq);
        }

        // Send TSN 10 to 17. TSN 10 and TSN 14 are lost.
        assertEquals(
                IntStream.rangeClosed(10, 17).mapToObj(TransmissionSequenceNumber::new).toList(),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        var initialCwnd = rtx.cwnd();

        // SACKs for TSN 11 to 13 give TSN 10 three miss indications. It's fast retransmitted and
        // the endpoint enters fast recovery, with exit point 17.
        for (var tsn = 11; tsn <= 13; tsn++) {
            rtx.handleSack(now, new SackChunk(new TransmissionSequenceNumber(9), A_RWND,
                    List.of(new GapAckBlock(2, tsn - 9)), List.of()));
        }
        assertEquals(List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));
        assertTrue(rtx.handoverReadiness().contains(HandoverReadiness.RETRANSMISSION_QUEUE_FAST_RECOVERY));
        var cwndInFastRecovery = rtx.cwnd();
        assertTrue(cwndInFastRecovery < initialCwnd);

        // SACKs for TSN 15 to 17 give TSN 14 three miss indications, while still in fast recovery.
        // It must also be fast retransmitted, i.e. without waiting for cwnd to allow it, but
        // without reducing cwnd again.
        for (var tsn = 15; tsn <= 17; tsn++) {
            rtx.handleSack(now, new SackChunk(new TransmissionSequenceNumber(9), A_RWND,
                    List.of(new GapAckBlock(2, 4), new GapAckBlock(6, tsn - 9)), List.of()));
        }
        assertTrue(rtx.handoverReadiness().contains(HandoverReadiness.RETRANSMISSION_QUEUE_FAST_RECOVERY));
        assertTrue(rtx.hasDataToBeFastRetransmitted());
        assertEquals(List.of(new TransmissionSequenceNumber(14)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));
        assertEquals(cwndInFastRecovery, rtx.cwnd());
    }

    @Test
    void cwndRecoversWhenAcking() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);
        final var cwnd = 1200;

        rtx.setCwnd(cwnd);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])),
                SendOptions.builder().maxRetransmissions(3).build());

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, 1500, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(1000 + DataChunk.HEADER_SIZE, rtx.unackedPacketBytes());

        handleSackNow(rtx, new TransmissionSequenceNumber(10));

        assertEquals(cwnd + 1000 + DataChunk.HEADER_SIZE, rtx.cwnd());
    }

    @Test
    void readyForHandoverWhenHasNoOutstandingData() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(/* supportsPartialReliability */ true, false, events);

        assertTrue(rtx.handoverReadiness().isReady());
        addMessage(sq);

        assertEquals(
                List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, 1500, (bytes, _) -> sq.produce(now, bytes))));
        assertTrue(rtx.handoverReadiness()
                .contains(HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA));

        handleSackNow(rtx, new TransmissionSequenceNumber(10));
        assertTrue(rtx.handoverReadiness().isReady());
    }

    @Test
    void readyForHandoverWhenNothingToRetransmit() {
        // This is a variant of `test_resend_packets_when_nacked_three_times`` that verifies that
        // the queue is not ready for handover in some scenarios.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        for (var i = 0; i < 8; i++) {
            addMessage(sq);
        }
        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11), new TransmissionSequenceNumber(12), new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(14),
                        new TransmissionSequenceNumber(15), new TransmissionSequenceNumber(16), new TransmissionSequenceNumber(17)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        assertEquals(
                HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA,
                rtx.handoverReadiness());

        // Send more chunks, but leave some as gaps to force retransmission after three NACKs.
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(18)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-18
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 6)),
                        List.of()));

        // Send 19
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(19)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-19
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 7)),
                        List.of()));

        // Send 20
        addMessage(sq);
        assertEquals(
                List.of(new TransmissionSequenceNumber(20)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        // Ack 12, 14-15, 17-20
        rtx.handleSack(
                now,
                new SackChunk(
                        new TransmissionSequenceNumber(12),
                        A_RWND,
                        List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 8)),
                        List.of()));

        assertEquals(
                HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA
                        .or(HandoverReadiness.RETRANSMISSION_QUEUE_NOT_EMPTY)
                        .or(HandoverReadiness.RETRANSMISSION_QUEUE_FAST_RECOVERY),
                rtx.handoverReadiness());

        // This will trigger "fast retransmit" mode and only chunks 13 and 16 will be resent.
        assertEquals(List.of(new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(16)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));

        assertEquals(
                HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA
                        .or(HandoverReadiness.RETRANSMISSION_QUEUE_FAST_RECOVERY),
                rtx.handoverReadiness());

        handleSackNow(rtx, new TransmissionSequenceNumber(20));
        assertTrue(rtx.handoverReadiness().isReady());
    }

    private static SuspendedAssociation defaultHandoverState() {
        return new SuspendedAssociation(
                SuspendedAssociation.State.CLOSED,
                0,
                0,
                0,
                0,
                0,
                new SuspendedAssociation.Capabilities(false, false, false, false, 0, 0),
                new SuspendedAssociation.Transmission(0, 0, 0, 0, 0, 0, List.of()),
                new SuspendedAssociation.Receive(false, 0, 0, 0, 0, List.of(), List.of()));
    }

    private static RetransmissionQueue handoverQueue(RetransmissionQueue rtx, Events events) {
        assertTrue(rtx.handoverReadiness().isReady());
        var state = rtx.addToHandoverState(defaultHandoverState());

        var restored = createQueue(false, false, events);
        restored.restoreFromState(state);
        return restored;
    }

    @Test
    void handoverTest() {
        // This is a variant of `test_resend_packets_when_nacked_three_times` that verifies that
        // the queue is not ready for handover in some scenarios.
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        addMessage(sq);
        addMessage(sq);

        assertEquals(
                List.of(new TransmissionSequenceNumber(10), new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        handleSackNow(rtx, new TransmissionSequenceNumber(11));

        rtx = handoverQueue(rtx, events);
        addMessage(sq);
        addMessage(sq);
        addMessage(sq);

        assertEquals(
                List.of(new TransmissionSequenceNumber(12), new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(14)),
                getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));

        handleSackNow(rtx, new TransmissionSequenceNumber(13));
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.IN_FLIGHT)),
                rtx.chunkStates());
    }

    @Test
    void canAlwaysRetransmitOnePacket() {
        var options = SctpOptions.defaults().toBuilder().mtu(MTU).build();
        var events = new Events();
        var sq = new SendQueue(MTU, options, events);
        var rtx = new RetransmissionQueue(events, new TransmissionSequenceNumber(10), A_RWND, options, false, false);

        final var maxSizeInFragment = roundDownTo4(MTU - DataChunk.HEADER_SIZE);
        for (var tsn = 10; tsn <= 14; tsn++) {
            sq.add(
                    now,
                    new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[maxSizeInFragment])),
                    SendOptions.defaults());
            assertEquals(
                    List.of(new TransmissionSequenceNumber(tsn)),
                    getTsns(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes))));
        }

        // Ack 12, and report an empty receiver window (the peer obviously has a tiny receive
        // window).
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), 0, List.of(new GapAckBlock(3, 3)), List.of()));

        // Force TSN 10 to be retransmitted.
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.TO_BE_RETRANSMITTED)),
                rtx.chunkStates());
        // Even if the receiver window is empty, it will allow TSN 10 to be sent.
        var c = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));
        assertEquals(List.of(new TransmissionSequenceNumber(10)), getTsns(c));

        // But not more than that, as there now is outstanding data.
        assertTrue(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes)).isEmpty());

        // Don't ack any new data, and still have receiver window zero.
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), 0, List.of(new GapAckBlock(3, 3)), List.of()));

        // There is in-flight data, so new data should not be allowed to be send since the receiver
        // window is full.
        assertTrue(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes)).isEmpty());

        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(9), 0, List.of(new GapAckBlock(3, 3)), List.of()));
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(10), 0, List.of(new GapAckBlock(2, 2)), List.of()));

        // Then TSN 11 can be sent, as there is no in-flight data.
        c = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));
        assertEquals(List.of(new TransmissionSequenceNumber(11)), getTsns(c));

        assertTrue(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes)).isEmpty());

        // Ack and recover the receiver window
        rtx.handleSack(
                now,
                new SackChunk(new TransmissionSequenceNumber(12), 5 * MTU, List.of(), List.of()));

        // That will unblock sending remaining chunks.
        c = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));
        assertEquals(List.of(new TransmissionSequenceNumber(13)), getTsns(c));
        c = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));
        assertEquals(List.of(new TransmissionSequenceNumber(14)), getTsns(c));
        assertTrue(rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes)).isEmpty());
    }

    @Test
    void canAlwaysSendOneMorePacket() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);

        // Start with 0 RWND to force Zero Window Probe.
        var rtx = new RetransmissionQueue(
                events,
                new TransmissionSequenceNumber(10),
                0, // a_rwnd
                SctpOptions.defaults(),
                false,
                false);

        // Add a message
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2, 3})),
                SendOptions.defaults());

        // Try to send. Should send one chunk as a probe.
        var chunks = rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));

        assertEquals(List.of(new TransmissionSequenceNumber(10)), getTsns(chunks));
    }

    @Test
    void addsLifecycleFullySentEvent() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])),
                SendOptions.builder().lifecycleId(new LifecycleId(1)).build());

        // The message is small and will be produced in full.
        rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));

        expectBufferedAmountLow(nextEvent(events));

        var event = nextEvent(events);
        assertEquals(new LifecycleId(1), expectLifecycleFullySent(event));

        expectNoEvent(nextEvent(events));
    }

    @Test
    void addsLifecycleDeliveredEvent() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);

        // Add a message, produce it in full and drain any event.
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])),
                SendOptions.builder().lifecycleId(new LifecycleId(1)).build());
        rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));
        while (events.nextEvent() != null) {
        }

        // Ack the message.
        handleSackNow(rtx, new TransmissionSequenceNumber(10));

        assertEquals(
                new LifecycleId(1),
                expectLifecycleDelivered(nextEvent(events)));

        assertEquals(
                new LifecycleId(1),
                expectLifecycleEnd(nextEvent(events)));

        expectNoEvent(nextEvent(events));
    }

    @Test
    void addsLifecycleExpiredEvent() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(true, false, events);

        // Add a message (with expiration), produce it in full and drain any event.
        sq.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])),
                SendOptions.builder()
                        .lifecycleId(new LifecycleId(1))
                        .maxRetransmissions(0)
                        .build());
        rtx.getChunksToSend(now, MTU, (bytes, _) -> sq.produce(now, bytes));
        while (events.nextEvent() != null) {
        }

        // Expire the chunk by retransmission timeout.
        now = Objects.requireNonNull(rtx.nextTimeout());
        rtx.handleTimeout(now);
        assertTrue(rtx.shouldSendForwardTsn(now));

        var fwd = assertInstanceOf(ForwardTsnChunk.class, rtx.createForwardTsn(),
                "Expected Forward TSN");

        // Ack the Forward TSN, which will result in the chunk being abandoned.
        handleSackNow(rtx, fwd.newCumulativeTsn());

        assertEquals(
                new LifecycleId(1),
                expectLifecycleMaybeExpired(nextEvent(events)));

        assertEquals(
                new LifecycleId(1),
                expectLifecycleEnd(nextEvent(events)));

        expectNoEvent(nextEvent(events));
    }

    // A T3-rtx expiry while in Fast Recovery must leave Fast Recovery, or the slow start of RFC
    // 9260 section 7.2.3 can never raise cwnd above one MTU until the old exit point is acked.
    @Test
    void slowStartsAfterT3ExpiryDuringFastRecovery() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);
        var mtu = SctpOptions.defaults().mtu();
        var messages = 60;
        // One 1000-byte message per packet, so every TSN is one whole message.
        var packetSize = 1000 + DataChunk.HEADER_SIZE;
        rtx.setCwnd(A_RWND);

        for (var i = 0; i < messages; i++) {
            sq.add(now,
                    new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])),
                    SendOptions.defaults());
        }
        var sent = 0;
        List<SentChunk> chunks;
        while (!(chunks = rtx.getChunksToSend(now, packetSize, (bytes, _) -> sq.produce(now, bytes))).isEmpty()) {
            sent += chunks.size();
        }
        assertEquals(messages, sent);
        var lastTsn = new TransmissionSequenceNumber(10 + messages - 1);

        // TSN 11 is lost: three SACKs reporting 12, 12-13 and 12-14 make it fast retransmitted,
        // which enters Fast Recovery with the last TSN as the exit point.
        for (var end = 2; end <= 4; end++) {
            rtx.handleSack(now, new SackChunk(new TransmissionSequenceNumber(10), A_RWND,
                    List.of(new GapAckBlock(2, end)), List.of()));
        }
        assertEquals(List.of(new TransmissionSequenceNumber(11)),
                getTsns(rtx.getChunksForFastRetransmit(now, MTU)));

        now = Objects.requireNonNull(rtx.nextTimeout());
        assertTrue(rtx.handleTimeout(now));
        assertEquals(mtu, rtx.cwnd());

        // Every chunk is acknowledged by its own SACK, as a receiver acking each packet would,
        // and the sender sends what cwnd allows after each SACK. A chunk sent in response to the
        // SACK of a chunk of round trip r belongs to round trip r + 1.
        var acked = new ArrayList<>(List.of(new TransmissionSequenceNumber(12),
                new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(14)));
        record InFlight(TransmissionSequenceNumber tsn, int roundTrip) {
        }
        var inFlight = new ArrayDeque<InFlight>();
        while (!(chunks = rtx.getChunksToSend(now, packetSize, (bytes, _) -> sq.produce(now, bytes))).isEmpty()) {
            chunks.forEach(chunk -> inFlight.add(new InFlight(chunk.tsn(), 1)));
        }
        assertEquals(1, inFlight.size());
        var roundTrips = 1;
        var firstSack = true;
        while (!inFlight.isEmpty()) {
            var oldest = inFlight.poll();
            now = now.plus(Duration.ofMillis(1));
            acked.add(oldest.tsn());
            handleSackNow(rtx, highestContiguous(rtx.lastCumulativeAckedTsn(), acked));
            if (firstSack) {
                assertTrue(rtx.cwnd() > mtu, "cwnd did not grow after the expiry: " + rtx.cwnd());
                firstSack = false;
            }
            while (!(chunks = rtx.getChunksToSend(now, packetSize, (bytes, _) -> sq.produce(now, bytes))).isEmpty()) {
                for (var chunk : chunks) {
                    inFlight.add(new InFlight(chunk.tsn(), oldest.roundTrip() + 1));
                    roundTrips = Math.max(roundTrips, oldest.roundTrip() + 1);
                }
            }
        }
        assertEquals(lastTsn, rtx.lastCumulativeAckedTsn());
        // 56 chunks are retransmitted: one per round trip while cwnd stays at one PMDCS, about
        // log2(56) round trips when it doubles each round trip.
        assertTrue(roundTrips <= 10, "backlog drained in " + roundTrips + " round trips");
    }

    // Chunks are retransmitted in TSN order, before any new data: a later, smaller chunk taking the
    // room the earliest one does not fit in would keep the earliest, which the cumulative ack waits
    // for, from being retransmitted until T3-rtx expires again.
    @Test
    void retransmitsInTsnOrderBeforeNewData() {
        var events = new Events();
        var sq = new SendQueue(MTU, SctpOptions.defaults(), events);
        var rtx = createQueue(false, false, events);
        rtx.setCwnd(A_RWND);
        for (var size : new int[]{600, 800, 100}) {
            sq.add(now, new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[size])),
                    SendOptions.defaults());
            var packet = size + DataChunk.HEADER_SIZE;
            assertEquals(1, rtx.getChunksToSend(now, packet, (bytes, _) -> sq.produce(now, bytes)).size());
        }

        now = Objects.requireNonNull(rtx.nextTimeout());
        assertTrue(rtx.handleTimeout(now));
        sq.add(now, new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])),
                SendOptions.defaults());

        // One PMDCS of cwnd holds TSN 10 (616 bytes) and TSN 12 (116 bytes), but TSN 11 (816 bytes)
        // comes first.
        assertEquals(List.of(new TransmissionSequenceNumber(10)),
                getTsns(rtx.getChunksToSend(now, roundDownTo4(MTU), (bytes, _) -> sq.produce(now, bytes))));
        assertTrue(rtx.getChunksToSend(now, roundDownTo4(MTU), (bytes, _) -> sq.produce(now, bytes)).isEmpty());

        handleSackNow(rtx, new TransmissionSequenceNumber(10));
        assertEquals(List.of(new TransmissionSequenceNumber(11), new TransmissionSequenceNumber(12),
                        new TransmissionSequenceNumber(13)),
                getTsns(rtx.getChunksToSend(now, roundDownTo4(MTU), (bytes, _) -> sq.produce(now, bytes))));
    }

    private static TransmissionSequenceNumber highestContiguous(TransmissionSequenceNumber cumulative,
                                                                List<TransmissionSequenceNumber> acked) {
        var next = cumulative;
        while (acked.contains(next.plus(1))) {
            next = next.plus(1);
        }
        return next;
    }
}
