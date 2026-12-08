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

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.OutgoingMessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.support.DataSequencer;
import com.github.auties00.sctp.transmit.OutstandingData.ChunkStateEntry;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.github.auties00.sctp.packet.SctpMath.roundUpTo4;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutstandingDataTest {
    private static final OutgoingMessageId MESSAGE_ID = new OutgoingMessageId(17);
    private static final int DATA_CHUNK_HEADER_SIZE = 16;

    private static SocketTime now() {
        return SocketTime.zero();
    }

    private static SocketTime noExpiry() {
        return SocketTime.infiniteFuture();
    }

    private static byte[] bytes(String payload) {
        return payload.getBytes(StandardCharsets.UTF_8);
    }

    private static TransmissionSequenceNumber insert(OutstandingData buf, DataFragment data) {
        return insertLimitedRtx(buf, data, 0xFFFF); // u16::MAX
    }

    private static TransmissionSequenceNumber insertLimitedRtx(OutstandingData buf, DataFragment data, int maxRetransmissions) {
        return Objects.requireNonNull( // .unwrap()
                buf.insert(MESSAGE_ID, data, now(), maxRetransmissions, noExpiry(), null));
    }

    private static final class ChunkGenerator {
        private OutgoingMessageId currentMessageId = new OutgoingMessageId(17);
        private final Map<StreamId, DataSequencer> dataSequencers = new LinkedHashMap<>();

        TransmissionSequenceNumber add(OutstandingData buf, StreamId sid, String payload, String flags) {
            return addLimitedRtx(buf, sid, payload, flags, 0xFFFF); // u16::MAX
        }

        TransmissionSequenceNumber addLimitedRtx(OutstandingData buf, StreamId sid, String payload, String flags,
                          int maxRetransmissions) {
            var seq = dataSequencers.computeIfAbsent(sid, DataSequencer::new);
            var data = seq.ordered(bytes(payload), flags);
            var tsn = buf.insert(currentMessageId, data, now(), maxRetransmissions, noExpiry(),
                    null);

            if (flags.contains("E")) {
                currentMessageId = currentMessageId.plus(1);
            }
            return Objects.requireNonNull(tsn); // .unwrap()
        }
    }

    @Test
    void hasInitialState() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));

        assertTrue(buf.isEmpty());
        assertEquals(0, buf.unackedPayloadBytes());
        assertEquals(0, buf.unackedPacketBytes());
        assertEquals(0, buf.unackedItems());
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(9), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(10), buf.nextTsn());
        assertEquals(new TransmissionSequenceNumber(9), buf.highestOutstandingTsn());
        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED)),
                buf.chunkStates());
        assertFalse(buf.shouldSendForwardTsn());
    }

    @Test
    void insertChunk() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        var tsn = insert(buf, seq.ordered(bytes("a"), "BE"));
        assertEquals(new TransmissionSequenceNumber(10), tsn);
        assertEquals(1, buf.unackedPayloadBytes());
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), buf.unackedPacketBytes());
        assertEquals(1, buf.unackedItems());
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(9), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(10), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(11), buf.nextTsn());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                buf.chunkStates());
    }

    @Test
    void acksSingleChunk() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        var tsn = insert(buf, seq.ordered(bytes("a"), "BE"));
        assertEquals(new TransmissionSequenceNumber(10), tsn);
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(), false);

        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertEquals(new TransmissionSequenceNumber(10), ack.highestTsnAcked);
        assertFalse(ack.hasPacketLoss);

        assertEquals(0, buf.unackedPayloadBytes());
        assertEquals(0, buf.unackedPacketBytes());
        assertEquals(0, buf.unackedItems());
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(10), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(10), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(11), buf.nextTsn());
        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void acksPreviousChunkDoesntUpdate() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        var tsn = insert(buf, seq.ordered(bytes("a"), "BE"));
        assertEquals(new TransmissionSequenceNumber(10), tsn);
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(), false);

        assertEquals(0, ack.payloadBytesAcked);
        assertEquals(0, ack.packetBytesAcked);
        assertEquals(new TransmissionSequenceNumber(9), ack.highestTsnAcked);
        assertFalse(ack.hasPacketLoss);

        assertEquals(1, buf.unackedPayloadBytes());
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), buf.unackedPacketBytes());
        assertEquals(1, buf.unackedItems());
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(9), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(10), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(11), buf.nextTsn());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT)),
                buf.chunkStates());
    }

    @Test
    void acksAndNacksWithGapAckBlocks() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), "E"));

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false);

        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertEquals(new TransmissionSequenceNumber(11), ack.highestTsnAcked);
        assertFalse(ack.hasPacketLoss);

        assertEquals(1, buf.unackedPayloadBytes());
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), buf.unackedPacketBytes());
        assertEquals(1, buf.unackedItems());
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(9), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(11), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(12), buf.nextTsn());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void nacksThreeTimesWithSameTsnDoesntRetransmit() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), "E"));

        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void nacksThreeTimesResultsInRetransmission() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), ""));
        insert(buf, seq.ordered(bytes("c"), ""));
        insert(buf, seq.ordered(bytes("d"), "E"));

        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 3)), false).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);
        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertEquals(new TransmissionSequenceNumber(13), ack.highestTsnAcked);
        assertTrue(ack.hasPacketLoss);

        assertTrue(buf.hasDataToBeRetransmitted());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void nacksThreeTimesResultsInAbandoning() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insertLimitedRtx(buf, seq.ordered(bytes("a"), "B"), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("b"), ""), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("c"), ""), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("d"), "E"), 0);

        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 3)), false).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);
        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertEquals(new TransmissionSequenceNumber(13), ack.highestTsnAcked);
        assertTrue(ack.hasPacketLoss);

        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                buf.chunkStates());
    }

    @Test
    void nacksExtremelyManyTimesDoesntOverflow() {
        // This test verifies that the nack counter doesn't overflow. Found by fuzzing.
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insertLimitedRtx(buf, seq.ordered(bytes("a"), "B"), 0);

        final var fragmentCount = 1000;
        for (var i = 0; i < fragmentCount; i++) {
            insertLimitedRtx(buf, seq.ordered(bytes("b"), ""), 0);
        }

        for (var i = 0; i < fragmentCount; i++) {
            buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2 + i)), false);
        }
    }

    @Test
    void nacksThreeTimesResultsInAbandoningWithPlaceholder() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insertLimitedRtx(buf, seq.ordered(bytes("a"), "B"), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("b"), ""), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("c"), ""), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("d"), ""), 0);

        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 3)), false).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
        assertFalse(buf.hasUnsentMessagesToDiscard());
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);
        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertEquals(new TransmissionSequenceNumber(13), ack.highestTsnAcked);
        assertTrue(ack.hasPacketLoss);

        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ABANDONED)),
                buf.chunkStates());
        assertEquals(List.of(new MessageRef(new StreamId(1), MESSAGE_ID)),
                buf.takeUnsentMessagesToDiscard());
    }

    @Test
    void expiresChunkBeforeItIsInserted() {
        var now = now();
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        var expiresAt = now.plus(Duration.ofMillis(1));
        assertNotNull(buf.insert(
                MESSAGE_ID,
                seq.ordered(bytes("a"), "B"),
                now.plus(Duration.ofMillis(0)),
                0xFFFF, // u16::MAX
                expiresAt,
                null));
        assertNotNull(buf.insert(
                MESSAGE_ID,
                seq.ordered(bytes("b"), ""),
                now.plus(Duration.ofMillis(0)),
                0xFFFF, // u16::MAX
                expiresAt,
                null));

        // Time reaches "expires_at"
        assertNull(buf.insert(
                MESSAGE_ID,
                seq.ordered(bytes("c"), "E"),
                now.plus(Duration.ofMillis(1)),
                0xFFFF, // u16::MAX
                expiresAt,
                null));
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(9), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(12), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(13), buf.nextTsn());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED)),
                buf.chunkStates());
        assertFalse(buf.hasUnsentMessagesToDiscard());
    }

    @Test
    void expiresChunkBeforeItIsInsertedAddsPlaceholder() {
        var now = now();
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        var expiresAt = now.plus(Duration.ofMillis(1));
        assertNotNull(buf.insert(
                MESSAGE_ID,
                seq.ordered(bytes("a"), "B"),
                now.plus(Duration.ofMillis(0)),
                0xFFFF, // u16::MAX
                expiresAt,
                null));
        assertNotNull(buf.insert(
                MESSAGE_ID,
                seq.ordered(bytes("b"), ""),
                now.plus(Duration.ofMillis(0)),
                0xFFFF, // u16::MAX
                expiresAt,
                null));
        assertFalse(buf.hasUnsentMessagesToDiscard());

        // Time reaches "expires_at", but not an "end" chunk.
        assertNull(buf.insert(
                MESSAGE_ID,
                seq.ordered(bytes("c"), ""),
                now.plus(Duration.ofMillis(1)),
                0xFFFF, // u16::MAX
                expiresAt,
                null));
        assertFalse(buf.hasDataToBeRetransmitted());
        assertEquals(new TransmissionSequenceNumber(9), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(13), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(14), buf.nextTsn());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                buf.chunkStates());
        assertEquals(List.of(new MessageRef(new StreamId(1), MESSAGE_ID)),
                buf.takeUnsentMessagesToDiscard());
    }

    @Test
    void canGenerateForwardTsn() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insertLimitedRtx(buf, seq.ordered(bytes("a"), "B"), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("b"), ""), 0);
        insertLimitedRtx(buf, seq.ordered(bytes("c"), "E"), 0);

        buf.nackAll(now());

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED)),
                buf.chunkStates());

        assertTrue(buf.shouldSendForwardTsn());
        var chunk = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(12), chunk.newCumulativeTsn());
    }

    @Test
    void forwardTsnNamesNoMoreStreamsThanAllowed() {
        // One abandoned single-fragment message on each of 600 streams: a FORWARD-TSN naming all
        // of them would be 2,408 bytes, more than one packet
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var streams = 600;
        for (var i = 0; i < streams; i++) {
            insertLimitedRtx(buf, new DataSequencer(new StreamId(i)).ordered(bytes("a"), "BE"), 0);
        }
        buf.nackAll(now());
        assertTrue(buf.shouldSendForwardTsn());

        var limited = buf.createForwardTsn(100);
        assertEquals(100, limited.skippedStreams().size());
        assertEquals(new TransmissionSequenceNumber(9 + 100), limited.newCumulativeTsn());
        var limitedI = buf.createIForwardTsn(100);
        assertEquals(100, limitedI.skippedStreams().size());
        assertEquals(new TransmissionSequenceNumber(9 + 100), limitedI.newCumulativeTsn());

        var whole = buf.createForwardTsn();
        assertEquals(streams, whole.skippedStreams().size());
        assertEquals(new TransmissionSequenceNumber(9 + streams), whole.newCumulativeTsn());

        // Once the peer acknowledges the limited one, the next one skips the following streams
        buf.handleSack(now(), limited.newCumulativeTsn(), List.of(), false);
        var next = buf.createForwardTsn(100);
        assertEquals(new TransmissionSequenceNumber(9 + 200), next.newCumulativeTsn());
        assertEquals(new StreamId(100), next.skippedStreams().getFirst().streamId());
    }

    @Test
    void forwardTsnReportsSkippedSequenceNumbersPastHalfTheirRange() {
        // SSN 40000 and MID 2^31 + 5 are smaller than 0 in serial arithmetic: the chunk must
        // still name them, the largest abandoned numbers of their stream
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var streamKey = StreamKey.ordered(new StreamId(1));
        for (var i = 0; i < 2; i++) {
            insertLimitedRtx(buf, new DataFragment(streamKey, new StreamSequenceNumber(40_000 + i),
                    new MessageId(0x8000_0005 + i), new FragmentSequenceNumber(0), new PayloadProtocolId(53),
                    bytes("a"), true, true), 0);
        }
        buf.nackAll(now());
        assertTrue(buf.shouldSendForwardTsn());

        var forward = buf.createForwardTsn();
        assertEquals(List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(40_001))),
                forward.skippedStreams());
        var iforward = buf.createIForwardTsn();
        assertEquals(List.of(new SkippedStream.IForwardTsn(streamKey, new MessageId(0x8000_0006))),
                iforward.skippedStreams());
    }

    @Test
    void ackWithGapBlocksFromRfc9260Section334() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), ""));
        insert(buf, seq.ordered(bytes("c"), ""));
        insert(buf, seq.ordered(bytes("d"), ""));
        insert(buf, seq.ordered(bytes("e"), ""));
        insert(buf, seq.ordered(bytes("f"), ""));
        insert(buf, seq.ordered(bytes("g"), ""));
        insert(buf, seq.ordered(bytes("h"), "E"));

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
                buf.chunkStates());

        buf.handleSack(now(), new TransmissionSequenceNumber(12), List.of(new GapAckBlock(2, 3), new GapAckBlock(5, 5)), false);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(17), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void measureRtt() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        var now = now();

        buf.insert(new OutgoingMessageId(1), seq.ordered(bytes("a"), "BE"), now, 0xFFFF,
                noExpiry(), null);
        var tsn = Objects.requireNonNull(buf.insert(
                new OutgoingMessageId(2),
                seq.ordered(bytes("b"), "BE"),
                now.plus(Duration.ofMillis(1)),
                0xFFFF, // u16::MAX
                noExpiry(),
                null));
        buf.insert(
                new OutgoingMessageId(3),
                seq.ordered(bytes("c"), "BE"),
                now.plus(Duration.ofMillis(2)),
                0xFFFF, // u16::MAX
                noExpiry(),
                null);

        var duration = Objects.requireNonNull(
                buf.measureRtt(now.plus(Duration.ofMillis(123)), tsn));
        assertEquals(Duration.ofMillis(122), duration);
    }

    @Test
    void mustRetransmitBeforeGettingNackedAgain() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        for (var i = 10; i <= 20; i++) {
            var flags = switch (i) {
                case 10 -> "B";
                case 20 -> "E";
                default -> "";
            };
            insertLimitedRtx(buf, seq.ordered(bytes("a"), flags), /* maxRetransmissions */ 1);
        }

        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false);
        assertFalse(buf.hasDataToBeRetransmitted());

        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 3)), false);
        assertFalse(buf.hasDataToBeRetransmitted());

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);
        assertTrue(ack.hasPacketLoss);
        assertTrue(buf.hasDataToBeRetransmitted());

        // Don't call drainChunksToRetransmit yet: simulate that the congestion window
        // doesn't allow it to be retransmitted yet. It does however get more SACKs indicating
        // packet loss.

        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 5)), false);
        assertTrue(buf.hasDataToBeRetransmitted());
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 6)), false);
        assertTrue(buf.hasDataToBeRetransmitted());
        ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 7)), false);
        assertFalse(ack.hasPacketLoss);
        assertTrue(buf.hasDataToBeRetransmitted());

        // Now it's retransmitted.
        var chunks = buf.drainChunksToFastRetransmit(now(), 1000);
        assertEquals(List.of(new TransmissionSequenceNumber(10)), chunks.stream().map(SentChunk::tsn).toList());
        assertTrue(buf.drainChunksToRetransmit(now(), 1000).isEmpty());

        // SACKs that only newly ack chunks sent before the retransmission don't count as miss
        // indications, see `sacksPredatingRetransmissionAreNotMissIndications`. So send more data
        // after the retransmission (TSN 21..23).
        for (var i = 21; i <= 23; i++) {
            insertLimitedRtx(buf, seq.ordered(bytes("a"), ""), /* maxRetransmissions */ 1);
        }

        // And obviously lost, as it will get NACKed and abandoned.
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 12)), false);
        assertFalse(buf.hasDataToBeRetransmitted());
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 13)), false);
        assertFalse(buf.hasDataToBeRetransmitted());
        ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 14)), false);
        assertTrue(ack.hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
    }

    @Test
    void sacksPredatingRetransmissionAreNotMissIndications() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        // TSN 10..30 are sent in a burst, and TSN 10 is lost.
        for (var i = 10; i <= 30; i++) {
            insert(buf, seq.ordered(bytes("a"), "BE"));
        }

        // The SACKs for TSN 11, 12 and 13 result in TSN 10 being fast retransmitted.
        var cumulativeTsnAck = new TransmissionSequenceNumber(9);
        assertFalse(buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, 2)), false).hasPacketLoss);
        assertFalse(buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, 3)), false).hasPacketLoss);
        assertTrue(buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, 4)), false).hasPacketLoss);
        assertEquals(List.of(new TransmissionSequenceNumber(10)),
                buf.drainChunksToFastRetransmit(now(), 1000).stream().map(SentChunk::tsn).toList());
        assertFalse(buf.hasDataToBeRetransmitted());

        // The receiver will continue to receive TSN 14..30, which were all sent before the
        // retransmission of TSN 10 could have reached it. The SACKs for those still report TSN 10
        // as missing, but they can't be used as evidence that the retransmission was lost.
        for (var end = 5; end <= 21; end++) {
            var ack = buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, end)), true);
            assertFalse(ack.hasPacketLoss, "gap ack block end=" + end);
            assertFalse(buf.hasDataToBeRetransmitted(), "gap ack block end=" + end);
        }

        // New data (TSN 31..33) is sent after the retransmission. SACKs for these are valid miss
        // indications for the retransmitted TSN 10.
        for (var i = 31; i <= 33; i++) {
            insert(buf, seq.ordered(bytes("a"), "BE"));
        }
        assertFalse(buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, 22)), true).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
        assertFalse(buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, 23)), true).hasPacketLoss);
        assertFalse(buf.hasDataToBeRetransmitted());
        assertTrue(buf.handleSack(now(), cumulativeTsnAck, List.of(new GapAckBlock(2, 24)), true).hasPacketLoss);
        // It is fast retransmitted again, even though in fast recovery.
        assertEquals(List.of(new TransmissionSequenceNumber(10)),
                buf.drainChunksToFastRetransmit(now(), 1000).stream().map(SentChunk::tsn).toList());
    }

    @Test
    void lifecyleReturnsAckedItemsInAckInfo() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("a"), "BE"),
                now(),
                0xFFFF, // u16::MAX
                noExpiry(),
                new LifecycleId(42));
        buf.insert(
                new OutgoingMessageId(2),
                seq.ordered(bytes("b"), "BE"),
                now(),
                0xFFFF, // u16::MAX
                noExpiry(),
                new LifecycleId(43));
        buf.insert(
                new OutgoingMessageId(3),
                seq.ordered(bytes("c"), "BE"),
                now(),
                0xFFFF, // u16::MAX
                noExpiry(),
                new LifecycleId(44));

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(11), List.of(), false);
        assertEquals(List.of(new LifecycleId(42), new LifecycleId(43)), ack.ackedLifecycleIds);

        ack = buf.handleSack(now(), new TransmissionSequenceNumber(12), List.of(), false);
        assertEquals(List.of(new LifecycleId(44)), ack.ackedLifecycleIds);
    }

    @Test
    void lifecycleReturnsAbandonedNackedThreeTimes() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("a"), "B"),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                null);
        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("b"), ""),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                null);
        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("c"), ""),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                null);
        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("d"), "E"),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                new LifecycleId(42));

        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false);
        assertFalse(buf.hasDataToBeRetransmitted());

        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 3)), false);
        assertFalse(buf.hasDataToBeRetransmitted());

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);
        assertTrue(ack.hasPacketLoss);
        assertTrue(ack.abandonedLifecycleIds.isEmpty());

        assertTrue(buf.shouldSendForwardTsn());
        var fwd = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(13), fwd.newCumulativeTsn());

        ack = buf.handleSack(now(), new TransmissionSequenceNumber(13), List.of(), false);
        assertFalse(ack.hasPacketLoss);
        assertEquals(List.of(new LifecycleId(42)), ack.abandonedLifecycleIds);
    }

    @Test
    void lifecycleReturnsAbandonedAfterT3rtxExpired() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("a"), "B"),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                null);
        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("b"), ""),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                null);
        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("c"), ""),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                null);
        buf.insert(
                new OutgoingMessageId(1),
                seq.ordered(bytes("d"), "E"),
                now(),
                /* maxRetransmissions */ 0,
                noExpiry(),
                new LifecycleId(42));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.IN_FLIGHT),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.IN_FLIGHT)),
                buf.chunkStates());

        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);
        assertFalse(buf.hasDataToBeRetransmitted());

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED)),
                buf.chunkStates());

        // T3-rtx triggered.
        buf.nackAll(now());

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED)),
                buf.chunkStates());

        // This will generate a FORWARD-TSN, which is acked
        assertTrue(buf.shouldSendForwardTsn());
        var fwd = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(13), fwd.newCumulativeTsn());

        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(13), List.of(), false);
        assertFalse(ack.hasPacketLoss);
        assertEquals(List.of(new LifecycleId(42)), ack.abandonedLifecycleIds);
    }

    @Test
    void generatesForwardTsnUntilNextStreamResetTsn() {
        // This test generates:
        // * Stream 1: TSN 10, 11, 12 <RESET>
        // * Stream 2: TSN 13, 14 <RESET>
        // * Stream 3: TSN 15, 16
        //
        // Then it expires chunk 12-15, and ensures that the generated FORWARD-TSN only includes up
        // till TSN 12 until the cum ack TSN has reached 12, and then 13 and 14 are included, and
        // then after the cum ack TSN has reached 14, then 15 is included.
        //
        // What it shouldn't do, is to generate a FORWARD-TSN directly at the start with new
        // TSN=15, and setting [(sid=1, ssn=44), (sid=2, ssn=46), (sid=3, ssn=47)], because that
        // will confuse the receiver at TSN=17, receiving SID=1, SSN=0 (it's reset!), expecting
        // SSN to be 45.
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new ChunkGenerator();

        // TSN 10-12
        seq.addLimitedRtx(buf, new StreamId(1), "a", "BE", 0);
        seq.addLimitedRtx(buf, new StreamId(1), "b", "BE", 0);
        seq.addLimitedRtx(buf, new StreamId(1), "c", "BE", 0);
        buf.beginResetStreams();

        // TSN 13, 14
        seq.addLimitedRtx(buf, new StreamId(2), "d", "BE", 0);
        seq.addLimitedRtx(buf, new StreamId(2), "e", "BE", 0);
        buf.beginResetStreams();

        // TSN 15, 16
        seq.addLimitedRtx(buf, new StreamId(3), "f", "BE", 0);
        assertEquals(new TransmissionSequenceNumber(16), seq.add(buf, new StreamId(3), "g", "BE"));

        assertFalse(buf.shouldSendForwardTsn());
        buf.handleSack(now(), new TransmissionSequenceNumber(11), List.of(), false);
        buf.nackAll(now());

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.TO_BE_RETRANSMITTED)),
                buf.chunkStates());

        assertTrue(buf.shouldSendForwardTsn());
        var fwd = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(12), fwd.newCumulativeTsn());
        assertEquals(List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(2))),
                fwd.skippedStreams());

        // Ack 12, allowing a FORWARD-TSN that spans to TSN=14 to be created.
        buf.handleSack(now(), new TransmissionSequenceNumber(12), List.of(), false);
        assertTrue(buf.shouldSendForwardTsn());
        fwd = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(14), fwd.newCumulativeTsn());
        assertEquals(List.of(new SkippedStream.ForwardTsn(new StreamId(2), new StreamSequenceNumber(1))),
                fwd.skippedStreams());

        // Ack 13, allowing a FORWARD-TSN that spans to TSN=14 to be created.
        buf.handleSack(now(), new TransmissionSequenceNumber(13), List.of(), false);
        assertTrue(buf.shouldSendForwardTsn());
        fwd = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(14), fwd.newCumulativeTsn());
        assertEquals(List.of(new SkippedStream.ForwardTsn(new StreamId(2), new StreamSequenceNumber(1))),
                fwd.skippedStreams());

        // Ack 14, allowing a FORWARD-TSN that spans to TSN=15 to be created.
        buf.handleSack(now(), new TransmissionSequenceNumber(14), List.of(), false);
        assertTrue(buf.shouldSendForwardTsn());
        fwd = buf.createForwardTsn();
        assertEquals(new TransmissionSequenceNumber(15), fwd.newCumulativeTsn());
        assertEquals(List.of(new SkippedStream.ForwardTsn(new StreamId(3), new StreamSequenceNumber(0))),
                fwd.skippedStreams());

        // Ack 15, nothing more will be skipped.
        buf.handleSack(now(), new TransmissionSequenceNumber(15), List.of(), false);
        assertFalse(buf.shouldSendForwardTsn());
    }

    @Test
    void fastRecoveryIncrementsNackCountWhenCumulativeTsnAdvances() {
        // This test verifies that the Fast Recovery retransmission rules are correctly applied
        // when the Cumulative TSN Ack point advances. RFC 9260 Section 7.2.4: "If an endpoint is
        // in Fast Recovery and a SACK arrives that advances the Cumulative TSN Ack Point, the
        // miss indications are incremented for all TSNs reported missing in the SACK."

        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        for (var i = 10; i <= 16; i++) {
            insert(buf, seq.ordered(bytes("abc"), "BE"));
        }

        // SACK 1: Cumulative Ack = 10. Gap blocks for 12, 14, 16.
        // Missing: 11, 13, 15.
        // This marks 12, 14, 16 as Acked.
        // TSNs 11, 13, 15 get their 1st miss indication each.
        var gab1 = List.of(
                new GapAckBlock(2, 2), // TSN 12
                new GapAckBlock(4, 4), // TSN 14
                new GapAckBlock(6, 6)); // TSN 16
        buf.handleSack(now(), new TransmissionSequenceNumber(10), gab1, /* isInFastRecovery= */ false);

        // SACK 2: Cumulative Ack advances to 11. Same gap blocks (12, 14, 16).
        // Endpoint is now in Fast Recovery (is_in_fast_recovery = true). Because the Cumulative
        // TSN Ack Point advanced from 10 to 11, 13 and 15 should get their 2nd miss indication.
        var gab2 = List.of(
                new GapAckBlock(1, 1), // TSN 12
                new GapAckBlock(3, 3), // TSN 14
                new GapAckBlock(5, 5)); // TSN 16
        buf.handleSack(now(), new TransmissionSequenceNumber(11), gab2, /* isInFastRecovery= */ true);

        // SACK 3: Cumulative Ack advances to 12.
        // Note: TSN 12 was already acked via gap block, so this just advances the Cumulative Ack.
        // 13 and 15 should get their 3rd miss indication and trigger retransmission.
        var gab3 = List.of(
                new GapAckBlock(2, 2), // TSN 14
                new GapAckBlock(4, 4)); // TSN 16
        buf.handleSack(now(), new TransmissionSequenceNumber(12), gab3, /* isInFastRecovery= */ true);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(15), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(16), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void rttIsMeasuredEvenIfQueuedForRetransmission() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var generator = new ChunkGenerator();

        // ChunkGenerator uses SocketTime::zero().
        generator.add(buf, new StreamId(1), "a", "BE"); // TSN 10
        generator.add(buf, new StreamId(1), "b", "BE"); // TSN 11
        generator.add(buf, new StreamId(1), "c", "BE"); // TSN 12
        generator.add(buf, new StreamId(1), "d", "BE"); // TSN 13
        generator.add(buf, new StreamId(1), "e", "BE"); // TSN 14

        // Nack three times to trigger fast retransmit.
        buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(new GapAckBlock(2, 2)), false);
        buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(new GapAckBlock(2, 3)), false);
        buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(new GapAckBlock(2, 4)), false);
        assertTrue(buf.hasDataToBeRetransmitted());

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED)),
                buf.chunkStates());

        // Before TSN 11 is retransmitted, it's acked, and that should work.
        var t1 = SocketTime.zero().plus(Duration.ofMillis(500));
        assertEquals(Duration.ofMillis(500), buf.measureRtt(t1, new TransmissionSequenceNumber(11)));
    }

    @Test
    void expiresChunksQueuedForRetransmission() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var generator = new DataSequencer(new StreamId(1));

        // Insert two chunks with short TTLs, and three normal.
        var now = SocketTime.zero();
        var expiry = now.plus(Duration.ofMillis(100));
        buf.insert(new OutgoingMessageId(1), generator.ordered(bytes("a"), "BE"), now, 1, expiry,
                null); // TSN 10
        buf.insert(new OutgoingMessageId(2), generator.ordered(bytes("b"), "BE"), now, 1, expiry,
                null); // TSN 11
        buf.insert(new OutgoingMessageId(3), generator.ordered(bytes("c"), "BE"), now, 1,
                noExpiry(), null); // TSN 12
        buf.insert(new OutgoingMessageId(4), generator.ordered(bytes("d"), "BE"), now, 1,
                noExpiry(), null); // TSN 13
        buf.insert(new OutgoingMessageId(5), generator.ordered(bytes("e"), "BE"), now, 1,
                noExpiry(), null); // TSN 14

        // Ack 9, 12-14, three times, to trigger retransmission.
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(3, 3)), false);
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(3, 4)), false);
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(3, 5)), false);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED)),
                buf.chunkStates());

        // Before chunks were retransmitted, time passed which expired them.
        buf.expireOutstandingChunks(now.plus(Duration.ofMillis(200)));

        // Verify BOTH chunks were abandoned.
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(14), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void doesNotDoubleCountBytesWhenAbandonedChunkIsReacked() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var generator = new DataSequencer(new StreamId(1));
        var chunkSize = roundUpTo4(DATA_CHUNK_HEADER_SIZE + 1);

        // Insert first message (TSN 10, 11) with a short expiry.
        var now = SocketTime.zero();
        var expiry = now.plus(Duration.ofMillis(100));
        buf.insert(new OutgoingMessageId(1), generator.ordered(bytes("a"), "B"), now, 0, expiry,
                null);
        buf.insert(new OutgoingMessageId(1), generator.ordered(bytes("b"), "E"), now, 0, expiry,
                null);
        // Insert second message (TSN 12, 13) with no expiry.
        buf.insert(new OutgoingMessageId(2), generator.ordered(bytes("c"), "B"), now, 1,
                noExpiry(), null);
        buf.insert(new OutgoingMessageId(2), generator.ordered(bytes("d"), "E"), now, 1,
                noExpiry(), null);

        // Ack TSN=9,11,13: 11 and 13 are newly acked, reflected in bytes_acked.
        var ack1 = buf.handleSack(now(), new TransmissionSequenceNumber(9),
                List.of(new GapAckBlock(2, 2), new GapAckBlock(4, 4)), false);
        assertEquals(2, ack1.payloadBytesAcked);
        assertEquals(chunkSize * 2, ack1.packetBytesAcked);

        // Advance time to expire the first message.
        buf.expireOutstandingChunks(now.plus(Duration.ofMillis(200)));

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(12), ChunkState.NACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(13), ChunkState.ACKED)),
                buf.chunkStates());

        // Receive a SACK advancing the Cumulative TSN to 13.
        var ack2 = buf.handleSack(now(), new TransmissionSequenceNumber(13), List.of(), false);

        // Only TSN 10 and 12 should be counted as "newly acked" bytes.
        assertEquals(2, ack2.payloadBytesAcked);
        assertEquals(chunkSize * 2, ack2.packetBytesAcked);
    }

    @Test
    void placeholderFragmentDoesNotContributeToBytesAcked() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        // TSN=10 is the first fragment of a message that is not finished (missing the 'E' flag).
        buf.insert(MESSAGE_ID, seq.ordered(bytes("a"), "B"), now(), 0, noExpiry(), null);

        // Abandon the message, which adds a placeholder fragment (TSN=11).
        buf.nackAll(now());

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(9), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(10), ChunkState.ABANDONED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(11), ChunkState.ABANDONED)),
                buf.chunkStates());

        // A FORWARD-TSN is sent, which is then acked with TSN=11.
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(11), List.of(), false);

        // Only the actual data (TSN 10) should contribute to bytes_acked, not TSN=11.
        assertEquals(1, ack.payloadBytesAcked);
        var expectedSize = roundUpTo4(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1));
        assertEquals(expectedSize, ack.packetBytesAcked);
    }

    @Test
    void rttNotMeasuredForGapAckedTsns() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var generator = new ChunkGenerator();
        var t0 = now();

        // 1. Send TSN 10..16.
        generator.add(buf, new StreamId(1), "a", "BE"); // TSN 10
        generator.add(buf, new StreamId(1), "b", "BE"); // TSN 11
        generator.add(buf, new StreamId(1), "c", "BE"); // TSN 12
        generator.add(buf, new StreamId(1), "d", "BE"); // TSN 13
        generator.add(buf, new StreamId(1), "e", "BE"); // TSN 14

        // 2. TSN 12 is gap-acked early.
        buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(new GapAckBlock(2, 2)), false);

        // 3. Trigger Fast Retransmit for TSN 11 by 3 miss indications.
        buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(new GapAckBlock(2, 3)), false);
        buf.handleSack(now(), new TransmissionSequenceNumber(10), List.of(new GapAckBlock(2, 4)), false);

        assertTrue(buf.hasDataToBeFastRetransmitted());

        // Retransmit TSN 11 at T1.
        var t1 = t0.plus(Duration.ofMillis(100));
        var chunks = buf.drainChunksToFastRetransmit(t1, 1000);
        assertEquals(new TransmissionSequenceNumber(11), chunks.get(0).tsn());

        // 4. A SACK finally arrives at T2 that moves the Cumulative TSN Ack to 12.
        var t2 = t0.plus(Duration.ofMillis(500));

        // For TSN 12: Even though the cumulative ACK just reached it, it was
        // previously gap-acked and should not be used for RTT measurements.
        assertNull(buf.measureRtt(t2, new TransmissionSequenceNumber(12)));

        // For TSN 11: It was just retransmitted, so num_retransmissions > 0.
        // It should also return None (Karn's algorithm).
        assertNull(buf.measureRtt(t2, new TransmissionSequenceNumber(11)));
    }

    @Test
    void testAckedChunkIsRemovedFromFastRetransmit() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        // Insert chunks 10, 11, 12, 13, 14
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), ""));
        insert(buf, seq.ordered(bytes("c"), ""));
        insert(buf, seq.ordered(bytes("d"), ""));
        insert(buf, seq.ordered(bytes("e"), "E"));

        // Nack TSN 10 three consecutive times using Gap Ack Blocks
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 2)), false);
        buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 3)), false);
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(9), List.of(new GapAckBlock(2, 4)), false);

        assertTrue(ack.hasPacketLoss);
        assertTrue(buf.hasDataToBeRetransmitted());

        // Acknowledge all chunks: the delayed packet arrived.
        buf.handleSack(now(), new TransmissionSequenceNumber(14), List.of(), false);

        // There are no chunks marked for retransmissions.
        assertTrue(buf.drainChunksToFastRetransmit(now(), 1000).isEmpty());
        assertTrue(buf.drainChunksToRetransmit(now(), 1000).isEmpty());
    }

    @Test
    void testGapAckBlockBeyondHighestOutstandingDoesNotPanic() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        // Insert TSN 10, 11, 12, 13
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), ""));
        insert(buf, seq.ordered(bytes("c"), ""));
        insert(buf, seq.ordered(bytes("d"), "E"));

        // Ack TSN 11, 15 (which is not sent yet, so malformed).
        var gab = List.of(new GapAckBlock(4, 4));
        buf.handleSack(now(), new TransmissionSequenceNumber(11), gab, true);
    }

    @Test
    void testOldSackWithGapBlocksDoesNotPanic() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));

        // Insert TSN 10, 11, 12, 13.
        insert(buf, seq.ordered(bytes("a"), "B"));
        insert(buf, seq.ordered(bytes("b"), ""));
        insert(buf, seq.ordered(bytes("c"), ""));
        insert(buf, seq.ordered(bytes("d"), "E"));

        // Ack everything up to TSN 13.
        buf.handleSack(now(), new TransmissionSequenceNumber(13), List.of(), false);

        // Insert TSN 14, 15.
        insert(buf, seq.ordered(bytes("e"), "B"));
        insert(buf, seq.ordered(bytes("f"), "E"));

        // Assume a valid (but old) SACK is received, acking TSN 5, 15.
        var gab = List.of(new GapAckBlock(10, 10));
        buf.handleSack(now(), new TransmissionSequenceNumber(5), gab, false);
    }

    @Test
    void testMalformedSackDoesNotPanic() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(0xFFFFFFFF)); // u32::MAX

        // This shouldn't panic.
        var isInFastRecovery = true;
        buf.handleSack(now(), new TransmissionSequenceNumber(Integer.MAX_VALUE - 1), // u32::MAX / 2 - 1
                List.of(new GapAckBlock(2, 2)), isInFastRecovery);
    }

    @Test
    void acksAndNacksAcrossSignedTsnWrapBoundary() {
        // Regression test for the serial (RFC 1982) TSN ordering of the TreeSet<TransmissionSequenceNumber>
        // retransmission sets: a window of live TSNs spanning the 2^31 boundary
        // (0x7FFFFFFF -> 0x80000000), where a signed comparison would order the TSNs wrongly.
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(0x7FFFFFFE));
        var seq = new DataSequencer(new StreamId(1));

        insert(buf, seq.ordered(bytes("a"), "B")); // TSN 0x7FFFFFFF
        insert(buf, seq.ordered(bytes("b"), "")); // TSN 0x80000000
        insert(buf, seq.ordered(bytes("c"), "")); // TSN 0x80000001
        insert(buf, seq.ordered(bytes("d"), "E")); // TSN 0x80000002

        assertEquals(new TransmissionSequenceNumber(0x80000002), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(0x80000003), buf.nextTsn());

        // Nack TSN 0x7FFFFFFF three times, with growing gap ack blocks acking TSNs on the
        // other side of the wrap.
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(0x7FFFFFFE), List.of(new GapAckBlock(2, 2)), false)
                .hasPacketLoss);
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(0x7FFFFFFE), List.of(new GapAckBlock(2, 3)), false)
                .hasPacketLoss);
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(0x7FFFFFFE), List.of(new GapAckBlock(2, 4)), false);
        assertTrue(ack.hasPacketLoss);
        assertEquals(new TransmissionSequenceNumber(0x80000002), ack.highestTsnAcked);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x7FFFFFFE), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x7FFFFFFF), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x80000000), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x80000001), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x80000002), ChunkState.ACKED)),
                buf.chunkStates());

        // The chunk right below the wrap is fast retransmitted.
        assertTrue(buf.hasDataToBeFastRetransmitted());
        var chunks = buf.drainChunksToFastRetransmit(now(), 1000);
        assertEquals(List.of(new TransmissionSequenceNumber(0x7FFFFFFF)), chunks.stream().map(SentChunk::tsn).toList());
        assertTrue(buf.drainChunksToRetransmit(now(), 1000).isEmpty());
        assertFalse(buf.hasDataToBeRetransmitted());

        // The cumulative TSN ack finally advances across the wrap, acking everything.
        ack = buf.handleSack(now(), new TransmissionSequenceNumber(0x80000002), List.of(), false);
        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertTrue(buf.isEmpty());
        assertEquals(new TransmissionSequenceNumber(0x80000002), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(0x80000003), buf.nextTsn());
        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(0x80000002), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void acksAndNacksAcrossUnsignedTsnWrapBoundary() {
        // Same scenario as acksAndNacksAcrossSignedTsnWrapBoundary, with the window spanning the
        // unsigned wrap (0xFFFFFFFF -> 0x00000000), where a plain unsigned comparison would order
        // the TSNs wrongly.
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(0xFFFFFFFE));
        var seq = new DataSequencer(new StreamId(1));

        insert(buf, seq.ordered(bytes("a"), "B")); // TSN 0xFFFFFFFF
        insert(buf, seq.ordered(bytes("b"), "")); // TSN 0x00000000
        insert(buf, seq.ordered(bytes("c"), "")); // TSN 0x00000001
        insert(buf, seq.ordered(bytes("d"), "E")); // TSN 0x00000002

        assertEquals(new TransmissionSequenceNumber(0x00000002), buf.highestOutstandingTsn());
        assertEquals(new TransmissionSequenceNumber(0x00000003), buf.nextTsn());

        // Nack TSN 0xFFFFFFFF three times, with growing gap ack blocks acking TSNs on the
        // other side of the wrap.
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(0xFFFFFFFE), List.of(new GapAckBlock(2, 2)), false)
                .hasPacketLoss);
        assertFalse(buf.handleSack(now(), new TransmissionSequenceNumber(0xFFFFFFFE), List.of(new GapAckBlock(2, 3)), false)
                .hasPacketLoss);
        var ack = buf.handleSack(now(), new TransmissionSequenceNumber(0xFFFFFFFE), List.of(new GapAckBlock(2, 4)), false);
        assertTrue(ack.hasPacketLoss);
        assertEquals(new TransmissionSequenceNumber(0x00000002), ack.highestTsnAcked);

        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(0xFFFFFFFE), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0xFFFFFFFF), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x00000000), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x00000001), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x00000002), ChunkState.ACKED)),
                buf.chunkStates());

        // The chunk right below the wrap is fast retransmitted.
        assertTrue(buf.hasDataToBeFastRetransmitted());
        var chunks = buf.drainChunksToFastRetransmit(now(), 1000);
        assertEquals(List.of(new TransmissionSequenceNumber(0xFFFFFFFF)), chunks.stream().map(SentChunk::tsn).toList());
        assertTrue(buf.drainChunksToRetransmit(now(), 1000).isEmpty());
        assertFalse(buf.hasDataToBeRetransmitted());

        // The cumulative TSN ack finally advances across the wrap, acking everything.
        ack = buf.handleSack(now(), new TransmissionSequenceNumber(0x00000002), List.of(), false);
        assertEquals(1, ack.payloadBytesAcked);
        assertEquals(DATA_CHUNK_HEADER_SIZE + roundUpTo4(1), ack.packetBytesAcked);
        assertTrue(buf.isEmpty());
        assertEquals(new TransmissionSequenceNumber(0x00000002), buf.lastCumulativeAckedTsn());
        assertEquals(new TransmissionSequenceNumber(0x00000003), buf.nextTsn());
        assertEquals(List.of(new ChunkStateEntry(new TransmissionSequenceNumber(0x00000002), ChunkState.ACKED)),
                buf.chunkStates());
    }

    @Test
    void retransmitSetDrainsInSerialOrderAcrossSignedTsnWrap() {
        // Pins the TreeSet<TransmissionSequenceNumber> iteration order across the 2^31 wrap: TSN 0x7FFFFFFE must drain
        // before TSN 0x80000000, even though the latter is smaller as a signed integer.
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(0x7FFFFFFD));
        var seq = new DataSequencer(new StreamId(1));

        insert(buf, seq.ordered(bytes("a"), "B")); // TSN 0x7FFFFFFE
        insert(buf, seq.ordered(bytes("b"), "")); // TSN 0x7FFFFFFF
        insert(buf, seq.ordered(bytes("c"), "")); // TSN 0x80000000
        insert(buf, seq.ordered(bytes("d"), "E")); // TSN 0x80000001

        // T3-rtx expires: everything is queued for (normal) retransmission.
        buf.nackAll(now());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x7FFFFFFD), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x7FFFFFFE), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x7FFFFFFF), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x80000000), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x80000001), ChunkState.TO_BE_RETRANSMITTED)),
                buf.chunkStates());

        // Each chunk occupies roundUpTo4(header + 1) bytes, so this fits exactly two chunks,
        // which must be the two lowest TSNs in serial order, the ones below the wrap.
        var first = buf.drainChunksToRetransmit(
                now(), 2 * (DATA_CHUNK_HEADER_SIZE + roundUpTo4(1)));
        assertEquals(List.of(new TransmissionSequenceNumber(0x7FFFFFFE), new TransmissionSequenceNumber(0x7FFFFFFF)),
                first.stream().map(SentChunk::tsn).toList());

        assertTrue(buf.hasDataToBeRetransmitted());
        var second = buf.drainChunksToRetransmit(now(), 1000);
        assertEquals(List.of(new TransmissionSequenceNumber(0x80000000), new TransmissionSequenceNumber(0x80000001)),
                second.stream().map(SentChunk::tsn).toList());
        assertFalse(buf.hasDataToBeRetransmitted());
    }

    @Test
    void retransmitSetDrainsInSerialOrderAcrossUnsignedTsnWrap() {
        // Pins the TreeSet<TransmissionSequenceNumber> iteration order across the unsigned wrap: TSN 0xFFFFFFFE must
        // drain before TSN 0x00000000, even though it is larger as an unsigned integer.
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(0xFFFFFFFD));
        var seq = new DataSequencer(new StreamId(1));

        insert(buf, seq.ordered(bytes("a"), "B")); // TSN 0xFFFFFFFE
        insert(buf, seq.ordered(bytes("b"), "")); // TSN 0xFFFFFFFF
        insert(buf, seq.ordered(bytes("c"), "")); // TSN 0x00000000
        insert(buf, seq.ordered(bytes("d"), "E")); // TSN 0x00000001

        // T3-rtx expires: everything is queued for (normal) retransmission.
        buf.nackAll(now());
        assertEquals(
                List.of(
                        new ChunkStateEntry(new TransmissionSequenceNumber(0xFFFFFFFD), ChunkState.ACKED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0xFFFFFFFE), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0xFFFFFFFF), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x00000000), ChunkState.TO_BE_RETRANSMITTED),
                        new ChunkStateEntry(new TransmissionSequenceNumber(0x00000001), ChunkState.TO_BE_RETRANSMITTED)),
                buf.chunkStates());

        // Each chunk occupies roundUpTo4(header + 1) bytes, so this fits exactly two chunks,
        // which must be the two lowest TSNs in serial order, the ones below the wrap.
        var first = buf.drainChunksToRetransmit(
                now(), 2 * (DATA_CHUNK_HEADER_SIZE + roundUpTo4(1)));
        assertEquals(List.of(new TransmissionSequenceNumber(0xFFFFFFFE), new TransmissionSequenceNumber(0xFFFFFFFF)),
                first.stream().map(SentChunk::tsn).toList());

        assertTrue(buf.hasDataToBeRetransmitted());
        var second = buf.drainChunksToRetransmit(now(), 1000);
        assertEquals(List.of(new TransmissionSequenceNumber(0x00000000), new TransmissionSequenceNumber(0x00000001)),
                second.stream().map(SentChunk::tsn).toList());
        assertFalse(buf.hasDataToBeRetransmitted());
    }

    /**
     * The chunks outstanding in the two allocation tests below, a window a bulk transfer reaches.
     */
    private static final int WINDOW = 1_024;

    /**
     * The most one SACK may allocate while it acks or nacks nothing that is kept: its
     * {@code AckInfo} and a few iterators, nothing per TSN it walks (a TSN per chunk of the window
     * would be 16 KB).
     */
    private static final long MAX_BYTES_PER_SACK = 1_024;

    private static OutstandingData fullWindow() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, new TransmissionSequenceNumber(9));
        var seq = new DataSequencer(new StreamId(1));
        for (var i = 0; i < WINDOW; i++) {
            insert(buf, seq.ordered(bytes("a"), "BE"));
        }
        return buf;
    }

    @Test
    void repeatedGapAckBlockAllocatesNothingPerAckedTsn() {
        var buf = fullWindow();
        // TSN 10 is missing; one block acks the other 1,023, as every SACK does until 10 arrives.
        var cumulativeTsnAck = new TransmissionSequenceNumber(9);
        var gab = List.of(new GapAckBlock(2, WINDOW));
        for (var i = 0; i < 20_000; i++) {
            buf.handleSack(now(), cumulativeTsnAck, gab, false);
        }
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        var rounds = 2_000;
        var before = threads.getCurrentThreadAllocatedBytes();
        for (var i = 0; i < rounds; i++) {
            buf.handleSack(now(), cumulativeTsnAck, gab, false);
        }
        var perSack = (threads.getCurrentThreadAllocatedBytes() - before) / rounds;
        assertTrue(perSack <= MAX_BYTES_PER_SACK, "a SACK with one gap ack block allocated " + perSack + " bytes");
        assertEquals(1, buf.unackedItems());
    }

    @Test
    void nackedRangeAllocatesNothingPerNackedTsn() {
        var buf = fullWindow();
        var cumulativeTsnAck = new TransmissionSequenceNumber(9);
        // The first three SACKs queue every chunk that stays missing for retransmission, so the
        // measured ones walk them with nothing to keep.
        var warmup = 4;
        var rounds = 500;
        var blocks = new java.util.ArrayList<List<GapAckBlock>>();
        for (var i = 0; i < warmup + rounds; i++) {
            // Each SACK newly acks one more TSN from the top, so it nacks everything below it.
            blocks.add(List.of(new GapAckBlock(WINDOW - i, WINDOW)));
        }
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        var before = 0L;
        for (var i = 0; i < warmup + rounds; i++) {
            if (i == warmup) {
                before = threads.getCurrentThreadAllocatedBytes();
            }
            buf.handleSack(now(), cumulativeTsnAck, blocks.get(i), false);
        }
        var perSack = (threads.getCurrentThreadAllocatedBytes() - before) / rounds;
        assertTrue(perSack <= MAX_BYTES_PER_SACK, "a SACK that nacks a range allocated " + perSack + " bytes");
    }

    private static TransmissionSequenceNumber tsn(int value) {
        return new TransmissionSequenceNumber(value);
    }

    private static List<TransmissionSequenceNumber> tsnsOf(List<SentChunk> chunks) {
        return chunks.stream().map(SentChunk::tsn).toList();
    }

    private static List<ChunkStateEntry> states(Object... tsnAndState) {
        var states = new java.util.ArrayList<ChunkStateEntry>();
        for (var i = 0; i < tsnAndState.length; i += 2) {
            states.add(new ChunkStateEntry(tsn((Integer) tsnAndState[i]), (ChunkState) tsnAndState[i + 1]));
        }
        return states;
    }

    private static void insertExpiring(OutstandingData buf, int messageId, DataFragment data,
                                       SocketTime expiresAt) {
        buf.insert(new OutgoingMessageId(messageId), data, now(), 0xFFFF, expiresAt, null);
    }

    @Test
    void expiresChunkBeforeRetransmittingWhenBehindNonExpiredChunk() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));

        // TSN 10 is reliable (never expires).
        insertExpiring(buf, 1, seq.ordered(bytes("a"), "BE"), noExpiry());
        // TSN 11 and 12 have a limited lifetime.
        insertExpiring(buf, 2, seq.ordered(bytes("b"), "B"), expiry);
        insertExpiring(buf, 2, seq.ordered(bytes("c"), "E"), expiry);

        buf.nackAll(now());

        // `expireOutstandingChunks` stops at the first non-expired chunk (TSN 10).
        buf.expireOutstandingChunks(expiry);
        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.TO_BE_RETRANSMITTED,
                11, ChunkState.TO_BE_RETRANSMITTED, 12, ChunkState.TO_BE_RETRANSMITTED), buf.chunkStates());

        // When extracting chunks for retransmission, TSN 11 and 12 are expired and abandoned
        // instead of being retransmitted.
        assertEquals(List.of(tsn(10)), tsnsOf(buf.drainChunksToRetransmit(expiry, 1000)));
        assertFalse(buf.hasUnsentMessagesToDiscard());
        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.IN_FLIGHT,
                11, ChunkState.ABANDONED, 12, ChunkState.ABANDONED), buf.chunkStates());
        assertFalse(buf.shouldSendForwardTsn());

        // Once TSN 10 is acknowledged, FORWARD-TSN can be sent for TSN 11 and 12.
        buf.handleSack(expiry, tsn(10), List.of(), false);
        assertTrue(buf.shouldSendForwardTsn());
        assertEquals(tsn(12), buf.createForwardTsn().newCumulativeTsn());
    }

    @Test
    void expiresChunkOnNackAll() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));

        // TSN 10 is reliable (never expires).
        insertExpiring(buf, 1, seq.ordered(bytes("a"), "BE"), noExpiry());
        // TSN 11 and 12 have a limited lifetime.
        insertExpiring(buf, 2, seq.ordered(bytes("b"), "B"), expiry);
        insertExpiring(buf, 2, seq.ordered(bytes("c"), "E"), expiry);

        buf.nackAll(expiry);

        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.TO_BE_RETRANSMITTED,
                11, ChunkState.ABANDONED, 12, ChunkState.ABANDONED), buf.chunkStates());
        assertFalse(buf.hasUnsentMessagesToDiscard());
    }

    @Test
    void expiresChunkWhenNackedThreeTimes() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));

        // TSN 10 is reliable (never expires).
        insertExpiring(buf, 1, seq.ordered(bytes("a"), "BE"), noExpiry());
        // TSN 11 has a limited lifetime.
        insertExpiring(buf, 2, seq.ordered(bytes("b"), "BE"), expiry);
        // TSN 12, 13, 14 are used to trigger 3 miss indications.
        insertExpiring(buf, 3, seq.ordered(bytes("c"), "BE"), noExpiry());
        insertExpiring(buf, 4, seq.ordered(bytes("d"), "BE"), noExpiry());
        insertExpiring(buf, 5, seq.ordered(bytes("e"), "BE"), noExpiry());

        buf.handleSack(now().plus(Duration.ofMillis(10)), tsn(9), List.of(new GapAckBlock(3, 3)), false);
        buf.handleSack(now().plus(Duration.ofMillis(20)), tsn(9), List.of(new GapAckBlock(3, 4)), false);
        // The third miss indication arrives when TSN 11 has expired.
        buf.handleSack(expiry, tsn(9), List.of(new GapAckBlock(3, 5)), false);

        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.TO_BE_RETRANSMITTED,
                11, ChunkState.ABANDONED, 12, ChunkState.ACKED, 13, ChunkState.ACKED,
                14, ChunkState.ACKED), buf.chunkStates());
        assertEquals(List.of(tsn(10)), tsnsOf(buf.drainChunksToFastRetransmit(expiry, 1000)));
    }

    @Test
    void expiredChunkDoesNotConsumeRetransmissionBudget() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));
        var payload = "x".repeat(100);

        // TSN 10 has a limited lifetime.
        insertExpiring(buf, 1, seq.ordered(bytes(payload), "BE"), expiry);
        // TSN 11 is reliable (never expires).
        insertExpiring(buf, 2, seq.ordered(bytes(payload), "BE"), noExpiry());

        buf.nackAll(now());

        // Budget fits exactly one chunk. TSN 10 should be expired without consuming budget,
        // allowing TSN 11 to be returned.
        var oneChunkBudget = DATA_CHUNK_HEADER_SIZE + payload.length();
        assertEquals(List.of(tsn(11)), tsnsOf(buf.drainChunksToRetransmit(expiry, oneChunkBudget)));
        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.ABANDONED, 11, ChunkState.IN_FLIGHT),
                buf.chunkStates());
    }

    @Test
    void doesNotExpireChunkBeforeExpiryTimestamp() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));

        // TSN 10 is reliable (never expires).
        insertExpiring(buf, 1, seq.ordered(bytes("a"), "BE"), noExpiry());
        // TSN 11 and 12 have a limited lifetime.
        insertExpiring(buf, 2, seq.ordered(bytes("b"), "B"), expiry);
        insertExpiring(buf, 2, seq.ordered(bytes("c"), "E"), expiry);

        buf.nackAll(now());

        // At 1ms before expiry, all three chunks are still valid and returned.
        assertEquals(List.of(tsn(10), tsn(11), tsn(12)),
                tsnsOf(buf.drainChunksToRetransmit(expiry.minus(Duration.ofMillis(1)), 1000)));
    }

    @Test
    void expiresFastRetransmitLeftoverChunkOnNormalRetransmit() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));
        var payload = "x".repeat(100);

        // TSN 10 is reliable (never expires).
        insertExpiring(buf, 1, seq.ordered(bytes(payload), "BE"), noExpiry());
        // TSN 11 has a limited lifetime.
        insertExpiring(buf, 2, seq.ordered(bytes(payload), "BE"), expiry);
        // TSN 12, 13, 14 are used to trigger 3 miss indications.
        insertExpiring(buf, 3, seq.ordered(bytes("c"), "BE"), noExpiry());
        insertExpiring(buf, 4, seq.ordered(bytes("d"), "BE"), noExpiry());
        insertExpiring(buf, 5, seq.ordered(bytes("e"), "BE"), noExpiry());

        buf.handleSack(now().plus(Duration.ofMillis(10)), tsn(9), List.of(new GapAckBlock(3, 3)), false);
        buf.handleSack(now().plus(Duration.ofMillis(20)), tsn(9), List.of(new GapAckBlock(3, 4)), false);
        // The third miss indication arrives before TSN 11 has expired.
        var t3 = now().plus(Duration.ofMillis(30));
        buf.handleSack(t3, tsn(9), List.of(new GapAckBlock(3, 5)), false);

        // Only TSN 10 fits in the fast-retransmit packet; TSN 11 is moved to the set of chunks
        // to be (normally) retransmitted.
        var oneChunkBudget = DATA_CHUNK_HEADER_SIZE + payload.length();
        assertEquals(List.of(tsn(10)), tsnsOf(buf.drainChunksToFastRetransmit(t3, oneChunkBudget)));

        // Later, TSN 11 has expired and is abandoned when extracted.
        assertTrue(buf.drainChunksToRetransmit(expiry, 1000).isEmpty());
        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.IN_FLIGHT, 11, ChunkState.ABANDONED,
                12, ChunkState.ACKED, 13, ChunkState.ACKED, 14, ChunkState.ACKED), buf.chunkStates());
    }

    @Test
    void expiresChunkBeforeRetransmittingWithPlaceholder() {
        var buf = new OutstandingData(DATA_CHUNK_HEADER_SIZE, tsn(9));
        var seq = new DataSequencer(new StreamId(1));
        var expiry = now().plus(Duration.ofMillis(50));

        // TSN 10 is reliable (never expires).
        insertExpiring(buf, 1, seq.ordered(bytes("a"), "BE"), noExpiry());
        // TSN 11 is the beginning of a multi-fragment message with a limited lifetime, with
        // remaining unsent fragments still in the send queue.
        insertExpiring(buf, 2, seq.ordered(bytes("b"), "B"), expiry);

        buf.nackAll(now());

        assertEquals(List.of(tsn(10)), tsnsOf(buf.drainChunksToRetransmit(expiry, 1000)));

        // An unsent end placeholder was appended at TSN 12 and marked abandoned.
        assertEquals(tsn(13), buf.nextTsn());
        assertEquals(states(9, ChunkState.ACKED, 10, ChunkState.IN_FLIGHT, 11, ChunkState.ABANDONED,
                12, ChunkState.ABANDONED), buf.chunkStates());
        assertEquals(List.of(new MessageRef(new StreamId(1), new OutgoingMessageId(2))),
                buf.takeUnsentMessagesToDiscard());
    }
}
