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

package com.github.auties00.sctp.packet;

import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.github.auties00.sctp.packet.SackValidator.clean;
import static com.github.auties00.sctp.packet.SackValidator.validate;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.chunk.SackChunk;

class SackValidatorTest {
    @Test
    void noGapAckBlocksAreValid() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(),
                List.of());

        assertTrue(validate(sack));
    }

    @Test
    void oneValidAckBlock() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(new GapAckBlock(2, 3)),
                List.of());

        assertTrue(validate(sack));
    }

    @Test
    void twoValidAckBlocks() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(2, 3),
                        new GapAckBlock(5, 6)),
                List.of());

        assertTrue(validate(sack));
    }

    @Test
    void oneInvalidAckBlock() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(new GapAckBlock(1, 2)),
                List.of());

        assertFalse(validate(sack));

        // It's not strictly valid, but due to the renegable nature of gap ack blocks, the
        // cum_ack_tsn can't simply be moved.

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(1, 2)), cleaned.gapAckBlocks());
    }

    @Test
    void removesInvalidGapAckBlockFromSack() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(2, 3),
                        new GapAckBlock(6, 4)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(2, 3)), cleaned.gapAckBlocks());
    }

    @Test
    void sortsGapAckBlocksInOrder() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(6, 7),
                        new GapAckBlock(3, 4)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(
                List.of(new GapAckBlock(3, 4), new GapAckBlock(6, 7)),
                cleaned.gapAckBlocks());
    }

    @Test
    void mergesAdjacentBlocks() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(3, 4),
                        new GapAckBlock(5, 6)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(3, 6)), cleaned.gapAckBlocks());
    }

    @Test
    void mergesOverlappingByOne() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(3, 4),
                        new GapAckBlock(4, 5)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(3, 5)), cleaned.gapAckBlocks());
    }

    @Test
    void mergesOverlappingByMore() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(3, 10),
                        new GapAckBlock(4, 5)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(3, 10)), cleaned.gapAckBlocks());
    }

    @Test
    void mergesBlocksStartingWithSameStartOffset() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(3, 7),
                        new GapAckBlock(3, 5),
                        new GapAckBlock(3, 9)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(3, 9)), cleaned.gapAckBlocks());
    }

    @Test
    void mergesBlocksPartiallyOverlapping() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(3, 7),
                        new GapAckBlock(5, 9)),
                List.of());

        assertFalse(validate(sack));

        var cleaned = clean(sack);
        assertEquals(List.of(new GapAckBlock(3, 9)), cleaned.gapAckBlocks());
    }

    @Test
    void validateSackOverflow() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(65534, 65535),
                        new GapAckBlock(2, 3)),
                List.of());

        assertFalse(validate(sack));
    }

    @Test
    void cleanSackMergesWithOverflow() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(
                        new GapAckBlock(2, 65535),
                        new GapAckBlock(10, 11)),
                List.of());

        var cleaned = clean(sack);
        assertEquals(1, cleaned.gapAckBlocks().size());
        assertEquals(2, cleaned.gapAckBlocks().get(0).start());
        assertEquals(65535, cleaned.gapAckBlocks().get(0).end());
    }

    @Test
    void cleanSackPreservesSingleTsnBlocks() {
        var sack = new SackChunk(
                new TransmissionSequenceNumber(100),
                200,
                List.of(
                        new GapAckBlock(10, 10),
                        new GapAckBlock(5, 5)),
                List.of());

        // Validate fails because they are unsorted
        assertFalse(validate(sack));

        var cleaned = clean(sack);
        // Should sort and keep them
        assertEquals(
                List.of(new GapAckBlock(5, 5), new GapAckBlock(10, 10)),
                cleaned.gapAckBlocks());
    }
}
