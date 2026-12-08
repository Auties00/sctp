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

package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataTrackerTest {
    private static final TransmissionSequenceNumber INITIAL_TSN = new TransmissionSequenceNumber(11);
    private static final int A_RWND = 10000;
    private static final SocketTime START_TIME = SocketTime.zero();

    private static void observe(DataTracker d, SocketTime now, int... tsns) {
        for (var tsn : tsns) {
            d.observe(now, new TransmissionSequenceNumber(tsn), /* immediateAck */ false);
        }
    }

    private static void expectGaps(SackChunk d, int... offsets) {
        assertEquals(0, offsets.length % 2);
        var count = offsets.length / 2;
        assertEquals(count, d.gapAckBlocks().size());
        var idx = 0;
        while (idx < count) {
            assertEquals(offsets[idx * 2], d.gapAckBlocks().get(idx).start());
            assertEquals(offsets[idx * 2 + 1], d.gapAckBlocks().get(idx).end());
            idx++;
        }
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

    private static DataTracker handoverDataTracker(DataTracker d) {
        var d2 = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        var state = defaultHandoverState();
        state = d.addToHandoverState(state);
        d2.restoreFromState(state);
        return d2;
    }

    @Test
    void empty() {
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void observerSingleInOrderPacket() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        d.observe(now, new TransmissionSequenceNumber(11), false);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void observerManyInOrderMovesCumulativeTsnAck() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 12, 13);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(13), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void observeOutOfOrderMovesCumulativeTsnAck() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 11);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(14), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void singleGap() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        d.observe(now, new TransmissionSequenceNumber(12), false);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        assertEquals(1, sack.gapAckBlocks().size());
        assertEquals(2, sack.gapAckBlocks().get(0).start());
        assertEquals(2, sack.gapAckBlocks().get(0).end());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void exampleFromRfc9260Section334() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 12, 14, 15, 17);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(12), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 3, 5, 5);
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void ackAlreadyReceivedChunk() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        d.observe(now, new TransmissionSequenceNumber(11), false);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());

        d.observe(now, new TransmissionSequenceNumber(8), false);
        sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
    }

    @Test
    void doubleSendRetransmittedChunk() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 13, 14, 15);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack.cumulativeTsnAck());
        assertEquals(1, sack.gapAckBlocks().size());
        assertEquals(2, sack.gapAckBlocks().get(0).start());
        assertEquals(4, sack.gapAckBlocks().get(0).end());

        // Fill in the hole.
        observe(d, now, 12, 16, 17, 18);
        var sack2 = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(18), sack2.cumulativeTsnAck());
        assertTrue(sack2.gapAckBlocks().isEmpty());

        // Receive chunk 12 again.
        observe(d, now, 12, 19, 20, 21);
        var sack3 = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(21), sack3.cumulativeTsnAck());
        assertTrue(sack3.gapAckBlocks().isEmpty());
    }

    @Test
    void forwardTsnSimple() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 12, 15);
        d.handleForwardTsn(now, new TransmissionSequenceNumber(13));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(13), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2);
    }

    @Test
    void forwardTsnSkipsFromGapBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 12, 14);
        d.handleForwardTsn(now, new TransmissionSequenceNumber(13));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(14), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
    }

    @Test
    void exampleFromRfc3758() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 102, 104, 105, 107);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(103));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(105), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2);
    }

    @Test
    void emptyAllAcks() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 13, 14, 15);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(100));

        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(100), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
    }

    @Test
    void setsArwndCorrectly() {
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        var sack = d.createSelectiveAck(100);
        assertEquals(100, sack.aRwnd());

        sack = d.createSelectiveAck(101);
        assertEquals(101, sack.aRwnd());
    }

    @Test
    void willIncreaseCumAckTsn() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        assertEquals(new TransmissionSequenceNumber(10), d.lastCumulativeAckedTsn());
        assertFalse(d.willIncreaseCumAckTsn(new TransmissionSequenceNumber(10)));
        assertTrue(d.willIncreaseCumAckTsn(new TransmissionSequenceNumber(11)));
        assertFalse(d.willIncreaseCumAckTsn(new TransmissionSequenceNumber(12)));

        observe(d, now, 11, 12, 13, 14, 15);
        assertEquals(new TransmissionSequenceNumber(15), d.lastCumulativeAckedTsn());
        assertFalse(d.willIncreaseCumAckTsn(new TransmissionSequenceNumber(15)));
        assertTrue(d.willIncreaseCumAckTsn(new TransmissionSequenceNumber(16)));
        assertFalse(d.willIncreaseCumAckTsn(new TransmissionSequenceNumber(17)));
    }

    @Test
    void forceShouldSendSackImmediately() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        assertFalse(d.shouldSendAck(now, false));

        d.forceImmediateSack(now);
        assertTrue(d.shouldSendAck(now, false));
    }

    @Test
    void willAcceptValidTsns() {
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        assertTrue(d.isTsnValid(INITIAL_TSN.minus(1).minus(DataTracker.MAX_ACCEPTED_OUTSTANDING_FRAGMENTS)));
        assertTrue(d.isTsnValid(INITIAL_TSN.minus(1)));
        assertTrue(d.isTsnValid(INITIAL_TSN.minus(1).plus(DataTracker.MAX_ACCEPTED_OUTSTANDING_FRAGMENTS)));
    }

    @Test
    void willNotAcceptInvalidTsns() {
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        assertFalse(d.isTsnValid(INITIAL_TSN.minus(1).minus(DataTracker.MAX_ACCEPTED_OUTSTANDING_FRAGMENTS).minus(1)));
        assertFalse(d.isTsnValid(INITIAL_TSN.minus(1).plus(DataTracker.MAX_ACCEPTED_OUTSTANDING_FRAGMENTS).plus(1)));
    }

    @Test
    void reportSingleDuplicateTsns() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        assertTrue(d.observe(now, new TransmissionSequenceNumber(11), false));
        assertTrue(d.observe(now, new TransmissionSequenceNumber(12), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(11), false));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(12), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().contains(new TransmissionSequenceNumber(11)));
    }

    @Test
    void reportMultipleDuplicateTsns() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 12, 13, 14);
        observe(d, now, 12, 13, 12, 13);
        observe(d, now, 15, 16);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(16), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().contains(new TransmissionSequenceNumber(12)));
        assertTrue(sack.duplicateTsns().contains(new TransmissionSequenceNumber(13)));
    }

    @Test
    void reportDuplicateTsnsInGapAckBlocks() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, /* 12, */ 13, 14);
        observe(d, now, 13, 14);
        observe(d, now, 15, 16);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 5);
        assertTrue(sack.duplicateTsns().contains(new TransmissionSequenceNumber(13)));
        assertTrue(sack.duplicateTsns().contains(new TransmissionSequenceNumber(14)));
    }

    @Test
    void clearsDuplicateTsnsAfterCreatingSack() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 11, 12, 13, 14);
        observe(d, now, 12, 13, 12, 13);
        observe(d, now, 15, 16);

        var sack1 = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(16), sack1.cumulativeTsnAck());
        assertTrue(sack1.gapAckBlocks().isEmpty());
        assertTrue(sack1.duplicateTsns().contains(new TransmissionSequenceNumber(12)));
        assertTrue(sack1.duplicateTsns().contains(new TransmissionSequenceNumber(13)));

        observe(d, now, 17);
        var sack2 = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(17), sack2.cumulativeTsnAck());
        assertTrue(sack2.gapAckBlocks().isEmpty());
        assertTrue(sack2.duplicateTsns().isEmpty());
    }

    @Test
    void limitsNumberOfDuplicatesReported() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        for (var i = 0; i < DataTracker.MAX_DUPLICATE_TSN_REPORTED + 10; i++) {
            var tsn = new TransmissionSequenceNumber(11 + i);
            d.observe(now, tsn, false);
            d.observe(now, tsn, false);
        }

        var sack2 = d.createSelectiveAck(A_RWND);
        assertEquals(DataTracker.MAX_DUPLICATE_TSN_REPORTED, sack2.duplicateTsns().size());
        assertTrue(sack2.gapAckBlocks().isEmpty());
    }

    @Test
    void limitsNumberOfGapAckBlocksReported() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        for (var i = 0; i < DataTracker.MAX_GAP_ACK_BLOCKS_REPORTED + 10; i++) {
            var tsn = new TransmissionSequenceNumber(11 + i * 2);
            d.observe(now, tsn, false);
        }

        var sack2 = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack2.cumulativeTsnAck());
        assertEquals(DataTracker.MAX_GAP_ACK_BLOCKS_REPORTED, sack2.gapAckBlocks().size());
    }

    @Test
    void sendsSackForFirstPacketObserved() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        d.observe(now, new TransmissionSequenceNumber(11), false);

        assertTrue(d.shouldSendAck(now, false));
        assertNull(d.nextTimeout());
    }

    @Test
    void sendsSackEverySecondPacketWhenThereIsNoPacketLoss() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        d.observe(now, new TransmissionSequenceNumber(11), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(12), false);
        d.observePacketEnd(now);
        assertNotNull(d.nextTimeout());
        assertFalse(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(13), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(14), false);
        d.observePacketEnd(now);
        assertNotNull(d.nextTimeout());
        assertFalse(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(15), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));
    }

    @Test
    void sendsSackWhenImmediateAckIsSet() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        d.observe(now, new TransmissionSequenceNumber(11), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(12), true);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(13), false);
        d.observePacketEnd(now);
        assertNotNull(d.nextTimeout());
        assertFalse(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(14), true);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));
    }

    @Test
    void sendsSackEveryPacketOnPacketLoss() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        d.observe(now, new TransmissionSequenceNumber(11), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(13), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(14), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(15), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(16), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        // Fill the hole.
        d.observe(now, new TransmissionSequenceNumber(12), false);
        d.observePacketEnd(now);
        assertNotNull(d.nextTimeout());
        assertFalse(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(17), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(18), false);
        d.observePacketEnd(now);
        assertNotNull(d.nextTimeout());
        assertFalse(d.shouldSendAck(now, false));
    }

    @Test
    void sendsSackOnDuplicateDataChunks() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        d.observe(now, new TransmissionSequenceNumber(11), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(11), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        d.observe(now, new TransmissionSequenceNumber(12), false);
        d.observePacketEnd(now);
        assertNotNull(d.nextTimeout());
        assertFalse(d.shouldSendAck(now, false));

        // Goes back to every second packet
        d.observe(now, new TransmissionSequenceNumber(13), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));

        // Duplicate again
        d.observe(now, new TransmissionSequenceNumber(12), false);
        d.observePacketEnd(now);
        assertNull(d.nextTimeout());
        assertTrue(d.shouldSendAck(now, false));
    }

    @Test
    void gapAckBlockAddSingleBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2);
    }

    @Test
    void gapAckBlockAddsAnother() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 14);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2, 4, 4);
    }

    @Test
    void gapAckBlockAddsDuplicate() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 12);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2);
        assertTrue(sack.duplicateTsns().contains(new TransmissionSequenceNumber(12)));
    }

    @Test
    void gapAckBlockExpandsToRight() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 3);
    }

    @Test
    void gapAckBlockExpandsToRightWithOther() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 20, 30, 21);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2, 10, 11, 20, 20);
    }

    @Test
    void gapAckBlockExpandsToLeft() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 13, 12);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 3);
    }

    @Test
    void gapAckBlockExpandsToLeftWithOther() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 21, 30, 20);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2, 10, 11, 20, 20);
    }

    @Test
    void gapAckBlockExpandsToLRightAndMerges() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 20, 22, 30, 21);
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 2, 10, 12, 20, 20);
    }

    @Test
    void gapAckBlockMergesManyBlocksIntoOne() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 22);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 12);
        observe(d, now, 30);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 12, 20, 20);
        observe(d, now, 24);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 12, 14, 14, 20, 20);
        observe(d, now, 28);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 12, 14, 14, 18, 18, 20, 20);
        observe(d, now, 26);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 12, 14, 14, 16, 16, 18, 18, 20, 20);
        observe(d, now, 29);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 12, 14, 14, 16, 16, 18, 20);
        observe(d, now, 23);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 14, 16, 16, 18, 20);
        observe(d, now, 27);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 14, 16, 20);
        observe(d, now, 25);
        expectGaps(d.createSelectiveAck(A_RWND), 12, 20);
        observe(d, now, 20);
        expectGaps(d.createSelectiveAck(A_RWND), 10, 10, 12, 20);
        observe(d, now, 32);
        expectGaps(d.createSelectiveAck(A_RWND), 10, 10, 12, 20, 22, 22);
        observe(d, now, 21);
        expectGaps(d.createSelectiveAck(A_RWND), 10, 20, 22, 22);
        observe(d, now, 31);
        expectGaps(d.createSelectiveAck(A_RWND), 10, 22);
    }

    @Test
    void gapAckBlockRemoveBeforeCumAckTsn() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(8));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(10), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 4, 10, 12, 20, 21);
    }

    @Test
    void gapAckBlockRemoveBeforeFirstBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(11));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(14), sack.cumulativeTsnAck());
        expectGaps(sack, 6, 8, 16, 17);
    }

    @Test
    void gapAckBlockRemoveAtBeginningOfFirstBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(12));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(14), sack.cumulativeTsnAck());
        expectGaps(sack, 6, 8, 16, 17);
    }

    @Test
    void gapAckBlockRemoveAtMiddleOfFirstBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(13));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(14), sack.cumulativeTsnAck());
        expectGaps(sack, 6, 8, 16, 17);
    }

    @Test
    void gapAckBlockRemoveAtEndOfFirstBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(14));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(14), sack.cumulativeTsnAck());
        expectGaps(sack, 6, 8, 16, 17);
    }

    @Test
    void gapAckBlockRemoveRightAfterFirstBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(18));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(18), sack.cumulativeTsnAck());
        expectGaps(sack, 2, 4, 12, 13);
    }

    @Test
    void gapAckBlockRemoveRightBeforeSecondBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(19));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(22), sack.cumulativeTsnAck());
        expectGaps(sack, 8, 9);
    }

    @Test
    void gapAckBlockRemoveRightAtStartOfSecondBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(20));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(22), sack.cumulativeTsnAck());
        expectGaps(sack, 8, 9);
    }

    @Test
    void gapAckBlockRemoveRightAtMiddleOfSecondBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(21));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(22), sack.cumulativeTsnAck());
        expectGaps(sack, 8, 9);
    }

    @Test
    void gapAckBlockRemoveRightAtEndOfSecondBlock() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(22));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(22), sack.cumulativeTsnAck());
        expectGaps(sack, 8, 9);
    }

    @Test
    void gapAckBlockRemoveFarAfterAllBlocks() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 20, 21, 22, 30, 31);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(40));
        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(40), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
    }

    @Test
    void handoverEmpty() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        var d2 = handoverDataTracker(d);

        observe(d2, now, 11);
        var sack = d2.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(11), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
    }

    @Test
    void handoverWhileSendingSackEverySecondPacketWhenThereIsNoPacketLoss() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        observe(d, now, 11);
        d.observePacketEnd(now);
        assertTrue(d.shouldSendAck(now, false));

        var d2 = handoverDataTracker(d);

        observe(d2, now, 12);
        d2.observePacketEnd(now);
        assertFalse(d2.shouldSendAck(now, false));

        observe(d2, now, 13);
        d2.observePacketEnd(now);
        assertTrue(d2.shouldSendAck(now, false));

        observe(d2, now, 14);
        d2.observePacketEnd(now);
        assertFalse(d2.shouldSendAck(now, false));

        observe(d2, now, 15);
        d2.observePacketEnd(now);
        assertTrue(d2.shouldSendAck(now, false));
    }

    @Test
    void handoverWhileSendingSackEveryPacketOnPacketLoss() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        observe(d, now, 11);
        d.observePacketEnd(now);

        observe(d, now, 13);
        d.observePacketEnd(now);
        assertEquals(HandoverReadiness.DATA_TRACKER_TSN_BLOCKS_PENDING, d.handoverReadiness());

        observe(d, now, 14, 15, 16);
        d.observePacketEnd(now);
        assertEquals(HandoverReadiness.DATA_TRACKER_TSN_BLOCKS_PENDING, d.handoverReadiness());

        // Fill the hole.
        observe(d, now, 12);
        d.observePacketEnd(now);
        assertTrue(d.handoverReadiness().isReady());

        observe(d, now, 17);
        d.observePacketEnd(now);
        assertTrue(d.handoverReadiness().isReady());
    }

    @Test
    void doesNotAcceptDataBeforeForwardTsn() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 15, 17);
        d.observePacketEnd(now);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(13));

        assertFalse(d.observe(now, new TransmissionSequenceNumber(11), false));
    }

    @Test
    void doesNotAcceptDataAtForwardTsn() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        observe(d, now, 12, 13, 14, 15, 17);
        d.observePacketEnd(now);

        d.handleForwardTsn(now, new TransmissionSequenceNumber(16));

        assertFalse(d.observe(now, new TransmissionSequenceNumber(16), false));
    }

    @Test
    void doesNotAcceptDataBeforeCumAckTsn() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        assertFalse(d.observe(now, new TransmissionSequenceNumber(10), false));
    }

    @Test
    void doesNotAcceptContiguousDuplicateData() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        assertTrue(d.observe(now, new TransmissionSequenceNumber(11), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(11), false));
        assertTrue(d.observe(now, new TransmissionSequenceNumber(12), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(12), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(11), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(10), false));
    }

    @Test
    void doesNotAcceptGapsWithDuplicateData() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        assertTrue(d.observe(now, new TransmissionSequenceNumber(11), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(11), false));

        assertTrue(d.observe(now, new TransmissionSequenceNumber(14), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(14), false));

        assertTrue(d.observe(now, new TransmissionSequenceNumber(13), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(13), false));

        assertTrue(d.observe(now, new TransmissionSequenceNumber(12), false));
        assertFalse(d.observe(now, new TransmissionSequenceNumber(12), false));
    }

    @Test
    void notReadyForHandoverWhenHavingTsnGaps() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        observe(d, now, 10, 12);
        assertEquals(HandoverReadiness.DATA_TRACKER_TSN_BLOCKS_PENDING, d.handoverReadiness());

        observe(d, now, 11);
        assertTrue(d.handoverReadiness().isReady());
    }

    @Test
    void observeOutOfOrderAndFillGapMovesCumulativeTsnAck() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        // Receive 12, 14, 15. Then 11 (which advances cum_ack), then 13 (which fills the gap).
        observe(d, now, 12, 14, 15, 11, 13);

        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(15), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void observeOutOfOrderAndFillGapMovesCumulativeTsnAckMultipleBlocks() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        // Create two separate blocks: 12-13 and 15-16
        observe(d, now, 12, 13, 15, 16);
        // Now fill the gap between them with 14. This should merge the blocks.
        observe(d, now, 14);
        assertEquals(
                List.of(new DataTracker.TsnRange(new TransmissionSequenceNumber(12), new TransmissionSequenceNumber(17))),
                d.additionalTsnBlocks());

        // Now receive 11, which should advance the cumulative ack over all blocks.
        observe(d, now, 11);

        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(16), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void observeFillGapOfThreeBlocksAdvancesCumulativeTsn() {
        var now = START_TIME;
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());

        // Create two separate blocks: 13 and 15.
        // State: additional_tsn_blocks = [13..14, 15..16]
        observe(d, now, 13, 15);
        assertEquals(
                List.of(
                        new DataTracker.TsnRange(new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(14)),
                        new DataTracker.TsnRange(new TransmissionSequenceNumber(15), new TransmissionSequenceNumber(16))),
                d.additionalTsnBlocks());

        // Fill the gap between them with 14.
        observe(d, now, 14);
        assertEquals(
                List.of(new DataTracker.TsnRange(new TransmissionSequenceNumber(13), new TransmissionSequenceNumber(16))),
                d.additionalTsnBlocks());

        // Add 12, which expands the first block to the left.
        observe(d, now, 12);
        assertEquals(
                List.of(new DataTracker.TsnRange(new TransmissionSequenceNumber(12), new TransmissionSequenceNumber(16))),
                d.additionalTsnBlocks());

        // Now receive 11, which should advance the cumulative ack over all blocks.
        observe(d, now, 11);
        assertEquals(new TransmissionSequenceNumber(15), d.lastCumulativeAckedTsn());
        assertEquals(List.of(), d.additionalTsnBlocks());

        var sack = d.createSelectiveAck(A_RWND);
        assertEquals(new TransmissionSequenceNumber(15), sack.cumulativeTsnAck());
        assertTrue(sack.gapAckBlocks().isEmpty());
        assertTrue(sack.duplicateTsns().isEmpty());
    }

    @Test
    void updateRtoHalvesTheTimeoutUpToTheMaximumDelayedAck() {
        var options = SctpOptions.defaults();
        var d = new DataTracker(INITIAL_TSN, options);
        var max = options.delayedAckMaxTimeout();
        for (var rto : List.of(Duration.ofMillis(1), Duration.ofNanos(3), Duration.ofNanos(1_000_001),
                Duration.ofMillis(120), Duration.ofMillis(399).plusNanos(7), max.multipliedBy(2),
                max.multipliedBy(2).plusNanos(1), max.multipliedBy(2).minusNanos(1), Duration.ofSeconds(60),
                Duration.ofSeconds(Long.MAX_VALUE / 2))) {
            d.updateRto(rto);
            var half = rto.dividedBy(2);
            assertEquals(half.compareTo(max) <= 0 ? half : max, d.delayedAckTimeout(), "rto " + rto);
        }
    }

    @Test
    void updateRtoWithAnUnchangedTimeoutAllocatesNothing() {
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        var d = new DataTracker(INITIAL_TSN, SctpOptions.defaults());
        // The calculator returns this very instance on every SACK while the timeout stays clamped
        var rto = Duration.ofMillis(120);
        for (var i = 0; i < 20_000; i++) {
            d.updateRto(rto);
        }
        var rounds = 10_000;
        var before = threads.getCurrentThreadAllocatedBytes();
        for (var i = 0; i < rounds; i++) {
            d.updateRto(rto);
        }
        var allocated = threads.getCurrentThreadAllocatedBytes() - before;
        assertTrue(allocated < 1_024, rounds + " updates with the same timeout allocated " + allocated + " bytes");
        assertEquals(Duration.ofMillis(60), d.delayedAckTimeout());
    }
}
