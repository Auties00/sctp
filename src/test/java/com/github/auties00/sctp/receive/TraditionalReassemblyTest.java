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
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.support.DataSequencer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TraditionalReassemblyTest {
    /**
     * Returns what the queue is charged for {@code fragments} fragments of fewer than
     * {@link ReassemblyQueue#MIN_ENTRY_CHARGE_BYTES} bytes each, as every fragment here is.
     */
    private static int fragments(int fragments) {
        return fragments * ReassemblyQueue.MIN_ENTRY_CHARGE_BYTES;
    }

    private static byte[] bytes(String payload) {
        return payload.getBytes(StandardCharsets.US_ASCII);
    }

    // The handover records are immutable, so the receive entries returned by
    // handoverOrderedStreams()/handoverUnorderedStreams() are assembled into a default state
    // here.
    private static SuspendedAssociation handoverState(TraditionalReassembly s) {
        return new SuspendedAssociation(
                SuspendedAssociation.State.CLOSED,
                0,
                0,
                0,
                0,
                0,
                new SuspendedAssociation.Capabilities(false, false, false, false, 0, 0),
                new SuspendedAssociation.Transmission(0, 0, 0, 0, 0, 0, List.of()),
                new SuspendedAssociation.Receive(false, 0, 0, 0, 0,
                        s.handoverOrderedStreams(), s.handoverUnorderedStreams()));
    }

    @Test
    void addUnorderedMessageReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.unordered(bytes("a"), "B"), message -> {}));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), seq.unordered(bytes("bcd"), ""), message -> {}));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.unordered(bytes("ef"), ""), message -> {}));
        // Adding the end fragment should make it empty again.
        assertEquals(fragments(-3), s.add(new TransmissionSequenceNumber(4), seq.unordered(bytes("g"), "E"), message -> {}));
    }

    @Test
    void addUnorderedMessageOutOfOrderReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.unordered(bytes("a"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), seq.unordered(bytes("bcd"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), seq.unordered(bytes("g"), "E"), messages::add));
        assertTrue(messages.isEmpty());
        assertEquals(fragments(-3), s.add(new TransmissionSequenceNumber(3), seq.unordered(bytes("ef"), ""), messages::add));
        assertEquals(1, messages.size());
    }

    @Test
    void addSimpleOrderedMessageReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.ordered(bytes("a"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), seq.ordered(bytes("bcd"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.ordered(bytes("ef"), ""), messages::add));
        assertEquals(fragments(-3), s.add(new TransmissionSequenceNumber(4), seq.ordered(bytes("g"), "E"), messages::add));
        assertEquals(1, messages.size());
    }

    @Test
    void addMoreComplexOrderedMessageReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.ordered(bytes("a"), "B"), messages::add));
        var late = seq.ordered(bytes("bcd"), "");
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.ordered(bytes("ef"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), seq.ordered(bytes("g"), "E"), messages::add));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(5), seq.ordered(bytes("h"), "BE"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(6), seq.ordered(bytes("ij"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(7), seq.ordered(bytes("k"), "E"), messages::add));
        assertTrue(messages.isEmpty());
        assertEquals(fragments(-6), s.add(new TransmissionSequenceNumber(2), late, messages::add));

        assertEquals(3, messages.size());
    }

    @Test
    void deleteUnorderedMessageReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.unordered(bytes("a"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), seq.unordered(bytes("bcd"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.unordered(bytes("ef"), ""), messages::add));
        // Adding the end fragment should make it empty again.
        assertEquals(fragments(3), s.handleForwardTsn(new TransmissionSequenceNumber(3), List.of(), messages::add));
    }

    @Test
    void deleteSimpleOrderedMessageReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.ordered(bytes("a"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), seq.ordered(bytes("bcd"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.ordered(bytes("ef"), ""), messages::add));
        // Adding the end fragment should make it empty again.
        assertEquals(fragments(3), s.handleForwardTsn(
                new TransmissionSequenceNumber(3),
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))),
                messages::add));
    }

    @Test
    void deleteManyOrderedMessagesReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.ordered(bytes("a"), "B"), messages::add));
        seq.ordered(bytes("bcd"), ""); // TSN=2 Not received.
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.ordered(bytes("ef"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), seq.ordered(bytes("g"), "E"), messages::add));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(5), seq.ordered(bytes("h"), "BE"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(6), seq.ordered(bytes("ij"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(7), seq.ordered(bytes("k"), "E"), messages::add));

        assertEquals(fragments(6), s.handleForwardTsn(
                new TransmissionSequenceNumber(8),
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(2))),
                messages::add));
    }

    @Test
    void deleteOrderedMessageDelivesTwoReturnsCorrectSize() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.ordered(bytes("a"), "B"), messages::add));
        seq.ordered(bytes("bcd"), ""); // TSN=2 Not received.
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.ordered(bytes("ef"), ""), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), seq.ordered(bytes("g"), "E"), messages::add));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(5), seq.ordered(bytes("h"), "BE"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(6), seq.ordered(bytes("ij"), "B"), messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(7), seq.ordered(bytes("k"), "E"), messages::add));

        assertEquals(fragments(6), s.handleForwardTsn(
                new TransmissionSequenceNumber(8),
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))),
                messages::add));
        assertEquals(2, messages.size());
    }

    @Test
    void noStreamsCanBeHandedOver() {
        var s = new TraditionalReassembly();
        var g1 = new DataSequencer(new StreamId(1));
        var g2 = new DataSequencer(new StreamId(2));
        var ms = new ArrayList<Message>();

        assertTrue(s.handoverReadiness().isReady());

        var state = handoverState(s);

        s = new TraditionalReassembly();
        s.restoreFromState(state);

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), g1.ordered(bytes("a"), "B"), ms::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), g1.ordered(bytes("bcd"), ""), ms::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), g2.ordered(bytes("e"), "B"), ms::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), g2.ordered(bytes("fgh"), ""), ms::add));
    }

    @Test
    void orderedStreamsCanBeHandedOverWhenNoUnassembledChunksExist() {
        var s = new TraditionalReassembly();
        var g1 = new DataSequencer(new StreamId(1));
        var ms = new ArrayList<Message>();

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), g1.ordered(bytes("a"), "B"), ms::add));
        assertEquals(HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS, s.handoverReadiness());
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), g1.ordered(bytes("bcd"), ""), ms::add));
        assertEquals(HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS, s.handoverReadiness());

        g1.ordered(bytes("efg"), "E"); // TSN=3 Not received.
        assertEquals(fragments(2), s.handleForwardTsn(
                new TransmissionSequenceNumber(3),
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))),
                ms::add));
        assertTrue(s.handoverReadiness().isReady());

        var state = handoverState(s);

        s = new TraditionalReassembly();
        s.restoreFromState(state);

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), g1.ordered(bytes("h"), "B"), ms::add));
    }

    @Test
    void canDeleteFirstOrderedMessage() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        seq.ordered(bytes("abc"), "BE"); // TSN=1 Not received.
        assertEquals(0, s.handleForwardTsn(
                new TransmissionSequenceNumber(1),
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))),
                messages::add));

        assertEquals(0, s.add(new TransmissionSequenceNumber(2), seq.ordered(bytes("def"), "BE"), messages::add));
        assertEquals(1, messages.size());
    }

    @Test
    void canReassembleFastPathUnordered() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var data1 = seq.unordered(bytes("a"), "BE");
        var data2 = seq.unordered(bytes("b"), "BE");
        var data3 = seq.unordered(bytes("c"), "BE");
        var data4 = seq.unordered(bytes("d"), "BE");

        assertEquals(0, s.add(new TransmissionSequenceNumber(1), data1, messages::add));
        assertEquals(1, messages.size());

        assertEquals(0, s.add(new TransmissionSequenceNumber(3), data3, messages::add));
        assertEquals(2, messages.size());

        assertEquals(0, s.add(new TransmissionSequenceNumber(2), data2, messages::add));
        assertEquals(3, messages.size());

        assertEquals(0, s.add(new TransmissionSequenceNumber(4), data4, messages::add));
        assertEquals(4, messages.size());
    }

    @Test
    void canReassembleFastPathOrdered() {
        var s = new TraditionalReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var data1 = seq.ordered(bytes("a"), "BE");
        var data2 = seq.ordered(bytes("b"), "BE");
        var data3 = seq.ordered(bytes("c"), "BE");
        var data4 = seq.ordered(bytes("d"), "BE");

        assertEquals(0, s.add(new TransmissionSequenceNumber(1), data1, messages::add));
        assertEquals(1, messages.size());

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), data3, messages::add));
        assertEquals(1, messages.size());

        assertEquals(fragments(-1), s.add(new TransmissionSequenceNumber(2), data2, messages::add));
        assertEquals(3, messages.size());

        assertEquals(0, s.add(new TransmissionSequenceNumber(4), data4, messages::add));
        assertEquals(4, messages.size());
    }

    @Test
    void orderedFragmentsAmbiguouslyFarAheadAreDropped() {
        var s = new TraditionalReassembly();
        var stream = StreamKey.ordered(new StreamId(1));
        var messages = new ArrayList<Message>();

        // Half of the SSN space ahead of the next expected SSN (0): its order is undefined.
        assertEquals(0, s.add(new TransmissionSequenceNumber(1), fragment(stream, 0x8000, "a", true, false),
                messages::add));
        assertEquals(HandoverReadiness.READY, s.handoverReadiness());
        // One less is still ahead, and is queued.
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), fragment(stream, 0x7FFF, "a", true, false),
                messages::add));
        assertTrue(messages.isEmpty());
    }

    private static DataFragment fragment(StreamKey stream, int ssn, String payload, boolean isBeginning,
                                         boolean isEnd) {
        return new DataFragment(stream, new StreamSequenceNumber(ssn), new MessageId(0),
                new FragmentSequenceNumber(0), new PayloadProtocolId(53), bytes(payload),
                isBeginning, isEnd);
    }
}
