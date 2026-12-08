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
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.support.DataSequencer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InterleavedReassemblyTest {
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

    /**
     * Assembles a handover state from the streams' receive entries. The handover records are
     * immutable, so the receive entries are accumulated before constructing the state, and every
     * other field keeps its default value.
     */
    private static SuspendedAssociation handoverState(InterleavedReassembly streams) {
        return new SuspendedAssociation(
                SuspendedAssociation.State.CLOSED,
                0, 0, 0, 0, 0,
                new SuspendedAssociation.Capabilities(false, false, false, false, 0, 0),
                new SuspendedAssociation.Transmission(0, 0, 0, 0, 0, 0, List.of()),
                new SuspendedAssociation.Receive(false, 0, 0, 0, 0,
                        streams.handoverOrderedStreams(), streams.handoverUnorderedStreams()));
    }

    @Test
    void addUnorderedMessageReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), seq.unordered(bytes("a"), "B"), message -> {}));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), seq.unordered(bytes("bcd"), ""), message -> {}));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), seq.unordered(bytes("ef"), ""), message -> {}));
        // Adding the end fragment should make it empty again.
        assertEquals(fragments(-3), s.add(new TransmissionSequenceNumber(4), seq.unordered(bytes("g"), "E"), message -> {}));
    }

    @Test
    void addUnorderedMessageOutOfOrderReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c1 = seq.unordered(bytes("a"), "B");
        var c2 = seq.unordered(bytes("bcd"), "");
        var c3 = seq.unordered(bytes("ef"), "");
        var c4 = seq.unordered(bytes("g"), "E");

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c1, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), c2, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), c4, messages::add));
        assertTrue(messages.isEmpty());
        assertEquals(fragments(-3), s.add(new TransmissionSequenceNumber(3), c3, messages::add));
        assertEquals(1, messages.size());
    }

    @Test
    void addSimpleOrderedMessageReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c1 = seq.ordered(bytes("a"), "B");
        var c2 = seq.ordered(bytes("bcd"), "");
        var c3 = seq.ordered(bytes("ef"), "");
        var c4 = seq.ordered(bytes("g"), "E");

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c1, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), c2, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), c3, messages::add));
        assertEquals(fragments(-3), s.add(new TransmissionSequenceNumber(4), c4, messages::add));
        assertEquals(1, messages.size());
    }

    @Test
    void addMoreComplexOrderedMessageReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c11 = seq.ordered(bytes("a"), "B");
        var c12 = seq.ordered(bytes("bcd"), "");
        var c13 = seq.ordered(bytes("ef"), "");
        var c14 = seq.ordered(bytes("g"), "E");
        var c21 = seq.ordered(bytes("h"), "BE");
        var c31 = seq.ordered(bytes("ij"), "B");
        var c32 = seq.ordered(bytes("k"), "E");

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c11, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), c13, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), c14, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(5), c21, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(6), c31, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(7), c32, messages::add));
        assertTrue(messages.isEmpty());
        assertEquals(fragments(-6), s.add(new TransmissionSequenceNumber(2), c12, messages::add));

        assertEquals(3, messages.size());
    }

    @Test
    void deleteUnorderedMessageReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c1 = seq.unordered(bytes("a"), "B");
        var c2 = seq.unordered(bytes("bcd"), "");
        var c3 = seq.unordered(bytes("ef"), "");

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c1, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), c2, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), c3, messages::add));
        // Adding the end fragment should make it empty again.
        assertEquals(fragments(3), s.handleForwardTsn(
                new TransmissionSequenceNumber(3),
                List.of(new SkippedStream.IForwardTsn(
                        StreamKey.unordered(new StreamId(1)), new MessageId(0))),
                messages::add));
    }

    @Test
    void deleteSimpleOrderedMessageReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c1 = seq.ordered(bytes("a"), "B");
        var c2 = seq.ordered(bytes("bcd"), "");
        var c3 = seq.ordered(bytes("ef"), "");
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c1, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2), c2, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), c3, messages::add));
        // Adding the end fragment should make it empty again.
        assertEquals(fragments(3), s.handleForwardTsn(
                new TransmissionSequenceNumber(3),
                List.of(new SkippedStream.IForwardTsn(
                        StreamKey.ordered(new StreamId(1)), new MessageId(0))),
                messages::add));
    }

    @Test
    void deleteManyOrderedMessagesReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c1 = seq.ordered(bytes("a"), "B");
        seq.ordered(bytes("bcd"), ""); // TSN=2 Not received.
        var c3 = seq.ordered(bytes("ef"), "");
        var c4 = seq.ordered(bytes("g"), "E");
        var c5 = seq.ordered(bytes("h"), "BE");
        var c6 = seq.ordered(bytes("ij"), "B");
        var c7 = seq.ordered(bytes("k"), "E");

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c1, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), c3, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), c4, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(5), c5, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(6), c6, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(7), c7, messages::add));

        assertEquals(fragments(6), s.handleForwardTsn(
                new TransmissionSequenceNumber(8),
                List.of(new SkippedStream.IForwardTsn(
                        StreamKey.ordered(new StreamId(1)), new MessageId(2))),
                messages::add));
    }

    @Test
    void deleteOrderedMessageDelivesTwoReturnsCorrectSize() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        var c1 = seq.ordered(bytes("a"), "B");
        seq.ordered(bytes("bcd"), ""); // TSN=2 Not received.
        var c3 = seq.ordered(bytes("ef"), "");
        var c4 = seq.ordered(bytes("g"), "E");
        var c5 = seq.ordered(bytes("h"), "BE");
        var c6 = seq.ordered(bytes("ij"), "B");
        var c7 = seq.ordered(bytes("k"), "E");

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(1), c1, messages::add));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(3), c3, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(4), c4, messages::add));

        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(5), c5, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(6), c6, messages::add));
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(7), c7, messages::add));

        assertEquals(fragments(6), s.handleForwardTsn(
                new TransmissionSequenceNumber(8),
                List.of(new SkippedStream.IForwardTsn(
                        StreamKey.ordered(new StreamId(1)), new MessageId(0))),
                messages::add));
        assertEquals(2, messages.size());
    }

    @Test
    void canDeleteFirstOrderedMessage() {
        var s = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));
        var messages = new ArrayList<Message>();

        seq.ordered(bytes("abc"), "BE"); // TSN=1 Not received.
        var c2 = seq.ordered(bytes("def"), "BE");
        assertEquals(0, s.handleForwardTsn(
                new TransmissionSequenceNumber(1),
                List.of(new SkippedStream.IForwardTsn(
                        StreamKey.ordered(new StreamId(1)), new MessageId(0))),
                messages::add));

        assertEquals(0, s.add(new TransmissionSequenceNumber(2), c2, messages::add));
        assertEquals(1, messages.size());
    }

    @Test
    void canReassembleFastPathUnordered() {
        var s = new InterleavedReassembly();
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
        var s = new InterleavedReassembly();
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
    void canHandoverOrderedStreams() {
        var streams1 = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));

        // Check readiness: Should only be ready when there are no unassembled chunks.
        assertEquals(fragments(1), streams1.add(new TransmissionSequenceNumber(1), seq.ordered(bytes("a"), "B"), message -> {}));
        assertTrue(streams1.handoverReadiness()
                .contains(HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS));
        assertEquals(fragments(-1), streams1.add(new TransmissionSequenceNumber(2), seq.ordered(bytes("bcd"), "E"), message -> {}));
        assertTrue(streams1.handoverReadiness().isReady());

        // Save and restore state
        var state = handoverState(streams1);

        var streams2 = new InterleavedReassembly();
        var messages = new ArrayList<Message>();
        streams2.restoreFromState(state);

        // Verify restored state handles new message correctly (preserves next expected MID)
        var data = seq.ordered(bytes("efgh"), "BE");
        assertEquals(new MessageId(1), data.mid());

        assertEquals(0, streams2.add(new TransmissionSequenceNumber(3), data, messages::add));
        assertEquals(1, messages.size());
        assertArrayEquals(bytes("efgh"), toArray(messages.get(0).payload()));
    }

    @Test
    void canHandoverUnorderedStreams() {
        var streams1 = new InterleavedReassembly();
        var seq = new DataSequencer(new StreamId(1));

        // Check readiness: Should only be ready when there are no unassembled chunks.
        assertEquals(fragments(1), streams1.add(new TransmissionSequenceNumber(1), seq.unordered(bytes("a"), "B"), message -> {}));
        assertTrue(streams1.handoverReadiness()
                .contains(HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS));
        assertEquals(fragments(-1), streams1.add(new TransmissionSequenceNumber(2), seq.unordered(bytes("bcd"), "E"), message -> {}));
        assertTrue(streams1.handoverReadiness().isReady());

        // Save and restore state
        var state = handoverState(streams1);

        var streams2 = new InterleavedReassembly();
        var messages = new ArrayList<Message>();
        streams2.restoreFromState(state);

        // Verify restored state
        var data = seq.unordered(bytes("efgh"), "BE");
        assertEquals(0, streams2.add(new TransmissionSequenceNumber(3), data, messages::add));
        assertEquals(1, messages.size());
        assertArrayEquals(bytes("efgh"), toArray(messages.get(0).payload()));
    }

    @Test
    void unorderedInterleavedStreamsSupportExtremeMidDistances() {
        var s = new InterleavedReassembly();
        var stream = StreamKey.unordered(new StreamId(1));
        var messages = new ArrayList<Message>();
        var queued = 0;

        // Two messages whose MIDs are exactly the maximum serial number distance apart, each
        // compared greater than the other in serial number order.
        for (var mid : new int[]{0, 1 << 31}) {
            queued += s.add(new TransmissionSequenceNumber(1), fragment(stream, mid, 0, "a", true, false),
                    messages::add);
        }
        assertEquals(fragments(2), queued);
        assertTrue(messages.isEmpty());

        // Every message still finds its first fragment.
        for (var mid : new int[]{0, 1 << 31}) {
            queued += s.add(new TransmissionSequenceNumber(2), fragment(stream, mid, 1, "b", false, true),
                    messages::add);
        }
        assertEquals(0, queued);
        assertEquals(2, messages.size());
        for (var message : messages) {
            assertArrayEquals(bytes("ab"), toArray(message.payload()));
        }
    }

    private static DataFragment fragment(StreamKey stream, int mid, int fsn, String payload,
                                         boolean isBeginning, boolean isEnd) {
        return new DataFragment(stream, new StreamSequenceNumber(0), new MessageId(mid),
                new FragmentSequenceNumber(fsn), new PayloadProtocolId(53), bytes(payload),
                isBeginning, isEnd);
    }

    @Test
    void orderedFragmentsAmbiguouslyFarAheadAreDropped() {
        var s = new InterleavedReassembly();
        var stream = StreamKey.ordered(new StreamId(1));
        var messages = new ArrayList<Message>();

        // Half of the MID space ahead of the next expected MID (0): its order is undefined.
        assertEquals(0, s.add(new TransmissionSequenceNumber(1), fragment(stream, 1 << 31, 0, "a", true, false),
                messages::add));
        assertEquals(HandoverReadiness.READY, s.handoverReadiness());
        // One less is still ahead, and is queued.
        assertEquals(fragments(1), s.add(new TransmissionSequenceNumber(2),
                fragment(stream, 0x7FFF_FFFF, 0, "a", true, false), messages::add));
        assertTrue(messages.isEmpty());
    }
}
