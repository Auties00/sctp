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
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.support.DataSequencer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReassemblyQueueTest {
    private static final int MAX_SIZE = 1000;

    private static byte[] bytes(String payload) {
        return payload.getBytes(StandardCharsets.US_ASCII);
    }

    private static ReassemblyQueue makeTraditionalQueue() {
        return new ReassemblyQueue(MAX_SIZE, false);
    }

    private static ReassemblyQueue makeInterleavedQueue() {
        return new ReassemblyQueue(MAX_SIZE, true);
    }

    private static void assertNoPartialMessageInQueue(ReassemblyQueue q) {
        // Drain the reassembled messages, and validate that there is nothing partial remaining.
        while (q.messagesReadyCount() > 0) {
            q.nextMessage();
        }
        assertEquals(0, q.messagesReadyCount());
        assertEquals(0, q.queuedBytes());
    }

    // The handover records are immutable, so the default state is built here and the queue
    // returns an updated copy instead of mutating it.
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

    // All permutations of the provided list, each of the full length.
    private static <T> List<List<T>> permutations(List<T> items) {
        var result = new ArrayList<List<T>>();
        permute(new ArrayList<>(items), 0, result);
        return result;
    }

    private static <T> void permute(List<T> items, int index, List<List<T>> result) {
        if (index == items.size()) {
            result.add(new ArrayList<>(items));
            return;
        }
        for (var i = index; i < items.size(); i++) {
            Collections.swap(items, index, i);
            permute(items, index + 1, result);
            Collections.swap(items, index, i);
        }
    }

    @Test
    void emptyQueue() {
        var q = makeTraditionalQueue();
        assertEquals(0, q.queuedBytes());
    }

    @Test
    void singleUnorderedChunkMessage() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.unordered(bytes("abcde"), "BE"));
        var message = q.nextMessage();
        assertNotNull(message);
        assertEquals(new StreamId(1), message.streamId());
        assertEquals(new PayloadProtocolId(53), message.payloadProtocol());
        assertArrayEquals(bytes("abcde"), toArray(message.payload()));
        assertEquals(0, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());
    }

    @Test
    void canReceiveLargeUnorderedChunkAllPermutations() {
        var tsns = List.of(10, 11, 12, 13);
        var payload = new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

        for (var perm : permutations(tsns)) {
            var q = makeTraditionalQueue();
            for (var i = 0; i < perm.size(); i++) {
                var tsn = perm.get(i);
                var offset = (tsn - 10) * 4;
                var permPayload = Arrays.copyOfRange(payload, offset, offset + 4);
                var isBeginning = tsn == 10;
                var isEnd = tsn == 13;
                q.add(
                        new TransmissionSequenceNumber(tsn),
                        new DataFragment(
                                StreamKey.unordered(new StreamId(1)),
                                new StreamSequenceNumber(0),
                                new MessageId(0),
                                new FragmentSequenceNumber(0),
                                new PayloadProtocolId(53),
                                permPayload,
                                isBeginning,
                                isEnd));
                if (i < 3) {
                    assertEquals(0, q.messagesReadyCount());
                    assertTrue(q.queuedBytes() > 0);
                } else {
                    assertEquals(1, q.messagesReadyCount());
                    assertNoPartialMessageInQueue(q);
                }
            }
        }
    }

    @Test
    void singleOrderedChunkMessage() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("abcde"), "BE"));
        var message = q.nextMessage();
        assertNotNull(message);
        assertEquals(new StreamId(1), message.streamId());
        assertEquals(new PayloadProtocolId(53), message.payloadProtocol());
        assertArrayEquals(bytes("abcde"), toArray(message.payload()));
        assertEquals(0, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());
    }

    @Test
    void canReceiveManySmallOrderedChunksAllPermutations() {
        var tsns = List.of(10, 11, 12, 13);
        var payload = bytes("abcdefghijklmnop");

        for (var perm : permutations(tsns)) {
            var q = makeTraditionalQueue();
            for (var tsn : perm) {
                var offset = (tsn - 10) * 4;
                var permPayload = Arrays.copyOfRange(payload, offset, offset + 4);
                q.add(
                        new TransmissionSequenceNumber(tsn),
                        new DataFragment(
                                StreamKey.ordered(new StreamId(1)),
                                new StreamSequenceNumber(tsn - 10),
                                new MessageId(0),
                                new FragmentSequenceNumber(0),
                                new PayloadProtocolId(53),
                                permPayload,
                                true,
                                true));
            }
            assertEquals(4, q.messagesReadyCount());
            assertEquals(4 * 4, q.queuedBytes());
            assertNoPartialMessageInQueue(q);
        }
    }

    @Test
    void retransmissionInLargeOrdered() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("a"), "B"));
        q.add(new TransmissionSequenceNumber(12), seq.ordered(bytes("c"), ""));
        q.add(new TransmissionSequenceNumber(13), seq.ordered(bytes("d"), ""));
        q.add(new TransmissionSequenceNumber(14), seq.ordered(bytes("e"), ""));
        q.add(new TransmissionSequenceNumber(15), seq.ordered(bytes("f"), ""));
        q.add(new TransmissionSequenceNumber(16), seq.ordered(bytes("g"), ""));
        q.add(new TransmissionSequenceNumber(17), seq.ordered(bytes("h"), ""));
        assertEquals(7, q.queuedBytes());

        // lost and retransmitted
        q.add(new TransmissionSequenceNumber(11), seq.ordered(bytes("b"), ""));
        q.add(new TransmissionSequenceNumber(18), seq.ordered(bytes("i"), ""));
        q.add(new TransmissionSequenceNumber(19), seq.ordered(bytes("j"), ""));
        assertEquals(10, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());

        q.add(new TransmissionSequenceNumber(20), seq.ordered(bytes("klmnop"), "E"));
        assertEquals(16, q.queuedBytes());
        assertEquals(1, q.messagesReadyCount());
        assertNoPartialMessageInQueue(q);
    }

    @Test
    void forwardTsnRemoveUnordered() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.unordered(bytes("a"), "B"));
        q.add(new TransmissionSequenceNumber(12), seq.unordered(bytes("c"), ""));
        q.add(new TransmissionSequenceNumber(13), seq.unordered(bytes("d"), "E"));

        q.add(new TransmissionSequenceNumber(14), seq.unordered(bytes("e"), "B"));
        q.add(new TransmissionSequenceNumber(15), seq.unordered(bytes("f"), ""));
        q.add(new TransmissionSequenceNumber(17), seq.unordered(bytes("h"), "E"));
        assertEquals(6, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());

        q.handleForwardTsn(new TransmissionSequenceNumber(13), List.of());
        assertEquals(3, q.queuedBytes());

        q.add(new TransmissionSequenceNumber(16), seq.unordered(bytes("g"), ""));
        assertEquals(4, q.queuedBytes());
        assertEquals(1, q.messagesReadyCount());
        assertNoPartialMessageInQueue(q);
    }

    @Test
    void forwardTsnRemoveOrdered() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("a"), "B"));
        q.add(new TransmissionSequenceNumber(12), seq.ordered(bytes("c"), ""));
        q.add(new TransmissionSequenceNumber(13), seq.ordered(bytes("d"), "E"));

        q.add(new TransmissionSequenceNumber(14), seq.ordered(bytes("e"), "B"));
        q.add(new TransmissionSequenceNumber(15), seq.ordered(bytes("f"), ""));
        q.add(new TransmissionSequenceNumber(16), seq.ordered(bytes("g"), ""));
        q.add(new TransmissionSequenceNumber(17), seq.ordered(bytes("h"), "E"));
        assertEquals(7, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());

        q.handleForwardTsn(new TransmissionSequenceNumber(13),
                List.of(new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(0))));
        assertEquals(4, q.queuedBytes());
        assertEquals(1, q.messagesReadyCount());
        assertNoPartialMessageInQueue(q);
    }

    @Test
    void notReadyForHandoverWhenResetStreamIsDeferred() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("abcd"), "BE"));
        q.add(new TransmissionSequenceNumber(11), seq.ordered(bytes("efgh"), "BE"));

        assertTrue(q.handoverReadiness().isReady());

        q.enterDeferredReset(new TransmissionSequenceNumber(12), List.of(new StreamId(1)));
        assertEquals(HandoverReadiness.STREAM_RESET_DEFERRED, q.handoverReadiness());

        q.add(new TransmissionSequenceNumber(12), seq.ordered(bytes("ijkl"), "BE"));

        q.resetStreamsAndLeaveDeferredReset(List.of(new StreamId(1)));
        assertTrue(q.handoverReadiness().isReady());
    }

    @Test
    void handoverInInitialState() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));

        var state = q.addToHandoverState(defaultHandoverState());

        q = makeTraditionalQueue();
        q.restoreFromState(state);

        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("abcd"), "BE"));
        assertEquals(1, q.messagesReadyCount());
    }

    @Test
    void handoverAfterHavingAssembedOneMessage() {
        var q = makeTraditionalQueue();
        var seq = new DataSequencer(new StreamId(1));

        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("abcd"), "BE"));
        assertEquals(1, q.messagesReadyCount());

        var state = q.addToHandoverState(defaultHandoverState());

        q = makeTraditionalQueue();
        q.restoreFromState(state);

        q.add(new TransmissionSequenceNumber(11), seq.ordered(bytes("efgh"), "BE"));
        assertEquals(1, q.messagesReadyCount());
    }

    @Test
    void singleUnorderedChunkMessageInRfc8260() {
        var q = makeInterleavedQueue();
        var seq = new DataSequencer(new StreamId(1));
        q.add(new TransmissionSequenceNumber(10), seq.ordered(bytes("abcd"), "BE"));
        var message = q.nextMessage();
        assertNotNull(message);
        assertEquals(new StreamId(1), message.streamId());
        assertArrayEquals(bytes("abcd"), toArray(message.payload()));
        assertEquals(0, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());
    }

    @Test
    void twoInterleavedChunks() {
        var q = makeInterleavedQueue();
        var s1 = new DataSequencer(new StreamId(1));
        var s2 = new DataSequencer(new StreamId(2));
        q.add(new TransmissionSequenceNumber(10), s1.ordered(bytes("abcd"), "B"));
        q.add(new TransmissionSequenceNumber(11), s2.ordered(bytes("ijkl"), "B"));
        assertEquals(8, q.queuedBytes());
        q.add(new TransmissionSequenceNumber(12), s1.ordered(bytes("efgh"), "E"));

        var message = q.nextMessage();
        assertNotNull(message);
        assertEquals(new StreamId(1), message.streamId());
        assertArrayEquals(bytes("abcdefgh"), toArray(message.payload()));
        assertEquals(4, q.queuedBytes());

        q.add(new TransmissionSequenceNumber(13), s2.ordered(bytes("mnop"), "E"));

        message = q.nextMessage();
        assertNotNull(message);
        assertEquals(new StreamId(2), message.streamId());
        assertArrayEquals(bytes("ijklmnop"), toArray(message.payload()));
        assertEquals(0, q.queuedBytes());
        assertEquals(0, q.messagesReadyCount());
    }

    @Test
    void unorderedInterleavedMessagesAllPermutations() {
        record ChunkState(StreamId streamId, TransmissionSequenceNumber tsn, FragmentSequenceNumber fsn, String payload) {
        }

        var chunks = List.of(
                new ChunkState(new StreamId(1), new TransmissionSequenceNumber(10), new FragmentSequenceNumber(0), "ab"),
                new ChunkState(new StreamId(2), new TransmissionSequenceNumber(11), new FragmentSequenceNumber(0), "ab"),
                new ChunkState(new StreamId(1), new TransmissionSequenceNumber(12), new FragmentSequenceNumber(1), "cd"),
                new ChunkState(new StreamId(1), new TransmissionSequenceNumber(13), new FragmentSequenceNumber(2), "ef"),
                new ChunkState(new StreamId(2), new TransmissionSequenceNumber(14), new FragmentSequenceNumber(1), "cd"),
                new ChunkState(new StreamId(2), new TransmissionSequenceNumber(15), new FragmentSequenceNumber(2), "ef"));

        for (var perm : permutations(chunks)) {
            var q = makeInterleavedQueue();
            for (var chunk : perm) {
                q.add(
                        chunk.tsn(),
                        new DataFragment(
                                StreamKey.unordered(chunk.streamId()),
                                new StreamSequenceNumber(0),
                                new MessageId(0),
                                chunk.fsn(),
                                new PayloadProtocolId(0),
                                bytes(chunk.payload()),
                                chunk.fsn().equals(new FragmentSequenceNumber(0)),
                                chunk.fsn().equals(new FragmentSequenceNumber(2))));
            }
            assertEquals(2, q.messagesReadyCount());
        }
    }

    @Test
    void iForwardTsnRemoveALotOrdered() {
        var q = makeInterleavedQueue();
        var s1 = new DataSequencer(new StreamId(1));

        q.add(new TransmissionSequenceNumber(10), s1.ordered(bytes("a"), "B"));
        var lost = s1.ordered(bytes("b"), ""); // Lost;
        q.add(new TransmissionSequenceNumber(12), s1.ordered(bytes("c"), ""));
        q.add(new TransmissionSequenceNumber(13), s1.ordered(bytes("d"), "E"));
        // TSN=14 is another stream.
        q.add(new TransmissionSequenceNumber(15), s1.ordered(bytes("e"), "B"));
        q.add(new TransmissionSequenceNumber(16), s1.ordered(bytes("f"), ""));
        q.add(new TransmissionSequenceNumber(17), s1.ordered(bytes("g"), ""));
        q.add(new TransmissionSequenceNumber(18), s1.ordered(bytes("h"), "E"));

        assertEquals(7, q.queuedBytes());
        q.handleForwardTsn(new TransmissionSequenceNumber(13),
                List.of(new SkippedStream.IForwardTsn(
                        StreamKey.ordered(new StreamId(1)), new MessageId(0))));

        var message = q.nextMessage();
        assertNotNull(message);
        assertEquals(new StreamId(1), message.streamId());
        assertArrayEquals(bytes("efgh"), toArray(message.payload()));

        assertEquals(0, q.messagesReadyCount());
        assertNoPartialMessageInQueue(q);

        // The lost chunk comes, but too late. This is actually not a realistic scenario, as the
        // data tracker ensures that this chunk is never fed into the reassembly queue, but let's
        // just validate that it hasn't kept the discarded message and now tries to assemble it.
        q.add(new TransmissionSequenceNumber(11), lost);
        assertEquals(0, q.messagesReadyCount());
    }

    @Test
    void accountForwardTsnSizeInDeferredReset() {
        var q = makeInterleavedQueue();

        q.enterDeferredReset(new TransmissionSequenceNumber(12), List.of(new StreamId(1)));

        assertEquals(0, q.queuedBytes());
        q.handleForwardTsn(new TransmissionSequenceNumber(14), List.of());
        assertTrue(q.queuedBytes() > 0);

        // When deferred Forward TSN are processed, queued_bytes should return to
        // the earlier value.
        q.resetStreamsAndLeaveDeferredReset(List.of(new StreamId(1)));
        assertEquals(0, q.queuedBytes());
    }
}
