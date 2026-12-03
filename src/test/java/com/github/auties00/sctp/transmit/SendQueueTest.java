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
import com.github.auties00.sctp.association.EventSink;
import com.github.auties00.sctp.association.Events;
import com.github.auties00.sctp.sequence.OutgoingMessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.github.auties00.sctp.support.EventAssertions.expectBufferedAmountLow;
import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleEnd;
import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleExpired;
import static com.github.auties00.sctp.support.EventAssertions.expectTotalBufferedAmountLow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SendQueueTest {
    private static final int DEFAULT_PRIORITY = 256;
    private static final int MTU = 1280;
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);
    private static final SocketTime START_TIME = SocketTime.zero();

    private static Optional<SocketEvent> nextEvent(Events events) {
        return Optional.ofNullable(events.nextEvent());
    }

    private static void add(SendQueue q, StreamId sid, PayloadProtocolId ppid, byte[] payload) {
        q.add(START_TIME, new Message(sid, ppid, ByteBuffer.wrap(payload)), SendOptions.defaults());
    }

    @Test
    void emptyBuffer() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        assertEquals(0, q.totalBufferedAmount());
        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void addAndGetSingleChunk() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), PPID, new byte[]{1, 2, 4, 5, 6});
        assertTrue(q.totalBufferedAmount() > 0);
        var chunk = q.produce(START_TIME, MTU);
        assertNotNull(chunk);
        assertTrue(chunk.data().isBeginning());
        assertTrue(chunk.data().isEnd());
    }

    @Test
    void carveOutBeginningMiddleAndEnd() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), PPID, new byte[60]);

        var chunkBeg = q.produce(START_TIME, 20);
        assertNotNull(chunkBeg);
        assertTrue(chunkBeg.data().isBeginning());
        assertFalse(chunkBeg.data().isEnd());

        var chunkMid = q.produce(START_TIME, 20);
        assertNotNull(chunkMid);
        assertFalse(chunkMid.data().isBeginning());
        assertFalse(chunkMid.data().isEnd());

        var chunkEnd = q.produce(START_TIME, 20);
        assertNotNull(chunkEnd);
        assertFalse(chunkEnd.data().isBeginning());
        assertTrue(chunkEnd.data().isEnd());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void getChunksFromTwoMessages() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[60]);
        add(q, new StreamId(3), new PayloadProtocolId(54), new byte[60]);

        var chunkOne = q.produce(START_TIME, MTU);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(new PayloadProtocolId(53), chunkOne.data().ppid());
        assertTrue(chunkOne.data().isBeginning());
        assertTrue(chunkOne.data().isEnd());

        chunkOne = q.produce(START_TIME, MTU);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(3)), chunkOne.data().streamKey());
        assertEquals(new PayloadProtocolId(54), chunkOne.data().ppid());
        assertTrue(chunkOne.data().isBeginning());
        assertTrue(chunkOne.data().isEnd());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void bufferBecomesFullAndEmptied() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        assertTrue(q.totalBufferedAmount() < 1000);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[600]);
        assertTrue(q.totalBufferedAmount() < 1000);

        add(q, new StreamId(3), new PayloadProtocolId(53), new byte[600]);
        assertTrue(q.totalBufferedAmount() >= 1000);

        // However, it's still possible to add messages. It's a soft limit, and it might be
        // necessary to forcefully add messages due to e.g. external fragmentation.

        add(q, new StreamId(5), new PayloadProtocolId(54), new byte[600]);
        assertTrue(q.totalBufferedAmount() >= 1000);

        var chunkOne = q.produce(START_TIME, 1000);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());

        var chunkTwo = q.produce(START_TIME, 1000);
        assertNotNull(chunkTwo);
        assertEquals(StreamKey.ordered(new StreamId(3)), chunkTwo.data().streamKey());

        assertTrue(q.totalBufferedAmount() < 1000);

        var chunkThree = q.produce(START_TIME, 1000);
        assertNotNull(chunkThree);
        assertEquals(StreamKey.ordered(new StreamId(5)), chunkThree.data().streamKey());
        assertEquals(0, q.totalBufferedAmount());
    }

    @Test
    void fragmentsReferenceTheMessageArray() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        var bytes = new byte[2500];
        for (var i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) i;
        }
        // a slice of a larger array, so the fragments' offsets include the buffer's own
        var buffer = ByteBuffer.wrap(bytes, 100, 2300).slice();
        q.add(START_TIME, new Message(new StreamId(1), new PayloadProtocolId(53), buffer),
                SendOptions.defaults());
        var offset = 0;
        while (offset < 2300) {
            var chunk = q.produce(START_TIME, 1000);
            assertNotNull(chunk);
            var data = chunk.data();
            assertSame(bytes, data.payload(), "a fragment is a range of the message's array, not a copy");
            assertEquals(100 + offset, data.payloadOffset());
            assertArrayEquals(java.util.Arrays.copyOfRange(bytes, 100 + offset, 100 + offset + data.payloadLength()),
                    data.payloadBytes());
            offset += data.payloadLength();
        }
        assertEquals(2300, offset);
        assertEquals(0, q.totalBufferedAmount());
    }

    @Test
    void readOnlyPayloadIsCopiedOnce() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        var bytes = new byte[1500];
        q.add(START_TIME, new Message(new StreamId(1), new PayloadProtocolId(53),
                ByteBuffer.wrap(bytes).asReadOnlyBuffer()), SendOptions.defaults());
        var chunk = q.produce(START_TIME, 1000);
        assertNotNull(chunk);
        assertNotSame(bytes, chunk.data().payload());
        assertEquals(0, chunk.data().payloadOffset());
        assertEquals(chunk.data().payloadLength(), chunk.data().payload().length);
    }

    @Test
    void lifetimeDiscardedMessagesDecreaseBufferedAmount() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        var now = START_TIME;
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(54), ByteBuffer.wrap(new byte[100])),
                SendOptions.builder()
                        .lifetime(Duration.ofMillis(1000))
                        .lifecycleId(new LifecycleId(1))
                        .build());
        assertEquals(100, q.bufferedAmount(new StreamId(1)));

        var chunkThree = q.produce(now, 20);
        assertNotNull(chunkThree);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkThree.data().streamKey());
        assertEquals(20, chunkThree.data().payloadLength());
        assertEquals(80, q.bufferedAmount(new StreamId(1)));

        assertNull(q.produce(now.plus(Duration.ofMillis(1001)), MTU));
        assertEquals(0, q.bufferedAmount(new StreamId(1)));
    }

    @Test
    void defaultsToOrderedSend() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[20]);

        var chunkOne = q.produce(START_TIME, MTU);
        assertNotNull(chunkOne);
        assertEquals(new PayloadProtocolId(53), chunkOne.data().ppid());
        assertFalse(chunkOne.data().streamKey().isUnordered());

        q.add(
                START_TIME,
                new Message(new StreamId(1), new PayloadProtocolId(54), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder().unordered(true).build());

        var chunkTwo = q.produce(START_TIME, MTU);
        assertNotNull(chunkTwo);
        assertEquals(new PayloadProtocolId(54), chunkTwo.data().ppid());
        assertTrue(chunkTwo.data().streamKey().isUnordered());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void produceWithLifetimeExpiry() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        var now = START_TIME;

        // Default is no expiry
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(50), ByteBuffer.wrap(new byte[20])),
                SendOptions.defaults());
        assertNotNull(q.produce(now, 100));

        // Add and consume within lifetime
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(50), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder().lifetime(Duration.ofSeconds(2)).build());
        now = now.plus(Duration.ofSeconds(2));
        assertNotNull(q.produce(now, 100));

        // Add and consume just outside lifetime
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(50), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder().lifetime(Duration.ofSeconds(2)).build());
        now = now.plus(Duration.ofMillis(2001));
        assertNull(q.produce(now, 100));

        // A long time after expiry.
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(50), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder().lifetime(Duration.ofSeconds(2)).build());
        now = now.plus(Duration.ofSeconds(1000));
        assertNull(q.produce(now, 100));

        // Expire one message, but produce the second that is not expired.
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(50), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder().lifetime(Duration.ofSeconds(2)).build());
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder().lifetime(Duration.ofSeconds(4)).build());
        now = now.plus(Duration.ofMillis(2001));
        var chunk = q.produce(now, 100);
        assertNotNull(chunk);
        assertEquals(new PayloadProtocolId(51), chunk.data().ppid());
        assertNull(q.produce(now, 100));
    }

    @Test
    void producesNothingElseUntilExpiredStartedMessageIsTaken() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        var now = START_TIME;
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(50), ByteBuffer.wrap(new byte[300])),
                SendOptions.builder().lifetime(Duration.ofSeconds(1)).build());
        add(q, new StreamId(2), new PayloadProtocolId(51), new byte[120]);
        var first = q.produce(now, 100);
        assertNotNull(first);
        assertEquals(StreamKey.ordered(new StreamId(1)), first.data().streamKey());

        // Without message interleaving the placeholder TSN abandoning the expired message must
        // follow its last fragment, so no other fragment is produced before it is taken
        now = now.plus(Duration.ofMillis(1001));
        assertNull(q.produce(now, 100));
        assertEquals(1, q.takeExpiredStartedMessages().size());
        var next = q.produce(now, 100);
        assertNotNull(next);
        assertEquals(StreamKey.ordered(new StreamId(2)), next.data().streamKey());
    }

    @Test
    void discardPartialPackets() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(50), new byte[120]);
        add(q, new StreamId(2), new PayloadProtocolId(51), new byte[120]);

        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertFalse(chunk1.data().isEnd());
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());
        q.discard(new StreamId(1), chunk1.messageId());

        var chunk2 = q.produce(START_TIME, 100);
        assertNotNull(chunk2);
        assertFalse(chunk2.data().isEnd());
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk2.data().streamKey());

        var chunk3 = q.produce(START_TIME, 100);
        assertNotNull(chunk3);
        assertTrue(chunk3.data().isEnd());
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk3.data().streamKey());

        // Calling it again shouldn't cause issues.
        q.discard(new StreamId(1), chunk1.messageId());
        assertNull(q.produce(START_TIME, 100));
    }

    @Test
    void prepareResetStreamsDiscardsStream() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[]{1, 2, 3});
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[]{1, 2, 3, 4, 5});
        assertEquals(8, q.totalBufferedAmount());

        q.prepareResetStream(new StreamId(1));
        assertEquals(5, q.totalBufferedAmount());

        assertEquals(List.of(new StreamId(1)), q.takeStreamsReadyToReset());
        q.commitResetStreams();
        q.prepareResetStream(new StreamId(2));
        assertEquals(0, q.totalBufferedAmount());
    }

    @Test
    void prepareResetStreamsNotPartialPackets() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[120]);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[120]);
        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(50, chunkOne.data().payloadLength());

        assertEquals(2 * 120 - 50, q.totalBufferedAmount());

        q.prepareResetStream(new StreamId(1));
        assertEquals(120 - 50, q.totalBufferedAmount());
    }

    @Test
    void enqueuedItemsArePausedDuringStreamReset() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.prepareResetStream(new StreamId(1));
        assertEquals(0, q.totalBufferedAmount());

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertEquals(50, q.totalBufferedAmount());

        assertNull(q.produce(START_TIME, 50));
        assertTrue(q.hasStreamsReadyToBeReset());
        assertEquals(List.of(new StreamId(1)), q.takeStreamsReadyToReset());

        q.commitResetStreams();
        assertEquals(50, q.totalBufferedAmount());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(50, chunkOne.data().payloadLength());

        assertEquals(0, q.totalBufferedAmount());
    }

    @Test
    void pausedStreamsStillSendPartialMessagesUntilEnd() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[100]);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[100]);
        assertEquals(200, q.totalBufferedAmount());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(50, chunkOne.data().payloadLength());
        assertEquals(150, q.totalBufferedAmount());

        // This will stop the second message from being sent.
        q.prepareResetStream(new StreamId(1));
        assertEquals(50, q.totalBufferedAmount());

        // Add a new message, added after the stream was paused. It should not be sent.
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[100]);
        assertEquals(150, q.totalBufferedAmount());

        // Should still produce fragments until end of message.
        var chunkTwo = q.produce(START_TIME, 50);
        assertNotNull(chunkTwo);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkTwo.data().streamKey());
        assertEquals(50, chunkTwo.data().payloadLength());
        assertEquals(100, q.totalBufferedAmount());

        // But shouldn't produce any more messages as the stream is paused.
        assertNull(q.produce(START_TIME, 50));
    }

    @Test
    void committingResetsSsn() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertEquals(100, q.totalBufferedAmount());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(new StreamSequenceNumber(0), chunkOne.data().ssn());

        var chunkTwo = q.produce(START_TIME, 50);
        assertNotNull(chunkTwo);
        assertEquals(new StreamSequenceNumber(1), chunkTwo.data().ssn());

        q.prepareResetStream(new StreamId(1));
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertTrue(q.hasStreamsReadyToBeReset());
        assertEquals(List.of(new StreamId(1)), q.takeStreamsReadyToReset());
        q.commitResetStreams();

        var chunkThree = q.produce(START_TIME, 50);
        assertNotNull(chunkThree);
        assertEquals(new StreamSequenceNumber(0), chunkThree.data().ssn());
    }

    @Test
    void committingDoesNotResetMessageId() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertEquals(100, q.totalBufferedAmount());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(new OutgoingMessageId(0), chunkOne.messageId());

        var chunkTwo = q.produce(START_TIME, 50);
        assertNotNull(chunkTwo);
        assertEquals(new OutgoingMessageId(1), chunkTwo.messageId());

        q.prepareResetStream(new StreamId(1));
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertTrue(q.hasStreamsReadyToBeReset());
        assertEquals(List.of(new StreamId(1)), q.takeStreamsReadyToReset());
        q.commitResetStreams();

        var chunkThree = q.produce(START_TIME, 50);
        assertNotNull(chunkThree);
        assertEquals(new OutgoingMessageId(2), chunkThree.messageId());
    }

    @Test
    void committingResetsSsnForPausedStreamsOnly() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        add(q, new StreamId(3), new PayloadProtocolId(53), new byte[50]);
        assertEquals(100, q.totalBufferedAmount());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(new StreamSequenceNumber(0), chunkOne.data().ssn());
        var chunkTwo = q.produce(START_TIME, 50);
        assertNotNull(chunkTwo);
        assertEquals(new StreamSequenceNumber(0), chunkTwo.data().ssn());

        q.prepareResetStream(new StreamId(3));

        // Send two more messages: SID 3 will buffer, SID 1 will send.
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        add(q, new StreamId(3), new PayloadProtocolId(53), new byte[50]);
        assertTrue(q.hasStreamsReadyToBeReset());
        assertEquals(List.of(new StreamId(3)), q.takeStreamsReadyToReset());
        q.commitResetStreams();

        chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(new StreamSequenceNumber(1), chunkOne.data().ssn());
        chunkTwo = q.produce(START_TIME, 50);
        assertNotNull(chunkTwo);
        assertEquals(StreamKey.ordered(new StreamId(3)), chunkTwo.data().streamKey());
        assertEquals(new StreamSequenceNumber(0), chunkTwo.data().ssn());
    }

    @Test
    void rollBackResumesSsn() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertEquals(100, q.totalBufferedAmount());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(new StreamSequenceNumber(0), chunkOne.data().ssn());
        var chunkTwo = q.produce(START_TIME, 50);
        assertNotNull(chunkTwo);
        assertEquals(new StreamSequenceNumber(1), chunkTwo.data().ssn());

        q.prepareResetStream(new StreamId(1));

        // Buffered
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[50]);
        assertTrue(q.hasStreamsReadyToBeReset());
        assertEquals(List.of(new StreamId(1)), q.takeStreamsReadyToReset());
        q.rollbackResetStreams();

        chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(new StreamSequenceNumber(2), chunkOne.data().ssn());
    }

    @Test
    void returnsFragmentsForOneMessageBeforeMovingToNext() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[200]);
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[200]);

        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());

        var chunk2 = q.produce(START_TIME, 100);
        assertNotNull(chunk2);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk2.data().streamKey());

        var chunk3 = q.produce(START_TIME, 100);
        assertNotNull(chunk3);
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk3.data().streamKey());

        var chunk4 = q.produce(START_TIME, 100);
        assertNotNull(chunk4);
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk4.data().streamKey());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void returnsAlsoSmallFragmentsBeforeMovingToNext() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[101]);
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[101]);

        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());
        assertEquals(100, chunk1.data().payloadLength());

        var chunk2 = q.produce(START_TIME, 100);
        assertNotNull(chunk2);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk2.data().streamKey());
        assertEquals(1, chunk2.data().payloadLength());

        var chunk3 = q.produce(START_TIME, 100);
        assertNotNull(chunk3);
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk3.data().streamKey());
        assertEquals(100, chunk3.data().payloadLength());

        var chunk4 = q.produce(START_TIME, 100);
        assertNotNull(chunk4);
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk4.data().streamKey());
        assertEquals(1, chunk4.data().payloadLength());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void willCycleInRoundRobinFashionBetweenStreams() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[1]);
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[2]);
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[3]);
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[4]);
        add(q, new StreamId(3), new PayloadProtocolId(53), new byte[5]);
        add(q, new StreamId(3), new PayloadProtocolId(53), new byte[6]);
        add(q, new StreamId(4), new PayloadProtocolId(53), new byte[7]);
        add(q, new StreamId(4), new PayloadProtocolId(53), new byte[8]);

        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());
        assertEquals(1, chunk1.data().payloadLength());

        var chunk2 = q.produce(START_TIME, 100);
        assertNotNull(chunk2);
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk2.data().streamKey());
        assertEquals(3, chunk2.data().payloadLength());

        var chunk3 = q.produce(START_TIME, 100);
        assertNotNull(chunk3);
        assertEquals(StreamKey.ordered(new StreamId(3)), chunk3.data().streamKey());
        assertEquals(5, chunk3.data().payloadLength());

        var chunk4 = q.produce(START_TIME, 100);
        assertNotNull(chunk4);
        assertEquals(StreamKey.ordered(new StreamId(4)), chunk4.data().streamKey());
        assertEquals(7, chunk4.data().payloadLength());

        var chunk5 = q.produce(START_TIME, 100);
        assertNotNull(chunk5);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk5.data().streamKey());
        assertEquals(2, chunk5.data().payloadLength());

        var chunk6 = q.produce(START_TIME, 100);
        assertNotNull(chunk6);
        assertEquals(StreamKey.ordered(new StreamId(2)), chunk6.data().streamKey());
        assertEquals(4, chunk6.data().payloadLength());

        var chunk7 = q.produce(START_TIME, 100);
        assertNotNull(chunk7);
        assertEquals(StreamKey.ordered(new StreamId(3)), chunk7.data().streamKey());
        assertEquals(6, chunk7.data().payloadLength());

        var chunk8 = q.produce(START_TIME, 100);
        assertNotNull(chunk8);
        assertEquals(StreamKey.ordered(new StreamId(4)), chunk8.data().streamKey());
        assertEquals(8, chunk8.data().payloadLength());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void doesntTriggerOnBufferedAmountLowWhenSetToZero() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);
        q.setBufferedAmountLowThreshold(new StreamId(1), 0);
        expectNoEvent(nextEvent(events));
    }

    @Test
    void triggersOnBufferedAmountAtZeroLowWhenSent() {
        // Note: Default low threshold on streams is zero.
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);
        add(q, new StreamId(1), PPID, new byte[1]);
        assertEquals(1, q.bufferedAmount(new StreamId(1)));

        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());
        assertEquals(1, chunk1.data().payloadLength());

        var streamId = expectBufferedAmountLow(nextEvent(events));
        assertEquals(new StreamId(1), streamId);
        expectNoEvent(nextEvent(events));
    }

    @Test
    void willRetriggerOnBufferedAmountLowIfAddingMore() {
        // Note: Default low threshold on streams is zero.
        var events = new Events();
        var q = new SendQueue(MTU, SctpOptions.defaults(), events);

        add(q, new StreamId(1), PPID, new byte[1]);
        assertEquals(1, q.bufferedAmount(new StreamId(1)));
        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());
        assertEquals(1, chunk1.data().payloadLength());
        var streamId = expectBufferedAmountLow(nextEvent(events));
        assertEquals(new StreamId(1), streamId);

        add(q, new StreamId(1), PPID, new byte[1]);
        assertEquals(1, q.bufferedAmount(new StreamId(1)));
        chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk1.data().streamKey());
        assertEquals(1, chunk1.data().payloadLength());
        streamId = expectBufferedAmountLow(nextEvent(events));
        assertEquals(new StreamId(1), streamId);

        expectNoEvent(nextEvent(events));
    }

    @Test
    void onlyTriggersWhenTransitioningFromAboveToBelowOrEqual() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);
        q.setBufferedAmountLowThreshold(new StreamId(1), 20);

        add(q, new StreamId(1), PPID, new byte[10]);
        assertEquals(10, q.bufferedAmount(new StreamId(1)));
        var chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(10, chunk.data().payloadLength());
        expectNoEvent(nextEvent(events));

        add(q, new StreamId(1), PPID, new byte[20]);
        assertEquals(20, q.bufferedAmount(new StreamId(1)));
        chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(20, chunk.data().payloadLength());
        expectNoEvent(nextEvent(events));

        add(q, new StreamId(1), PPID, new byte[21]);
        assertEquals(21, q.bufferedAmount(new StreamId(1)));
        chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(21, chunk.data().payloadLength());
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));
    }

    @Test
    void willTriggerOnBufferedAmountLowSetAboveZero() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);
        q.setBufferedAmountLowThreshold(new StreamId(1), 700);

        add(q, new StreamId(1), PPID, new byte[1000]);

        var chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(100, chunk.data().payloadLength());
        assertEquals(900, q.bufferedAmount(new StreamId(1)));
        expectNoEvent(nextEvent(events));

        chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(100, chunk.data().payloadLength());
        assertEquals(800, q.bufferedAmount(new StreamId(1)));
        expectNoEvent(nextEvent(events));

        chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(100, chunk.data().payloadLength());
        assertEquals(700, q.bufferedAmount(new StreamId(1)));
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));

        // Doesn't trigger when reducing even further.
        chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(100, chunk.data().payloadLength());
        assertEquals(600, q.bufferedAmount(new StreamId(1)));
        expectNoEvent(nextEvent(events));
    }

    @Test
    void willRetriggerOnBufferedAmountLowSetAboveZero() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);
        q.setBufferedAmountLowThreshold(new StreamId(1), 700);

        add(q, new StreamId(1), PPID, new byte[1000]);

        var chunk = q.produce(START_TIME, 400);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(400, chunk.data().payloadLength());
        assertEquals(600, q.bufferedAmount(new StreamId(1)));
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));

        add(q, new StreamId(1), PPID, new byte[200]);
        assertEquals(800, q.bufferedAmount(new StreamId(1)));

        chunk = q.produce(START_TIME, 200);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(200, chunk.data().payloadLength());
        assertEquals(600, q.bufferedAmount(new StreamId(1)));
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));
    }

    @Test
    void triggersOnBufferedAmountLowOnThresholdChanged() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);
        add(q, new StreamId(1), PPID, new byte[100]);

        // Modifying the threshold, still under buffered_amount, should not trigger.
        q.setBufferedAmountLowThreshold(new StreamId(1), 50);
        q.setBufferedAmountLowThreshold(new StreamId(1), 99);
        expectNoEvent(nextEvent(events));

        // When the threshold reaches buffered_amount, it will trigger.
        q.setBufferedAmountLowThreshold(new StreamId(1), 100);
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));

        // But not when it's set low again.
        q.setBufferedAmountLowThreshold(new StreamId(1), 50);
        expectNoEvent(nextEvent(events));

        // But it will trigger when it overshoots.
        q.setBufferedAmountLowThreshold(new StreamId(1), 150);
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));

        // But not when it's set low again.
        q.setBufferedAmountLowThreshold(new StreamId(1), 0);
        expectNoEvent(nextEvent(events));
    }

    @Test
    void onTotalBufferedAmountLowDoesNotTriggerOnBufferFillingUp() {
        var events = new Events();
        var options = SctpOptions.builder().totalBufferedAmountLowThreshold(700).build();
        var q = new SendQueue(MTU, options, events);
        add(q, new StreamId(1), PPID, new byte[699]);
        assertEquals(699, q.bufferedAmount(new StreamId(1)));

        // Will not trigger if going above but never below.
        add(q, new StreamId(1), PPID, new byte[2]);
        assertEquals(701, q.bufferedAmount(new StreamId(1)));
    }

    @Test
    void triggersOnTotalBufferedAmountLowWhenCrossing() {
        var events = new Events();
        var options = SctpOptions.builder().totalBufferedAmountLowThreshold(700).build();
        var q = new SendQueue(MTU, options, events);
        add(q, new StreamId(1), PPID, new byte[700]);
        assertEquals(700, q.bufferedAmount(new StreamId(1)));
        expectNoEvent(nextEvent(events));

        // Reaches it.
        add(q, new StreamId(1), PPID, new byte[1]);
        expectNoEvent(nextEvent(events));

        // Drain it a bit: will trigger.
        var chunk = q.produce(START_TIME, 200);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        expectTotalBufferedAmountLow(nextEvent(events));
    }

    @Test
    void willStayInAStreamAsLongAsThatMessageIsSending() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(q, new StreamId(5), new PayloadProtocolId(53), new byte[1]);

        var chunk1 = q.produce(START_TIME, 100);
        assertNotNull(chunk1);
        assertEquals(StreamKey.ordered(new StreamId(5)), chunk1.data().streamKey());
        assertEquals(1, chunk1.data().payloadLength());

        // Next, it should pick a different stream.
        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[200]);

        var chunk2 = q.produce(START_TIME, 100);
        assertNotNull(chunk2);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk2.data().streamKey());
        assertEquals(100, chunk2.data().payloadLength());

        // It should still stay on the Stream1 now, even if might be tempted to switch to this
        // stream, as it's the stream following 5.
        add(q, new StreamId(6), new PayloadProtocolId(53), new byte[1]);

        var chunk3 = q.produce(START_TIME, 100);
        assertNotNull(chunk3);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk3.data().streamKey());
        assertEquals(100, chunk3.data().payloadLength());

        // After stream id 1 is complete, it's time to do stream 6.
        var chunk4 = q.produce(START_TIME, 100);
        assertNotNull(chunk4);
        assertEquals(StreamKey.ordered(new StreamId(6)), chunk4.data().streamKey());
        assertEquals(1, chunk4.data().payloadLength());

        assertNull(q.produce(START_TIME, MTU));
    }

    @Test
    void streamsHaveInitialPriority() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        assertEquals(DEFAULT_PRIORITY, q.priority(new StreamId(1)));

        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[1]);
        assertEquals(DEFAULT_PRIORITY, q.priority(new StreamId(2)));
    }

    @Test
    void canChangeStreamPriority() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        q.setPriority(new StreamId(1), 42);
        assertEquals(42, q.priority(new StreamId(1)));

        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[1]);
        q.setPriority(new StreamId(2), 42);
        assertEquals(42, q.priority(new StreamId(2)));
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

    private static SendQueue handoverQueue(SendQueue q, EventSink events) {
        assertTrue(q.handoverReadiness().isReady());

        var state = q.addToHandoverState(defaultHandoverState());

        var q2 = new SendQueue(MTU, SctpOptions.defaults(), events);
        q2.restoreFromState(state);
        return q2;
    }

    @Test
    void willHandoverPriority() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        q.setPriority(new StreamId(1), 42);
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[1]);
        q.setPriority(new StreamId(2), 34);

        var chunk = q.produce(START_TIME, MTU);
        assertNotNull(chunk);
        assertTrue(chunk.data().isBeginning());
        assertTrue(chunk.data().isEnd());

        var q2 = handoverQueue(q, new Events());
        assertEquals(42, q2.priority(new StreamId(1)));
        assertEquals(34, q2.priority(new StreamId(2)));
    }

    @Test
    void isNotHandoverReadyWithPendingData() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        assertTrue(q.handoverReadiness().isReady());

        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[1]);
        assertEquals(HandoverReadiness.SEND_QUEUE_NOT_EMPTY, q.handoverReadiness());

        q.produce(START_TIME, MTU);
        assertTrue(q.handoverReadiness().isReady());
    }

    @Test
    void willSendMessagesByPrio() {
        var now = START_TIME;
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.enableMessageInterleaving(true);

        q.setPriority(new StreamId(1), 10);
        q.setPriority(new StreamId(2), 20);
        q.setPriority(new StreamId(3), 30);

        add(q, new StreamId(1), new PayloadProtocolId(53), new byte[40]);
        add(q, new StreamId(2), new PayloadProtocolId(53), new byte[20]);
        add(q, new StreamId(3), new PayloadProtocolId(53), new byte[10]);

        var streams = new ArrayList<Integer>();
        for (var i = 0; i < 7; i++) {
            var chunk = q.produce(now, 10);
            assertNotNull(chunk);
            streams.add(chunk.data().streamKey().id().value());
        }
        assertNull(q.produce(now, 100));

        assertEquals(List.of(3, 2, 2, 1, 1, 1, 1), streams);
    }

    @Test
    void willSendLifecycleExpireWhenExpiredInSendQueue() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);

        var now = START_TIME;
        q.add(
                now,
                new Message(new StreamId(1), new PayloadProtocolId(54), ByteBuffer.wrap(new byte[20])),
                SendOptions.builder()
                        .lifetime(Duration.ofMillis(1000))
                        .lifecycleId(new LifecycleId(1))
                        .build());

        expectNoEvent(nextEvent(events));
        assertNull(q.produce(now.plus(Duration.ofMillis(1001)), MTU));
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));
        assertEquals(new LifecycleId(1), expectLifecycleExpired(nextEvent(events)));
        assertEquals(new LifecycleId(1), expectLifecycleEnd(nextEvent(events)));
        expectNoEvent(nextEvent(events));
    }

    @Test
    void willSendLifecycleExpireWhenDiscardingDuringPause() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);

        var now = START_TIME;
        q.add(
                now,
                new Message(new StreamId(1), PPID, ByteBuffer.wrap(new byte[120])),
                SendOptions.builder().lifecycleId(new LifecycleId(1)).build());
        q.add(
                now,
                new Message(new StreamId(1), PPID, ByteBuffer.wrap(new byte[120])),
                SendOptions.builder().lifecycleId(new LifecycleId(2)).build());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(240 - 50, q.totalBufferedAmount());
        expectNoEvent(nextEvent(events));

        q.prepareResetStream(new StreamId(1));

        assertEquals(120 - 50, q.totalBufferedAmount());
        assertEquals(new LifecycleId(2), expectLifecycleExpired(nextEvent(events)));
        assertEquals(new LifecycleId(2), expectLifecycleEnd(nextEvent(events)));
        expectNoEvent(nextEvent(events));
    }

    @Test
    void willSendLifecycleExpireWhenDiscardingExplicitly() {
        var events = new Events();

        var q = new SendQueue(MTU, SctpOptions.defaults(), events);

        var now = START_TIME;
        q.add(
                now,
                new Message(new StreamId(1), PPID, ByteBuffer.wrap(new byte[120])),
                SendOptions.builder().lifecycleId(new LifecycleId(1)).build());

        var chunkOne = q.produce(START_TIME, 50);
        assertNotNull(chunkOne);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunkOne.data().streamKey());
        assertEquals(120 - 50, q.totalBufferedAmount());
        expectNoEvent(nextEvent(events));

        q.discard(new StreamId(1), chunkOne.messageId());
        assertEquals(0, q.totalBufferedAmount());
        assertEquals(new StreamId(1), expectBufferedAmountLow(nextEvent(events)));
        assertEquals(new LifecycleId(1), expectLifecycleExpired(nextEvent(events)));
        assertEquals(new LifecycleId(1), expectLifecycleEnd(nextEvent(events)));
        expectNoEvent(nextEvent(events));
    }

    @Test
    void handoverRestoresStreamCounters() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());

        q.add(
                START_TIME,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])),
                SendOptions.defaults());

        // Add a message and consume it to increase the sequence number on that stream.
        var chunk = q.produce(START_TIME, MTU);
        assertNotNull(chunk);
        assertEquals(StreamKey.ordered(new StreamId(1)), chunk.data().streamKey());
        assertEquals(new StreamSequenceNumber(0), chunk.data().ssn());

        var state = q.addToHandoverState(defaultHandoverState());

        assertEquals(1, state.transmission().streams().size());
        var s = state.transmission().streams().get(0);
        // Peek into the handover state to check that the next ssn is correct.
        assertEquals(1, s.nextSsn());

        var q2 = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q2.restoreFromState(state);

        // On the restored queue, consuming a new message should yield the next ssn.
        q2.add(
                START_TIME,
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])),
                SendOptions.defaults());

        var chunk2 = q2.produce(START_TIME, MTU);
        assertNotNull(chunk2);
        assertEquals(new StreamSequenceNumber(1), chunk2.data().ssn());
    }

    @Test
    void interleavingStartsNewMessagesOnlyWithinHalfThePeerWindow() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.enableMessageInterleaving(true);
        // A window of four messages leaves two to started messages: two are interleaved, never three.
        q.limitInterleavedMessages(4 * 2 * MTU);
        for (var stream = 1; stream <= 4; stream++) {
            add(q, new StreamId(stream), PPID, new byte[2 * MTU]);
        }
        var started = new java.util.LinkedHashSet<Integer>();
        var open = new java.util.HashSet<Integer>();
        var maxOpen = 0;
        var produced = 0;
        DataToSend chunk;
        while ((chunk = q.produce(START_TIME, MTU)) != null) {
            var stream = chunk.data().streamKey().id().value();
            started.add(stream);
            if (chunk.data().isEnd()) {
                open.remove(stream);
            } else {
                open.add(stream);
            }
            maxOpen = Math.max(maxOpen, open.size());
            produced++;
        }
        assertEquals(8, produced);
        assertEquals(java.util.Set.of(1, 2, 3, 4), started);
        assertEquals(2, maxOpen, "messages were not interleaved, or more than fit were started");
    }

    @Test
    void interleavingStartsAMessageLargerThanTheLimitWhenNoOtherIsStarted() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.enableMessageInterleaving(true);
        q.limitInterleavedMessages(10);
        add(q, new StreamId(1), PPID, new byte[30]);
        add(q, new StreamId(2), PPID, new byte[30]);
        var streams = new ArrayList<Integer>();
        DataToSend chunk;
        while ((chunk = q.produce(START_TIME, 10)) != null) {
            streams.add(chunk.data().streamKey().id().value());
        }
        assertEquals(List.of(1, 1, 1, 2, 2, 2), streams);
    }

    @Test
    void discardedStartedMessageReleasesTheLimit() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.enableMessageInterleaving(true);
        // 30 bytes of started messages: one 20-byte message at a time.
        q.limitInterleavedMessages(60);
        add(q, new StreamId(1), PPID, new byte[20]);
        add(q, new StreamId(2), PPID, new byte[20]);
        var first = q.produce(START_TIME, 5);
        assertNotNull(first);
        var second = q.produce(START_TIME, 5);
        assertNotNull(second);
        assertEquals(first.data().streamKey().id(), second.data().streamKey().id(),
                "a second message was started beyond the limit");
        q.discard(first.data().streamKey().id(), first.messageId());
        var next = q.produce(START_TIME, 5);
        assertNotNull(next);
        assertFalse(first.data().streamKey().id().equals(next.data().streamKey().id()));
        assertTrue(next.data().isBeginning());
    }

    @Test
    void interleavingSendsAMessageThatFitsOneFragmentWhateverTheLimit() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.enableMessageInterleaving(true);
        // One 100-fragment message takes the whole limit.
        q.limitInterleavedMessages(2 * 100 * MTU);
        add(q, new StreamId(1), PPID, new byte[100 * MTU]);
        var first = q.produce(START_TIME, MTU);
        assertNotNull(first);
        assertEquals(1, first.data().streamKey().id().value());
        // A message of one fragment is complete on arrival, so the limit does not hold it; one of
        // two fragments, and an unfinished streaming message, would wait in the reassembly buffer.
        add(q, new StreamId(2), PPID, new byte[11]);
        add(q, new StreamId(3), PPID, new byte[2 * MTU]);
        var streaming = q.addStreaming(START_TIME, new StreamId(4), PPID, SendOptions.defaults());
        assertTrue(q.pushStreaming(streaming, new byte[11]));
        var small = -1;
        var produced = 1;
        DataToSend chunk;
        while ((chunk = q.produce(START_TIME, MTU)) != null) {
            produced++;
            var stream = chunk.data().streamKey().id().value();
            if (stream == 2) {
                assertTrue(chunk.data().isBeginning() && chunk.data().isEnd());
                small = produced;
            } else if (stream != 1) {
                assertTrue(produced > 100, "stream " + stream + " started within a full limit, at fragment " + produced);
            }
        }
        assertTrue(small > 0 && small <= 4, "the one-fragment message was fragment " + small + " of " + produced);
    }

    @Test
    void interleavingHoldsAMessageThatDoesNotFitTheRoomOfTheFragment() {
        var q = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        q.enableMessageInterleaving(true);
        q.limitInterleavedMessages(2 * 100 * MTU);
        add(q, new StreamId(1), PPID, new byte[100 * MTU]);
        assertNotNull(q.produce(START_TIME, MTU));
        add(q, new StreamId(2), PPID, new byte[200]);
        // The packet has room for 100 bytes: the 200-byte message would be started, not sent whole.
        var chunk = q.produce(START_TIME, 100);
        assertNotNull(chunk);
        assertEquals(1, chunk.data().streamKey().id().value());
        chunk = q.produce(START_TIME, MTU);
        assertNotNull(chunk);
        assertEquals(2, chunk.data().streamKey().id().value());
        assertTrue(chunk.data().isBeginning() && chunk.data().isEnd());
    }
}
