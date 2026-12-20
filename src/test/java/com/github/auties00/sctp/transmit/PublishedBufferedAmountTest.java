// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.association.Events;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The buffered amounts {@link SendQueue} publishes for other threads: they follow the amounts the
 * queue keeps through every change, for any stream identifier, and a reader racing the owner
 * reads only values the owner stored, including on the directory pages the owner creates
 * meanwhile. The release and acquire ordering itself cannot be shown failing here: on a strongly
 * ordered host plain accesses pass these tests too, so they guard the values and the structure
 * a racing read goes through, not the ordering.
 */
class PublishedBufferedAmountTest {
    private static final int MTU = 1280;
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);
    private static final SocketTime START_TIME = SocketTime.zero();

    private static void add(SendQueue queue, int stream, int size) {
        queue.add(START_TIME, new Message(new StreamId(stream), PPID, ByteBuffer.wrap(new byte[size])),
                SendOptions.defaults());
    }

    private static void assertPublished(SendQueue queue, int... streams) {
        for (var stream : streams) {
            var id = new StreamId(stream);
            assertEquals(queue.bufferedAmount(id), queue.publishedBufferedAmount(id), "stream " + stream);
        }
        assertEquals(queue.totalBufferedAmount(), queue.publishedTotalBufferedAmount());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 255, 256, 4095, 65535})
    @DisplayName("publishes the amount of a stream wherever its identifier falls in the directory")
    void everyIdentifier(int stream) {
        var queue = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        assertEquals(0, queue.publishedBufferedAmount(new StreamId(stream)));
        add(queue, stream, 700);
        assertEquals(700, queue.publishedBufferedAmount(new StreamId(stream)));
        assertEquals(700, queue.publishedTotalBufferedAmount());
        var neighbour = stream == 65535 ? stream - 1 : stream + 1;
        assertEquals(0, queue.publishedBufferedAmount(new StreamId(neighbour)));
    }

    @Test
    @DisplayName("follows the queue's amounts through adds, produced fragments, discards, expiry and resets")
    void followsEveryChange() {
        var queue = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(queue, 1, 3000);
        add(queue, 2, 500);
        add(queue, 300, 2000);
        assertPublished(queue, 1, 2, 300);

        var fragment = queue.produce(START_TIME, 1000);
        assertNotNull(fragment);
        assertPublished(queue, 1, 2, 300);

        queue.discard(fragment.data().streamKey().id(), fragment.messageId());
        assertPublished(queue, 1, 2, 300);

        queue.prepareResetStream(new StreamId(300));
        assertPublished(queue, 1, 2, 300);
        assertEquals(List.of(new StreamId(300)), queue.takeStreamsReadyToReset());
        queue.commitResetStreams();
        assertPublished(queue, 1, 2, 300);

        queue.add(START_TIME, new Message(new StreamId(2), PPID, ByteBuffer.wrap(new byte[400])),
                SendOptions.builder().lifetime(Duration.ofMillis(10)).build());
        assertPublished(queue, 1, 2, 300);
        while (queue.produce(START_TIME.plus(Duration.ofSeconds(1)), MTU) != null) {
            assertPublished(queue, 1, 2, 300);
        }
        assertPublished(queue, 1, 2, 300);
        assertEquals(0, queue.publishedTotalBufferedAmount());
    }

    @Test
    @DisplayName("publishes the streams a restored queue starts with")
    void restoredStreams() {
        var queue = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        add(queue, 7, 100);
        assertNotNull(queue.produce(START_TIME, MTU));
        var state = queue.addToHandoverState(new SuspendedAssociation(
                SuspendedAssociation.State.CLOSED, 0, 0, 0, 0, 0,
                new SuspendedAssociation.Capabilities(false, false, false, false, 0, 0),
                new SuspendedAssociation.Transmission(0, 0, 0, 0, 0, 0, List.of()),
                new SuspendedAssociation.Receive(false, 0, 0, 0, 0, List.of(), List.of())));

        var restored = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        restored.restoreFromState(state);
        assertEquals(0, restored.publishedBufferedAmount(new StreamId(7)));
        add(restored, 7, 900);
        assertEquals(900, restored.publishedBufferedAmount(new StreamId(7)));
        assertPublished(restored, 7);
    }

    @Test
    @DisplayName("lets a reader racing the owner read only the amounts the owner stored on one stream")
    void racingReader() throws Exception {
        var queue = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        var stop = new AtomicBoolean();
        var failure = new AtomicReference<String>();
        var stream = new StreamId(513);
        // Every message is 1000 bytes and is produced whole, so the amounts are multiples of 1000
        var reader = Thread.ofPlatform().start(() -> {
            while (!stop.get()) {
                var amount = queue.publishedBufferedAmount(stream);
                var total = queue.publishedTotalBufferedAmount();
                if (amount % 1000 != 0 || amount < 0 || amount > 2000
                        || total % 1000 != 0 || total < 0 || total > 2000) {
                    failure.compareAndSet(null, "read " + amount + " and " + total);
                }
            }
        });
        try {
            for (var round = 0; round < 20_000; round++) {
                add(queue, 513, 1000);
                add(queue, 513, 1000);
                assertNotNull(queue.produce(START_TIME, MTU));
                assertNotNull(queue.produce(START_TIME, MTU));
            }
        } finally {
            stop.set(true);
            reader.join();
        }
        assertNull(failure.get());
        assertEquals(0, queue.publishedBufferedAmount(stream));
        assertEquals(0, queue.publishedTotalBufferedAmount());
    }

    @Test
    @DisplayName("lets a reader racing the owner through new directory pages read only the amounts the owner stored")
    void racingReaderOnNewPages() throws Exception {
        var queue = new SendQueue(MTU, SctpOptions.defaults(), new Events());
        var stop = new AtomicBoolean();
        var failure = new AtomicReference<String>();
        // One stream on each page but the first, every page created while the reader looks at it
        var reader = Thread.ofPlatform().start(() -> {
            while (!stop.get()) {
                for (var page = 1; page < 256; page++) {
                    var amount = queue.publishedBufferedAmount(new StreamId(page << 8 | page));
                    if (amount != 0 && amount != 1000) {
                        failure.compareAndSet(null, "read " + amount + " on page " + page);
                    }
                }
            }
        });
        try {
            for (var page = 1; page < 256; page++) {
                add(queue, page << 8 | page, 1000);
            }
            // Let the reader find the last page before it stops
            var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (queue.publishedBufferedAmount(new StreamId(255 << 8 | 255)) != 1000
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
        } finally {
            stop.set(true);
            reader.join();
        }
        assertNull(failure.get());
        for (var page = 1; page < 256; page++) {
            assertEquals(1000, queue.publishedBufferedAmount(new StreamId(page << 8 | page)), "page " + page);
        }
        assertEquals(255 * 1000, queue.publishedTotalBufferedAmount());
    }
}
