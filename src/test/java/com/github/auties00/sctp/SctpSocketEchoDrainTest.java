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

package com.github.auties00.sctp;

import com.github.auties00.sctp.exception.AssociationAbortedException;
import com.github.auties00.sctp.support.SyncPushPipe;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The packets a synchronous pipe echoes into a socket's writes: fed by the writing thread past
 * the end of its write, handed to the writer thread after a burst or while the feeding thread
 * runs a handler that waits for them, and fed to the engine in the order the peer sent them,
 * whichever threads feed them. The peer's clock stands still, so it answers only from inside the
 * socket's writes, and the socket's retransmission timer is far longer than any test.
 */
@Timeout(60)
class SctpSocketEchoDrainTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final PayloadProtocolId BINARY = PayloadProtocolId.of(53);
    private static final StreamId STREAM = StreamId.of(1);
    private static final Duration LONG_TIMEOUT = Duration.ofSeconds(30);
    private static final String WRITER = "sctp-writer";

    private static final int DATA = 0;
    private static final int SACK = 3;
    private static final int I_DATA = 64;

    /**
     * Checks that the packets fed to an engine carry the peer's DATA in transmission order and
     * its acknowledgements never moving back, which the peer, sending each TSN once and
     * acknowledging cumulatively, guarantees for packets fed in the order it wrote them.
     */
    private static final class FeedOrder {
        private final AtomicReference<String> violation = new AtomicReference<>();
        private final AtomicInteger dataChunks = new AtomicInteger();
        private final AtomicInteger acknowledgements = new AtomicInteger();
        // Only written by the hook, which runs with the socket's lock held
        private boolean seenData;
        private int lastTsn;
        private boolean seenAck;
        private int lastAck;

        void accept(ByteBuffer packet) {
            var bytes = packet.array();
            var limit = packet.limit();
            for (var offset = 12; offset + 4 <= limit; ) {
                var type = bytes[offset] & 0xFF;
                var length = ((bytes[offset + 2] & 0xFF) << 8) | (bytes[offset + 3] & 0xFF);
                if (length < 4) {
                    return;
                }
                if (offset + 8 <= limit) {
                    var value = ((bytes[offset + 4] & 0xFF) << 24) | ((bytes[offset + 5] & 0xFF) << 16)
                            | ((bytes[offset + 6] & 0xFF) << 8) | (bytes[offset + 7] & 0xFF);
                    if (type == DATA || type == I_DATA) {
                        dataChunks.incrementAndGet();
                        if (seenData && value - lastTsn <= 0) {
                            violation.compareAndSet(null, "TSN " + Integer.toUnsignedString(value)
                                    + " fed after " + Integer.toUnsignedString(lastTsn));
                        }
                        seenData = true;
                        lastTsn = value;
                    } else if (type == SACK) {
                        acknowledgements.incrementAndGet();
                        if (seenAck && value - lastAck < 0) {
                            violation.compareAndSet(null, "cumulative TSN ack "
                                    + Integer.toUnsignedString(value) + " fed after "
                                    + Integer.toUnsignedString(lastAck));
                        }
                        seenAck = true;
                        lastAck = value;
                    }
                }
                offset += (length + 3) & ~3;
            }
        }
    }

    private static SctpSocket.Builder.Addressed builder(SyncPushPipe transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(LONG_TIMEOUT)
                .retransmissionTimeoutMin(LONG_TIMEOUT)
                .retransmissionTimeoutMax(LONG_TIMEOUT)
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    /**
     * Returns the passive end of a pipe: its clock stands still and its threads are named apart
     * from the active end's default ones, so {@value #WRITER} names the active end's writer.
     */
    private static SctpSocket passive(SyncPushPipe transport) throws Exception {
        return builder(transport, "Z")
                .clock(() -> 1L)
                .threadFactory(Thread.ofVirtual().name("z-", 0).factory())
                .unconnected();
    }

    private static Thread sender(String name, AtomicReference<Throwable> failure, Task task) {
        return Thread.ofVirtual().name(name).start(() -> {
            try {
                task.run();
            } catch (Throwable throwable) {
                failure.compareAndSet(null, throwable);
            }
        });
    }

    @FunctionalInterface
    private interface Task {
        void run() throws Exception;
    }

    @Test
    @DisplayName("hands the echoes past a burst of 256 in a row to the writer thread, losing none and keeping their order")
    void burstHandedToWriter() throws Exception {
        var pipe = SyncPushPipe.pair();
        var passive = passive(pipe[1]);
        var active = builder(pipe[0], "A").maxMessageSize(1 << 20).connect(TIMEOUT);
        var order = new FeedOrder();
        try {
            active.inputFedHook = order::accept;
            pipe[0].sendingThreads.clear();
            var failure = new AtomicReference<Throwable>();
            // About 900 packets, half as many acknowledgements, every one echoed into a write the
            // sender made while it fed the previous ones
            var sender = sender("sender", failure,
                    () -> active.selectStream(STREAM).send(BINARY, ByteBuffer.allocate(1 << 20)));
            var message = passive.receive(TIMEOUT);
            sender.join(TIMEOUT);
            assertNull(failure.get());
            assertNotNull(message);
            assertEquals(1 << 20, message.payload().remaining());
            assertNull(order.violation.get());
            assertTrue(order.acknowledgements.get() > 256, "acknowledgements: " + order.acknowledgements);
            assertTrue(pipe[0].sendingThreads.contains("sender"), "threads: " + pipe[0].sendingThreads);
            assertTrue(pipe[0].sendingThreads.contains(WRITER), "the writer took no echo over: "
                    + pipe[0].sendingThreads);
        } finally {
            active.close();
            passive.close();
        }
    }

    @Test
    @DisplayName("feeds the echoes of two threads sending at once, and the replies they carry, in the order the peer wrote them")
    void concurrentDrainers() throws Exception {
        var pipe = SyncPushPipe.pair();
        var passive = passive(pipe[1]);
        var active = builder(pipe[0], "A").connect(TIMEOUT);
        var order = new FeedOrder();
        var replies = new AtomicInteger();
        var count = 200;
        var size = 4096;
        try {
            active.inputFedHook = order::accept;
            // Each reply completes a message inside a send, so the writer thread delivers it
            // while the sending thread is still feeding echoes
            active.startDelivery(new MessageHandler() {
                @Override
                public void onMessage(Message message) {
                    replies.incrementAndGet();
                }

                @Override
                public void onEnd(AssociationAbortedException reason) {
                }
            });
            passive.startDelivery(new MessageHandler() {
                @Override
                public void onMessage(Message message) {
                    try {
                        passive.selectStream(message.streamId()).prepareSend(BINARY)
                                .trySend(ByteBuffer.allocate(16));
                    } catch (Exception exception) {
                        throw new AssertionError(exception);
                    }
                }

                @Override
                public void onEnd(AssociationAbortedException reason) {
                }
            });
            var failure = new AtomicReference<Throwable>();
            var threads = new ArrayList<Thread>();
            for (var index = 0; index < 2; index++) {
                var stream = StreamId.of(index + 1);
                threads.add(sender("sender-" + index, failure, () -> {
                    for (var message = 0; message < count; message++) {
                        active.selectStream(stream).send(BINARY, ByteBuffer.allocate(size));
                    }
                }));
            }
            for (var thread : threads) {
                thread.join(TIMEOUT);
            }
            assertNull(failure.get());
            var deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (replies.get() < 2 * count && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(2 * count, replies.get());
            assertNull(order.violation.get());
            assertTrue(order.dataChunks.get() >= 2 * count, "data chunks: " + order.dataChunks);
        } finally {
            active.close();
            passive.close();
        }
    }

    @Test
    @DisplayName("lets the writer thread feed the echoes a buffered-amount-low handler waits for while the draining thread runs it")
    void handlerWaitsForEchoes() throws Exception {
        var pipe = SyncPushPipe.pair();
        var passive = passive(pipe[1]);
        var fired = new AtomicBoolean();
        var handlerThreads = new CopyOnWriteArrayList<String>();
        var handlerFailure = new AtomicReference<Throwable>();
        var emptied = new AtomicBoolean();
        var socket = new AtomicReference<SctpSocket>();
        var active = builder(pipe[0], "A")
                .defaultStreamBufferedAmountLowThreshold(64 * 1024)
                .onBufferedAmountLow(stream -> {
                    if (!fired.compareAndSet(false, true)) {
                        return;
                    }
                    handlerThreads.add(Thread.currentThread().getName());
                    try {
                        assertTrue(socket.get().selectStream(stream.id()).prepareSend(BINARY)
                                .trySend(ByteBuffer.allocate(8 * 1024)));
                        // Only the acknowledgements echoed while this handler runs empty the
                        // buffer, and this thread feeds none of them until it returns
                        var deadline = System.nanoTime() + TIMEOUT.toNanos();
                        while (stream.bufferedAmount() > 0 && System.nanoTime() < deadline) {
                            Thread.sleep(1);
                        }
                        emptied.set(stream.bufferedAmount() == 0);
                    } catch (Throwable throwable) {
                        handlerFailure.set(throwable);
                    }
                })
                .connect(TIMEOUT);
        socket.set(active);
        try {
            var failure = new AtomicReference<Throwable>();
            var sender = sender("sender", failure,
                    () -> active.selectStream(STREAM).send(BINARY, ByteBuffer.allocate(200 * 1024)));
            var first = passive.receive(TIMEOUT);
            var second = passive.receive(TIMEOUT);
            sender.join(TIMEOUT);
            assertNull(failure.get());
            assertNull(handlerFailure.get());
            assertEquals(List.of("sender"), handlerThreads);
            assertTrue(emptied.get(), "the buffer never emptied while the handler waited");
            assertNotNull(first);
            assertNotNull(second);
            assertEquals(200 * 1024, first.payload().remaining());
            assertEquals(8 * 1024, second.payload().remaining());
        } finally {
            active.close();
            passive.close();
        }
    }
}
