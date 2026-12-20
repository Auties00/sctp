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
import com.github.auties00.sctp.exception.SctpException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A socket over a {@link PushPacketTransport} with its messages handed to a
 * {@link MessageHandler}: no reader thread, packets processed and answered on the thread that
 * pushes them, messages delivered there, and the echoes of a synchronous pipe, which would
 * otherwise nest the two sockets' calls without bound, processed by the writing thread once its
 * write returned, with the messages they complete inside a send handed to the writer thread.
 */
@Timeout(60)
class SctpSocketPushTransportTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId BINARY = PayloadProtocolId.of(53);
    private static final StreamId STREAM = StreamId.of(1);

    /**
     * One end of an in-memory pipe that hands each sent datagram to the peer's receiver on the
     * sending thread, as a DTLS association over an in-memory path does.
     */
    private static final class SyncPipe implements PushPacketTransport {
        private final boolean nonBlocking;
        private volatile SyncPipe peer;
        private volatile PacketReceiver receiver;
        private volatile boolean closed;
        final Set<String> sendingThreads = ConcurrentHashMap.newKeySet();

        /**
         * The threads inside a call of the peer's receiver from this end's send.
         */
        final Set<Thread> pushing = ConcurrentHashMap.newKeySet();

        private SyncPipe(boolean nonBlocking) {
            this.nonBlocking = nonBlocking;
        }

        static SyncPipe[] pair(boolean nonBlocking) {
            var first = new SyncPipe(nonBlocking);
            var second = new SyncPipe(nonBlocking);
            first.peer = second;
            second.peer = first;
            return new SyncPipe[]{first, second};
        }

        @Override
        public void start(PacketReceiver receiver) {
            this.receiver = receiver;
        }

        @Override
        public boolean sendsWithoutBlocking() {
            return nonBlocking;
        }

        @Override
        public void send(ByteBuffer packet) throws IOException {
            if (closed) {
                throw new ClosedChannelException();
            }
            sendingThreads.add(Thread.currentThread().getName());
            var target = peer;
            var other = target.receiver;
            if (target.closed || other == null) {
                return;
            }
            recordChunks(packet);
            var copy = new byte[packet.remaining()];
            packet.get(copy);
            var outer = pushing.add(Thread.currentThread());
            try {
                other.receive(ByteBuffer.wrap(copy));
            } finally {
                if (outer) {
                    pushing.remove(Thread.currentThread());
                }
            }
        }

        @Override
        public void close() {
            closed = true;
        }

        /**
         * Whether a packet with an ABORT chunk (type 6) was handed to the peer.
         */
        volatile boolean sentAbort;

        private void recordChunks(ByteBuffer packet) {
            var offset = packet.position() + 12;
            while (offset + 4 <= packet.limit()) {
                if (packet.get(offset) == 6) {
                    sentAbort = true;
                }
                var length = packet.getShort(offset + 2) & 0xFFFF;
                if (length < 4) {
                    return;
                }
                offset += (length + 3) & ~3;
            }
        }
    }

    /**
     * A thread factory that counts the threads it makes.
     */
    private static final class CountingFactory implements ThreadFactory {
        final List<Thread> threads = new CopyOnWriteArrayList<>();
        private final String prefix;

        CountingFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable task) {
            var thread = Thread.ofVirtual().name(prefix + threads.size()).unstarted(task);
            threads.add(thread);
            return thread;
        }
    }

    /**
     * Records what a handler is given and on which thread.
     */
    private static final class Recorder implements MessageHandler {
        final List<Message> messages = new CopyOnWriteArrayList<>();
        final List<Thread> threads = new CopyOnWriteArrayList<>();
        final List<AssociationAbortedException> ends = new CopyOnWriteArrayList<>();
        final CountDownLatch ended = new CountDownLatch(1);

        @Override
        public void onMessage(Message message) {
            messages.add(message);
            threads.add(Thread.currentThread());
        }

        @Override
        public void onEnd(AssociationAbortedException reason) {
            ends.add(reason);
            ended.countDown();
        }

        void awaitMessages(int count) throws InterruptedException {
            var deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (messages.size() < count) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("received " + messages.size() + " of " + count);
                }
                Thread.sleep(1);
            }
        }
    }

    private static SctpSocket.Builder.Addressed builder(PushPacketTransport transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(200))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    private static SctpSocket[] crossingPair(SctpSocket.Builder.Addressed first,
                                             SctpSocket.Builder.Addressed second) throws Exception {
        var other = new AtomicReference<SctpSocket>();
        var failure = new AtomicReference<Throwable>();
        var thread = Thread.ofVirtual().start(() -> {
            try {
                other.set(second.connect(TIMEOUT));
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });
        var one = first.connect(TIMEOUT);
        thread.join();
        if (failure.get() != null) {
            one.close();
            throw new AssertionError(failure.get());
        }
        return new SctpSocket[]{one, other.get()};
    }

    private static ByteBuffer payload(int value) {
        return ByteBuffer.wrap(new byte[]{(byte) value, (byte) (value >> 8), 7});
    }

    private static int valueOf(Message message) {
        var payload = message.payload();
        return (payload.get(payload.position()) & 0xFF) | (payload.get(payload.position() + 1) & 0xFF) << 8;
    }

    @Test
    @DisplayName("starts no reader thread, only the timer and the writer")
    void noReaderThread() throws Exception {
        var pipe = SyncPipe.pair(true);
        var factoryA = new CountingFactory("a-");
        var factoryZ = new CountingFactory("z-");
        var sockets = crossingPair(builder(pipe[0], "A").threadFactory(factoryA),
                builder(pipe[1], "Z").threadFactory(factoryZ));
        try {
            assertEquals(2, factoryA.threads.size());
            assertEquals(2, factoryZ.threads.size());
            sockets[0].selectStream(STREAM).send(BINARY, payload(1));
            assertEquals(1, valueOf(sockets[1].receive(TIMEOUT)));
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
        for (var thread : factoryA.threads) {
            thread.join(TIMEOUT);
            assertFalse(thread.isAlive(), thread + " still running");
        }
    }

    @Test
    @DisplayName("hands a message to the handler on the thread that pushed its packet, the sender's own when it wrote it")
    void deliversOnPushingThread() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        var recorder = new Recorder();
        var hopped = new AtomicReference<Thread>();
        try {
            sockets[1].startDelivery(message -> {
                if (!pipe[0].pushing.contains(Thread.currentThread())) {
                    hopped.compareAndSet(null, Thread.currentThread());
                }
                recorder.onMessage(message);
            });
            var sender = Thread.ofVirtual().name("sender").start(() -> {
                try {
                    for (var index = 0; index < 100; index++) {
                        sockets[0].selectStream(STREAM).send(BINARY, payload(index));
                    }
                } catch (Exception exception) {
                    throw new AssertionError(exception);
                }
            });
            sender.join(TIMEOUT);
            recorder.awaitMessages(100);
            assertNull(hopped.get(), "a message reached the handler on a thread that did not push it");
            for (var index = 0; index < 100; index++) {
                assertEquals(index, valueOf(recorder.messages.get(index)));
            }
            assertTrue(recorder.threads.contains(sender), "the sender wrote and delivered its own messages: "
                    + recorder.threads.stream().map(Thread::getName).distinct().toList());
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("writes every packet from the writer thread over a transport whose sends may block")
    void blockingTransportUsesWriter() throws Exception {
        var pipe = SyncPipe.pair(false);
        // The peer's threads are named apart, so the default name of a writer thread names A's
        var sockets = crossingPair(builder(pipe[0], "A"),
                builder(pipe[1], "Z").threadFactory(Thread.ofVirtual().name("z-", 0).factory()));
        try {
            for (var index = 0; index < 20; index++) {
                sockets[0].selectStream(STREAM).send(BINARY, payload(index));
                assertEquals(index, valueOf(sockets[1].receive(TIMEOUT)));
            }
            assertEquals(Set.of("sctp-writer"), pipe[0].sendingThreads);
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("keeps two sockets that answer each other through synchronous pipes from nesting their calls")
    void echoesDoNotNest() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        var replies = new Recorder();
        var failure = new AtomicReference<Throwable>();
        var sending = ConcurrentHashMap.<Thread>newKeySet();
        try {
            sockets[0].startDelivery(new MessageHandler() {
                @Override
                public void onMessage(Message message) {
                    if (sending.contains(Thread.currentThread())) {
                        failure.compareAndSet(null, new AssertionError("a reply was delivered inside the send"
                                + " whose message it answers"));
                    }
                    replies.onMessage(message);
                }
            });
            sockets[1].startDelivery(message -> {
                try {
                    var depth = Thread.currentThread().getStackTrace().length;
                    if (depth > 400) {
                        failure.compareAndSet(null, new AssertionError("nested " + depth + " frames deep"));
                    }
                    message.stream().send(BINARY, payload(valueOf(message)));
                } catch (Exception exception) {
                    failure.compareAndSet(null, exception);
                }
            });
            var count = 2_000;
            sending.add(Thread.currentThread());
            for (var index = 0; index < count; index++) {
                sockets[0].selectStream(STREAM).send(BINARY, payload(index));
            }
            sending.remove(Thread.currentThread());
            replies.awaitMessages(count);
            assertNull(failure.get());
            for (var index = 0; index < count; index++) {
                assertEquals(index & 0xFFFF, valueOf(replies.messages.get(index)));
            }
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("feeds the acknowledgements a synchronous pipe echoes into a send's writes on the sending thread, never the writer")
    void echoesStayOnTheSendingThread() throws Exception {
        var pipe = SyncPipe.pair(true);
        // The peer's clock stands still, so it acknowledges only from inside the sender's writes,
        // and the sender's retransmission timer never expires during the test; the peer's threads
        // are named apart, so the default name of a writer thread names the sender's
        var passive = builder(pipe[1], "Z")
                .clock(() -> 1L)
                .threadFactory(Thread.ofVirtual().name("z-", 0).factory())
                .unconnected();
        var active = builder(pipe[0], "A")
                .retransmissionTimeoutInitial(Duration.ofSeconds(30))
                .retransmissionTimeoutMin(Duration.ofSeconds(30))
                .retransmissionTimeoutMax(Duration.ofSeconds(30))
                .connect(TIMEOUT);
        try {
            pipe[0].sendingThreads.clear();
            var failure = new AtomicReference<Throwable>();
            var sender = Thread.ofVirtual().name("sender").start(() -> {
                try {
                    // Far more than the initial congestion window, which only the echoed
                    // acknowledgements open
                    active.selectStream(STREAM).send(BINARY, ByteBuffer.allocate(64 * 1024));
                } catch (Throwable throwable) {
                    failure.set(throwable);
                }
            });
            var message = passive.receive(TIMEOUT);
            sender.join(TIMEOUT);
            assertNull(failure.get());
            assertEquals(64 * 1024, message.payload().remaining());
            assertFalse(pipe[0].sendingThreads.contains("sctp-writer"), "the writer thread wrote: "
                    + pipe[0].sendingThreads);
            assertTrue(pipe[0].sendingThreads.contains("sender"));
        } finally {
            active.close();
            passive.close();
        }
    }

    @Test
    @DisplayName("hands the messages received before delivery started to the handler on the starting thread")
    void backlog() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        try {
            for (var index = 0; index < 3; index++) {
                sockets[0].selectStream(STREAM).send(BINARY, payload(index));
            }
            var recorder = new Recorder();
            sockets[1].startDelivery(recorder);
            assertEquals(3, recorder.messages.size());
            for (var index = 0; index < 3; index++) {
                assertEquals(index, valueOf(recorder.messages.get(index)));
                assertSame(Thread.currentThread(), recorder.threads.get(index));
            }
            assertThrows(IllegalStateException.class, () -> sockets[1].startDelivery(recorder));
            assertThrows(IllegalStateException.class, () -> sockets[1].receive(TIMEOUT));
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("fails a receive call blocked when delivery starts")
    void blockedReceiveFails() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        try {
            var outcome = new AtomicReference<Object>();
            var receiver = Thread.ofVirtual().start(() -> {
                try {
                    outcome.set(sockets[1].receive());
                } catch (Throwable throwable) {
                    outcome.set(throwable);
                }
            });
            while (receiver.getState() != Thread.State.WAITING) {
                Thread.sleep(1);
            }
            sockets[1].startDelivery(new Recorder());
            receiver.join(TIMEOUT);
            assertInstanceOf(IllegalStateException.class, outcome.get());
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("reports a graceful shutdown once, after the last message")
    void endAfterShutdown() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        var recorder = new Recorder();
        sockets[1].startDelivery(recorder);
        sockets[0].selectStream(STREAM).send(BINARY, payload(1));
        sockets[0].selectStream(STREAM).send(BINARY, payload(2));
        sockets[0].shutdown(TIMEOUT);
        assertTrue(recorder.ended.await(10, TimeUnit.SECONDS));
        assertEquals(2, recorder.messages.size());
        assertEquals(1, recorder.ends.size());
        assertTrue(recorder.ends.getFirst().isShutdown());
        sockets[1].close();
        assertEquals(1, recorder.ends.size());
    }

    @Test
    @DisplayName("reports an abort by the peer, and the end of the transport")
    void endAfterAbortOrTransportEnd() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        var aborted = new Recorder();
        sockets[1].startDelivery(aborted);
        sockets[0].close();
        assertTrue(aborted.ended.await(10, TimeUnit.SECONDS));
        assertFalse(aborted.ends.getFirst().isShutdown());

        var second = SyncPipe.pair(true);
        var pair = crossingPair(builder(second[0], "A"), builder(second[1], "Z"));
        var ended = new Recorder();
        pair[1].startDelivery(ended);
        second[1].receiver.end();
        assertTrue(ended.ended.await(10, TimeUnit.SECONDS));
        assertEquals(ErrorKind.NOT_CONNECTED, ended.ends.getFirst().kind());
        assertTrue(second[1].closed, "the socket released its failed transport");
        pair[0].close();
    }

    @Test
    @DisplayName("ends both sockets of a synchronous pipe when each sees the abort while its peer writes into it")
    void crossingAbortsDoNotDeadlock() throws Exception {
        // The receiver of an oversized message aborts on the thread that delivered it, which holds the
        // sender's write lock, while its own writer delivers the ABORT into the sender, which also ends
        var failure = new AtomicReference<Throwable>();
        var workers = new java.util.ArrayList<Thread>();
        for (var worker = 0; worker < 8; worker++) {
            workers.add(Thread.ofPlatform().start(() -> {
                try {
                    for (var round = 0; round < 25; round++) {
                        var pipe = SyncPipe.pair(true);
                        var sockets = crossingPair(builder(pipe[0], "A"),
                                builder(pipe[1], "Z").maxReceivedMessageSize(1000));
                        var sender = new Recorder();
                        var receiver = new Recorder();
                        try {
                            sockets[0].startDelivery(sender);
                            sockets[1].startDelivery(receiver);
                            try {
                                sockets[0].selectStream(STREAM).send(BINARY, ByteBuffer.allocate(4000));
                            } catch (SctpException _) {
                                // The abort may end the association before the send returns
                            }
                            assertTrue(receiver.ended.await(10, TimeUnit.SECONDS), "the receiver aborted");
                            assertTrue(sender.ended.await(10, TimeUnit.SECONDS), "the sender saw the abort");
                        } finally {
                            sockets[0].close();
                            sockets[1].close();
                        }
                    }
                } catch (Throwable throwable) {
                    failure.compareAndSet(null, throwable);
                }
            }));
        }
        for (var worker : workers) {
            worker.join(Duration.ofSeconds(50));
            assertFalse(worker.isAlive(), "the sockets deadlocked");
        }
        assertNull(failure.get());
    }

    @Test
    @DisplayName("writes an ABORT queued by another thread just after a flusher drained the queue before it releases the transport")
    void abortQueuedAfterLastPollIsWritten() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z").maxReceivedMessageSize(1000));
        var receiver = new Recorder();
        sockets[1].startDelivery(receiver);
        sockets[0].startDelivery(new Recorder());
        var flusher = Thread.currentThread();
        var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
        var aborter = new AtomicReference<Thread>();
        // While this thread still holds the write lock of Z after its last empty poll, A sends Z an
        // oversized message on another thread, so Z aborts there and queues its ABORT
        sockets[1].writesDrainedHook = () -> {
            if (Thread.currentThread() != flusher || !armed.compareAndSet(true, false)) {
                return;
            }
            var thread = Thread.ofPlatform().start(() -> {
                try {
                    sockets[0].selectStream(STREAM).send(BINARY, ByteBuffer.allocate(4000));
                } catch (SctpException _) {
                    // The abort may end the association before the send returns
                } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                }
            });
            aborter.set(thread);
            try {
                thread.join(TIMEOUT);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        };
        try {
            sockets[1].selectStream(STREAM).send(BINARY, payload(1));
            assertFalse(armed.get(), "the flusher drained the queue");
            assertFalse(aborter.get().isAlive(), "the aborting thread returned");
            assertTrue(receiver.ended.await(10, TimeUnit.SECONDS), "Z aborted");
            assertTrue(pipe[1].closed, "Z released its transport");
            assertTrue(pipe[1].sentAbort, "Z wrote its ABORT before releasing the transport");
        } finally {
            sockets[1].writesDrainedHook = null;
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("reports the end at once to a handler installed after the association ended")
    void lateDelivery() throws Exception {
        var pipe = SyncPipe.pair(true);
        var sockets = crossingPair(builder(pipe[0], "A"), builder(pipe[1], "Z"));
        sockets[1].close();
        var recorder = new Recorder();
        sockets[1].startDelivery(recorder);
        assertEquals(1, recorder.ends.size());
        sockets[0].close();
    }
}
