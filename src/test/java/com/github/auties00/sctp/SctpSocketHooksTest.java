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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The socket's optional collaborators and the zero-copy transport: the thread factory, the
 * buffered-amount-low and error handlers, the bounded waits, the ABORT cause codes and the log
 * levels of a normal association, over an in-memory {@link PacketTransport} pipe whose delivery
 * the tests can hold.
 */
@Timeout(30)
class SctpSocketHooksTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId BINARY = PayloadProtocolId.of(53);
    private static final StreamId STREAM = StreamId.of(1);

    /**
     * One direction-pair end of an in-memory datagram pipe. Delivery to the peer can be held,
     * in which case datagrams are dropped (as a congested path would), so the sender's data
     * stays outstanding.
     */
    private static final class PipeEnd implements PacketTransport {
        private static final ByteBuffer END = ByteBuffer.allocate(0);
        private final LinkedBlockingQueue<ByteBuffer> inbox = new LinkedBlockingQueue<>();
        private PipeEnd peer;
        private volatile boolean holding;
        private volatile boolean closed;
        final AtomicInteger received = new AtomicInteger();

        static PipeEnd[] pair() {
            var first = new PipeEnd();
            var second = new PipeEnd();
            first.peer = second;
            second.peer = first;
            return new PipeEnd[]{first, second};
        }

        @Override
        public ByteBuffer receive() {
            try {
                var next = inbox.take();
                if (next == END) {
                    inbox.offer(END);
                    return null;
                }
                received.incrementAndGet();
                return next;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return null;
            }
        }

        @Override
        public void send(ByteBuffer packet) throws IOException {
            if (closed) {
                throw new ClosedChannelException();
            }
            if (holding || peer.closed) {
                return;
            }
            var copy = new byte[packet.remaining()];
            packet.get(copy);
            peer.inbox.offer(ByteBuffer.wrap(copy));
        }

        @Override
        public void close() {
            closed = true;
            inbox.offer(END);
        }
    }

    /**
     * A thread factory that counts the threads it makes.
     */
    private static final class CountingFactory implements ThreadFactory {
        final List<Thread> threads = new CopyOnWriteArrayList<>();

        @Override
        public Thread newThread(Runnable task) {
            var thread = Thread.ofVirtual().name("counted-" + threads.size()).unstarted(task);
            threads.add(thread);
            return thread;
        }
    }

    private static SctpSocket.Builder.Addressed builder(PacketTransport transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(200))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    /**
     * Connects two sockets that both initiate, as WebRTC endpoints do.
     */
    private static SctpSocket[] crossingPair(PipeEnd[] pipe, SctpSocket.Builder.Addressed first,
                                             SctpSocket.Builder.Addressed second) throws Exception {
        var other = new SctpSocket[1];
        var failure = new Throwable[1];
        var thread = Thread.ofVirtual().start(() -> {
            try {
                other[0] = second.connect(TIMEOUT);
            } catch (Throwable throwable) {
                failure[0] = throwable;
            }
        });
        var one = first.connect(TIMEOUT);
        thread.join();
        if (failure[0] != null) {
            one.close();
            throw new AssertionError(failure[0]);
        }
        return new SctpSocket[]{one, other[0]};
    }

    @Test
    @DisplayName("a configured thread factory makes the reader, timer and writer threads")
    void threadFactory() throws Exception {
        var pipe = PipeEnd.pair();
        var factoryA = new CountingFactory();
        var factoryZ = new CountingFactory();
        var sockets = crossingPair(pipe, builder(pipe[0], "A").threadFactory(factoryA),
                builder(pipe[1], "Z").threadFactory(factoryZ));
        try {
            assertEquals(3, factoryA.threads.size());
            assertEquals(3, factoryZ.threads.size());
            assertTrue(factoryA.threads.stream().allMatch(Thread::isAlive));
            sockets[0].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[]{1, 2, 3}));
            assertEquals(3, sockets[1].receive(TIMEOUT).payload().remaining());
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
    @DisplayName("a factory that returns null fails every terminal and closes the transport")
    void nullThreadFactory() {
        var connecting = PipeEnd.pair();
        assertThrows(IllegalStateException.class,
                () -> builder(connecting[0], "A").threadFactory(_ -> null).connect(TIMEOUT));
        assertTrue(connecting[0].closed);
        var listening = PipeEnd.pair();
        assertThrows(IllegalStateException.class,
                () -> builder(listening[0], "A").threadFactory(_ -> null).unconnected());
        assertTrue(listening[0].closed);
    }

    /**
     * A body that may throw anything.
     */
    private interface Body {
        void run() throws Exception;
    }

    /**
     * Runs a body while every record the library logs is captured, then fails if any of them is
     * above DEBUG, naming those records.
     *
     * @param body the body to run
     */
    private static void assertLogsOnlyDebug(Body body) throws Exception {
        // The library module does not read java.logging, so the test reaches the default
        // System.Logger backend reflectively, after making its module read java.logging
        var logging = ModuleLayer.boot().findModule("java.logging").orElseThrow();
        SctpSocketHooksTest.class.getModule().addReads(logging);
        var loggerClass = Class.forName("java.util.logging.Logger");
        var levelClass = Class.forName("java.util.logging.Level");
        var handlerClass = Class.forName("java.util.logging.Handler");
        var formatterClass = Class.forName("java.util.logging.Formatter");
        var all = levelClass.getField("ALL").get(null);
        var logger = loggerClass.getMethod("getLogger", String.class).invoke(null, "com.github.auties00.sctp");
        var output = new ByteArrayOutputStream();
        var formatter = Class.forName("java.util.logging.XMLFormatter").getConstructor().newInstance();
        var handler = Class.forName("java.util.logging.StreamHandler")
                .getConstructor(OutputStream.class, formatterClass).newInstance(output, formatter);
        handlerClass.getMethod("setLevel", levelClass).invoke(handler, all);
        var previous = loggerClass.getMethod("getLevel").invoke(logger);
        loggerClass.getMethod("setLevel", levelClass).invoke(logger, all);
        loggerClass.getMethod("addHandler", handlerClass).invoke(logger, handler);
        try {
            body.run();
        } finally {
            handlerClass.getMethod("flush").invoke(handler);
            loggerClass.getMethod("removeHandler", handlerClass).invoke(logger, handler);
            loggerClass.getMethod("setLevel", levelClass).invoke(logger, previous);
        }
        var text = output.toString(StandardCharsets.UTF_8);
        var records = Pattern.compile("(?s)<record>.*?</record>").matcher(text).results()
                .map(match -> match.group()).toList();
        assertFalse(records.isEmpty(), "the DEBUG records were not captured");
        var above = records.stream()
                .filter(record -> !record.contains("<level>FINE</level>") && !record.contains("<level>FINER</level>")
                        && !record.contains("<level>FINEST</level>"))
                .toList();
        assertEquals(List.of(), above);
    }

    @Test
    @DisplayName("a crossing handshake, data and a shutdown log nothing above DEBUG")
    void normalAssociationLogsOnlyDebug() throws Exception {
        assertLogsOnlyDebug(() -> {
            for (var round = 0; round < 5; round++) {
                var pipe = PipeEnd.pair();
                var sockets = crossingPair(pipe, builder(pipe[0], "A"), builder(pipe[1], "Z"));
                sockets[0].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[100]));
                sockets[1].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[100]));
                sockets[0].receive(TIMEOUT);
                sockets[1].receive(TIMEOUT);
                sockets[0].shutdown(TIMEOUT);
                sockets[1].close();
            }
        });
    }

    @Test
    @DisplayName("a socket whose peer completes the handshake before it initiates its own connects quietly")
    void lateInitiator() throws Exception {
        assertLogsOnlyDebug(() -> {
            var pipe = PipeEnd.pair();
            var made = new AtomicInteger();
            // The last thread Z starts holds Z's connect back for long enough that, were Z already
            // reading, A's INIT, Z's INIT ACK and A's COOKIE ECHO would establish the association
            // before Z initiates; Z then warned "Called connect on a socket that is not closed"
            ThreadFactory slow = task -> {
                var index = made.getAndIncrement();
                return new Thread(task) {
                    @Override
                    public void start() {
                        super.start();
                        if (index == 2) {
                            try {
                                Thread.sleep(500);
                            } catch (InterruptedException exception) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }
                };
            };
            var sockets = crossingPair(pipe, builder(pipe[0], "A"), builder(pipe[1], "Z").threadFactory(slow));
            assertEquals(3, made.get());
            sockets[0].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[100]));
            assertEquals(100, sockets[1].receive(TIMEOUT).payload().remaining());
            sockets[0].close();
            sockets[1].close();
        });
    }

    @Test
    @DisplayName("the buffered-amount-low handler fires exactly once per crossing of the threshold")
    void bufferedAmountLowOncePerCrossing() throws Exception {
        var pipe = PipeEnd.pair();
        var crossings = new CopyOnWriteArrayList<StreamId>();
        var sockets = crossingPair(pipe,
                builder(pipe[0], "A").onBufferedAmountLow(stream -> crossings.add(stream.id())),
                builder(pipe[1], "Z"));
        try {
            var stream = sockets[0].selectStream(STREAM);
            stream.setBufferedAmountLowThreshold(10_000);
            assertEquals(10_000, stream.bufferedAmountLowThreshold());
            for (var burst = 1; burst <= 3; burst++) {
                pipe[0].holding = true;
                // one batch, enqueued under the socket's lock, so the writer cannot drain the queue
                // below the threshold between two sends and cross it within the burst
                var burstMessages = new java.util.ArrayList<com.github.auties00.sctp.Message>();
                for (var index = 0; index < 20; index++) {
                    burstMessages.add(stream.message(BINARY, ByteBuffer.wrap(new byte[4_000])));
                }
                sockets[0].send(burstMessages);
                assertTrue(stream.bufferedAmount() > 10_000, "buffered " + stream.bufferedAmount());
                assertEquals(burst - 1, crossings.size());
                pipe[0].holding = false;
                assertTrue(stream.awaitBufferedAmount(0, TIMEOUT));
                for (var index = 0; index < 20; index++) {
                    sockets[1].receive(TIMEOUT);
                }
                assertEquals(burst, crossings.size(), "crossings after burst " + burst);
            }
            assertEquals(List.of(STREAM, STREAM, STREAM), crossings);
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("bounded waits time out while the path is held and succeed once it flows")
    void boundedWaits() throws Exception {
        var pipe = PipeEnd.pair();
        var sockets = crossingPair(pipe,
                builder(pipe[0], "A").maxSendBufferSize(20_000).perStreamSendQueueLimit(20_000),
                builder(pipe[1], "Z"));
        try {
            var stream = sockets[0].selectStream(STREAM);
            pipe[0].holding = true;
            while (stream.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[2_000]))) {
                assertTrue(stream.bufferedAmount() <= 22_000);
            }
            assertFalse(stream.awaitBufferedAmount(0, Duration.ofMillis(50)));
            assertFalse(stream.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[2_000]), Duration.ofMillis(50)));
            assertFalse(stream.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[2_000]), Duration.ZERO));
            pipe[0].holding = false;
            assertTrue(stream.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[2_000]), TIMEOUT));
            assertTrue(stream.awaitBufferedAmount(0, TIMEOUT));
            assertThrows(IllegalArgumentException.class, () -> stream.awaitBufferedAmount(-1, TIMEOUT));
            assertThrows(IllegalArgumentException.class, () -> stream.setBufferedAmountLowThreshold(-1));
            assertThrows(IllegalArgumentException.class,
                    () -> stream.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[1]), Duration.ofMillis(-1)));
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("a buffered amount wait ends as soon as its cancellation condition holds and the awaiters are woken")
    void cancelledWait() throws Exception {
        var pipe = PipeEnd.pair();
        var sockets = crossingPair(pipe,
                builder(pipe[0], "A").maxSendBufferSize(20_000).perStreamSendQueueLimit(20_000),
                builder(pipe[1], "Z"));
        try {
            var stream = sockets[0].selectStream(STREAM);
            pipe[0].holding = true;
            while (stream.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[2_000]))) {
                assertTrue(stream.bufferedAmount() <= 22_000);
            }
            var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
            var outcome = new java.util.concurrent.atomic.AtomicReference<Object>();
            var started = System.nanoTime();
            var waiter = Thread.ofVirtual().start(() -> {
                try {
                    outcome.set(stream.awaitBufferedAmount(0, Duration.ofSeconds(20), cancelled::get));
                } catch (Exception exception) {
                    outcome.set(exception);
                }
            });
            Thread.sleep(200);
            assertTrue(waiter.isAlive(), "the wait ended before it was cancelled");
            cancelled.set(true);
            stream.wakeAwaiters();
            waiter.join(TIMEOUT);
            assertFalse(waiter.isAlive(), "the cancelled wait never ended");
            assertEquals(Boolean.FALSE, outcome.get());
            assertTrue(System.nanoTime() - started < 5_000_000_000L, "the wait ran into its timeout");
            assertFalse(stream.awaitBufferedAmount(0, TIMEOUT, () -> true), "a condition that holds already ends the wait at once");
            assertThrows(NullPointerException.class, () -> stream.awaitBufferedAmount(0, TIMEOUT, null));
            pipe[0].holding = false;
            assertTrue(stream.awaitBufferedAmount(0, TIMEOUT, () -> false));
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("a timed send waiting for room another stream took ends as soon as its cancellation condition holds and the awaiters are woken")
    void cancelledTrySend() throws Exception {
        var pipe = PipeEnd.pair();
        var sockets = crossingPair(pipe,
                builder(pipe[0], "A").maxSendBufferSize(20_000).perStreamSendQueueLimit(20_000),
                builder(pipe[1], "Z"));
        try {
            var filler = sockets[0].selectStream(STREAM);
            var other = sockets[0].selectStream(StreamId.of(3));
            pipe[0].holding = true;
            while (filler.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[2_000]))) {
                assertTrue(filler.bufferedAmount() <= 22_000);
            }
            // The other stream holds nothing: only the association-wide buffer is full
            assertEquals(0, other.bufferedAmount());
            var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
            var outcome = new java.util.concurrent.atomic.AtomicReference<Object>();
            var started = System.nanoTime();
            var waiter = Thread.ofVirtual().start(() -> {
                try {
                    outcome.set(other.prepareSend(BINARY)
                            .trySend(ByteBuffer.wrap(new byte[100]), Duration.ofSeconds(20), cancelled::get));
                } catch (Exception exception) {
                    outcome.set(exception);
                }
            });
            Thread.sleep(200);
            assertTrue(waiter.isAlive(), "the send ended before it was cancelled: " + outcome.get());
            // A wake without the condition keeps the send waiting
            other.wakeAwaiters();
            Thread.sleep(100);
            assertTrue(waiter.isAlive(), "a wake alone ended the send: " + outcome.get());
            cancelled.set(true);
            other.wakeAwaiters();
            waiter.join(TIMEOUT);
            assertFalse(waiter.isAlive(), "the cancelled send never ended");
            assertEquals(Boolean.FALSE, outcome.get());
            assertTrue(System.nanoTime() - started < 5_000_000_000L, "the send ran into its timeout");
            assertEquals(0, other.bufferedAmount(), "the cancelled message joined the stream");
            assertFalse(other.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[100]), TIMEOUT, () -> true),
                    "a condition that holds already ends the wait at once");
            assertThrows(NullPointerException.class,
                    () -> other.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[100]), TIMEOUT, null));
            pipe[0].holding = false;
            assertTrue(filler.awaitBufferedAmount(0, TIMEOUT));
            assertTrue(other.prepareSend(BINARY).trySend(ByteBuffer.wrap(new byte[100]), TIMEOUT, () -> true),
                    "a message that finds room is accepted whatever the condition returns");
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("a peer ABORT reports its cause codes, 12 for a user-initiated abort")
    void abortCauseCodes() throws Exception {
        var pipe = PipeEnd.pair();
        var sockets = crossingPair(pipe, builder(pipe[0], "A"), builder(pipe[1], "Z"));
        sockets[1].close();
        var thrown = assertThrows(AssociationAbortedException.class, () -> sockets[0].receive(TIMEOUT));
        assertEquals(ErrorKind.PEER_REPORTED, thrown.kind());
        assertEquals(List.of(12), thrown.causeCodes());
        assertEquals(List.of(12), assertThrows(AssociationAbortedException.class,
                () -> sockets[0].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[1]))).causeCodes());
        var local = assertThrows(AssociationAbortedException.class, () -> sockets[1].receive(Duration.ZERO));
        assertEquals(List.of(), local.causeCodes());
        sockets[0].close();
    }

    @Test
    @DisplayName("the exception validates and copies its cause codes")
    void exceptionCauseCodes() {
        var codes = new ArrayList<>(List.of(1, 12));
        var exception = new AssociationAbortedException(ErrorKind.PEER_REPORTED, "x", codes);
        codes.add(13);
        assertEquals(List.of(1, 12), exception.causeCodes());
        assertThrows(UnsupportedOperationException.class, () -> exception.causeCodes().add(1));
        assertThrows(IllegalArgumentException.class,
                () -> new AssociationAbortedException(ErrorKind.PEER_REPORTED, "x", List.of(0x10000)));
        assertEquals(List.of(), new AssociationAbortedException(ErrorKind.NOT_CONNECTED, "x").causeCodes());
    }

    @Test
    @DisplayName("the error handler sees a packet with a wrong verification tag")
    void errorHandler() throws Exception {
        var pipe = PipeEnd.pair();
        var errors = new CopyOnWriteArrayList<SocketEvent.Error>();
        var sockets = crossingPair(pipe, builder(pipe[0], "A").onError(errors::add), builder(pipe[1], "Z"));
        try {
            var forged = new byte[16];
            forged[0] = 0x13;
            forged[1] = (byte) 0x88;
            forged[2] = 0x13;
            forged[3] = (byte) 0x88;
            forged[4] = 0x7F;
            forged[12] = 11;
            forged[15] = 4;
            pipe[0].inbox.offer(ByteBuffer.wrap(forged));
            var deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (errors.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertFalse(errors.isEmpty());
            sockets[1].selectStream(STREAM).send(BINARY, ByteBuffer.wrap("still up".getBytes(StandardCharsets.UTF_8)));
            assertEquals(8, sockets[0].receive(TIMEOUT).payload().remaining());
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("packets handed over at the start of a larger array are parsed in place, whatever follows them")
    void packetTransportKeepsPrefixBuffers() throws Exception {
        var pipe = PipeEnd.pair();
        var handedOver = new CopyOnWriteArrayList<byte[]>();
        var trailing = new PacketTransport() {
            @Override
            public ByteBuffer receive() throws IOException {
                var packet = pipe[0].receive();
                if (packet == null) {
                    return null;
                }
                var array = new byte[packet.remaining() + 17];
                java.util.Arrays.fill(array, (byte) 0x5A);
                packet.get(array, 0, packet.remaining());
                handedOver.add(array);
                return ByteBuffer.wrap(array, 0, array.length - 17);
            }

            @Override
            public void send(ByteBuffer packet) throws IOException {
                pipe[0].send(packet);
            }

            @Override
            public void close() {
                pipe[0].close();
            }
        };
        var sockets = crossingPair(pipe, builder(trailing, "A"), builder(pipe[1], "Z"));
        try {
            for (var index = 0; index < 10; index++) {
                var message = new byte[800];
                java.util.Arrays.fill(message, (byte) index);
                sockets[1].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(message));
                var received = sockets[0].receive(TIMEOUT).payload();
                assertEquals(800, received.remaining());
                assertEquals(index, received.get(received.position() + 799));
                for (var array : handedOver) {
                    java.util.Arrays.fill(array, 0, array.length - 17, (byte) 0x77);
                }
                assertEquals(0x77, received.get(received.position() + 799),
                        "the message is a view of the handed-over array, not a copy of it");
            }
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }

    @Test
    @DisplayName("packets handed over at an offset or read-only are copied and still delivered")
    void packetTransportCopiesWhenNeeded() throws Exception {
        var pipe = PipeEnd.pair();
        var shifting = new PacketTransport() {
            private int count;

            @Override
            public ByteBuffer receive() throws IOException {
                var packet = pipe[0].receive();
                if (packet == null) {
                    return null;
                }
                count++;
                if (count % 2 == 0) {
                    return packet.asReadOnlyBuffer();
                }
                var padded = ByteBuffer.allocate(packet.remaining() + 7);
                padded.position(3).put(packet).flip().position(3);
                return padded.limit(padded.limit());
            }

            @Override
            public void send(ByteBuffer packet) throws IOException {
                pipe[0].send(packet);
            }

            @Override
            public void close() {
                pipe[0].close();
            }
        };
        var sockets = crossingPair(pipe, builder(shifting, "A"), builder(pipe[1], "Z"));
        try {
            for (var index = 0; index < 10; index++) {
                sockets[1].selectStream(STREAM).send(BINARY, ByteBuffer.wrap(new byte[]{(byte) index}));
                assertEquals(index, sockets[0].receive(TIMEOUT).payload().get(0));
            }
        } finally {
            sockets[0].close();
            sockets[1].close();
        }
    }
}
