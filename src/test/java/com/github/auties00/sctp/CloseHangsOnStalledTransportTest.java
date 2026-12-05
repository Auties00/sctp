package com.github.auties00.sctp;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SctpSocket#close()} must end a socket whose transport write stalls (a stream underneath that the peer stopped
 * reading): closing the transport is what ends the stalled write, so close() must not wait without bound for the
 * writer thread blocked in it.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CloseHangsOnStalledTransportTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    /**
     * One end of an in-memory datagram pipe whose sends can stall until the transport is closed, as a blocking write
     * to a stream the peer stopped reading does until the stream is closed.
     */
    private static final class PipeEnd implements PacketTransport {
        private static final ByteBuffer END = ByteBuffer.allocate(0);
        private final LinkedBlockingQueue<ByteBuffer> inbox = new LinkedBlockingQueue<>();
        private final CountDownLatch closedLatch = new CountDownLatch(1);
        private PipeEnd peer;
        private volatile boolean stalled;
        private final AtomicBoolean writeStalled = new AtomicBoolean();
        private volatile boolean closed;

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
                return next;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return null;
            }
        }

        @Override
        public void send(ByteBuffer packet) throws IOException {
            if (stalled) {
                writeStalled.set(true);
                try {
                    // only closing the transport ends the stalled write
                    closedLatch.await();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                throw new ClosedChannelException();
            }
            if (closed) {
                throw new ClosedChannelException();
            }
            var copy = new byte[packet.remaining()];
            packet.get(copy);
            if (!peer.closed) {
                peer.inbox.offer(ByteBuffer.wrap(copy));
            }
        }

        @Override
        public void close() {
            closed = true;
            closedLatch.countDown();
            inbox.offer(END);
        }
    }

    private static SctpSocket.Builder.Addressed builder(PacketTransport transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .heartbeatInterval(Duration.ZERO);
    }

    @Test
    @DisplayName("close() returns while the writer thread is blocked in a stalled transport write")
    void closeOnStalledWrite() throws Exception {
        var pipe = PipeEnd.pair();
        var connecting = new SctpSocket[1];
        var peer = Thread.ofVirtual().start(() -> {
            try {
                connecting[0] = builder(pipe[1], "Z").connect(TIMEOUT);
            } catch (Exception exception) {
                throw new AssertionError(exception);
            }
        });
        var stalled = builder(pipe[0], "A").connect(TIMEOUT);
        peer.join();
        try (var other = connecting[0]) {
            pipe[0].stalled = true;
            stalled.selectStream(StreamId.of(1)).send(PayloadProtocolId.of(53), ByteBuffer.wrap(new byte[100]));
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!pipe[0].writeStalled.get() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(pipe[0].writeStalled.get(), "the writer never reached the stalled write");
            var closer = Thread.ofVirtual().start(stalled::close);
            closer.join(Duration.ofSeconds(10));
            var hung = closer.isAlive();
            // unblock the test's threads whatever happened
            pipe[0].close();
            closer.join();
            assertTrue(!hung, "close() was still blocked 10 s after it was called, behind the stalled write");
        }
    }

    @Test
    @DisplayName("close() returns when its own ABORT write stalls while the writer thread is idle")
    void closeOnStalledAbortWrite() throws Exception {
        var pipe = PipeEnd.pair();
        var connecting = new SctpSocket[1];
        var peer = Thread.ofVirtual().start(() -> {
            try {
                connecting[0] = builder(pipe[1], "Z").connect(TIMEOUT);
            } catch (Exception exception) {
                throw new AssertionError(exception);
            }
        });
        var stalled = builder(pipe[0], "A").connect(TIMEOUT);
        peer.join();
        try (var other = connecting[0]) {
            // let the handshake's last packets go out, so nothing is being written when the transport stalls
            Thread.sleep(500);
            pipe[0].stalled = true;
            var closer = Thread.ofVirtual().start(stalled::close);
            closer.join(Duration.ofSeconds(10));
            var hung = closer.isAlive();
            var reachedWrite = pipe[0].writeStalled.get();
            // unblock the test's threads whatever happened
            pipe[0].close();
            closer.join();
            assertTrue(reachedWrite, "the ABORT never reached the transport");
            assertTrue(!hung, "close() was still blocked 10 s after it was called, in the stalled ABORT write");
        }
    }
}
