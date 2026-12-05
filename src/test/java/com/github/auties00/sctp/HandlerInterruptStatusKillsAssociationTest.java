package com.github.auties00.sctp;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A handler of the socket that leaves its thread's interrupt status set, as one that catches an
 * {@link InterruptedException} and restores the flag does, must not break the socket's own threads: on the reader
 * thread (the {@link MessageHandler} of {@link SctpSocket#startDelivery}) the next read of the transport runs with
 * the flag set, which closes the datagram socket of a virtual reader thread, so no later message arrives; on the timer
 * thread (a buffered-amount-low handler after timed messages expired) the next wait throws and the timer thread ends,
 * so a lost packet is never retransmitted.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class HandlerInterruptStatusKillsAssociationTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId PROTOCOL = PayloadProtocolId.of(53);

    private static SctpSocket.Builder.Addressed builder(DatagramSocket transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(100))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    @Test
    @DisplayName("a message handler that restores its interrupt status keeps receiving the following messages")
    void messageHandlerLeavesInterruptStatus() throws Exception {
        var first = new DatagramSocket(0, InetAddress.getLoopbackAddress());
        var second = new DatagramSocket(0, InetAddress.getLoopbackAddress());
        first.connect(second.getLocalSocketAddress());
        second.connect(first.getLocalSocketAddress());
        try (var passive = builder(first, "A").unconnected();
             var active = builder(second, "Z").connect(TIMEOUT)) {
            var received = new LinkedBlockingQueue<Integer>();
            passive.startDelivery(new MessageHandler() {
                @Override
                public void onMessage(Message message) {
                    received.add(message.payload().get(message.payload().position()) & 0xFF);
                    // the idiom of a handler whose blocking hand-off was interrupted: keep the flag for the caller
                    Thread.currentThread().interrupt();
                }
            });
            var stream = active.selectStream(StreamId.of(1));
            stream.send(PROTOCOL, ByteBuffer.wrap(new byte[]{1}));
            assertEquals(1, received.poll(10, TimeUnit.SECONDS));
            stream.send(PROTOCOL, ByteBuffer.wrap(new byte[]{2}));
            var next = received.poll(10, TimeUnit.SECONDS);
            assertNotNull(next, "the second message never reached the handler; passive state "
                    + passive.state() + ", the socket's transport closed " + first.isClosed());
            assertEquals(2, next);
        }
    }

    /**
     * One end of an in-memory datagram pipe whose sends can be dropped, as a congested path drops them.
     */
    private static final class PipeEnd implements PacketTransport {
        private static final ByteBuffer END = ByteBuffer.allocate(0);
        private final LinkedBlockingQueue<ByteBuffer> inbox = new LinkedBlockingQueue<>();
        private PipeEnd peer;
        private volatile boolean dropping;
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
            if (closed) {
                throw new ClosedChannelException();
            }
            if (dropping || peer.closed) {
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

    @Test
    @DisplayName("a buffered-amount-low handler that restores its interrupt status on the timer thread keeps the "
            + "retransmission timer running")
    void timerHandlerLeavesInterruptStatus() throws Exception {
        var pipe = PipeEnd.pair();
        var made = new AtomicInteger();
        // the socket makes its reader, then its timer, then its writer thread
        ThreadFactory factory = task -> Thread.ofVirtual()
                .name(switch (made.getAndIncrement()) {
                    case 0 -> "A-reader";
                    case 1 -> "A-timer";
                    default -> "A-writer";
                }).unstarted(task);
        var onTimer = new AtomicBoolean();
        var connecting = new SctpSocket[1];
        var peer = Thread.ofVirtual().start(() -> {
            try {
                connecting[0] = builder(pipe[1], "Z").connect(TIMEOUT);
            } catch (Exception exception) {
                throw new AssertionError(exception);
            }
        });
        try (var sender = builder(pipe[0], "A").threadFactory(factory)
                .onBufferedAmountLow(stream -> {
                    if (Thread.currentThread().getName().equals("A-timer")) {
                        onTimer.set(true);
                        Thread.currentThread().interrupt();
                    }
                })
                .connect(TIMEOUT)) {
            peer.join();
            try (var receiver = connecting[0]) {
                var stream = sender.selectStream(StreamId.of(1));
                // timed messages sent into a path that drops them expire, and the timer thread that discards them
                // raises the buffered-amount-low handler
                for (var round = 0; round < 20 && !onTimer.get(); round++) {
                    pipe[0].dropping = true;
                    for (var index = 0; index < 30; index++) {
                        stream.prepareSend(PROTOCOL).lifetime(Duration.ofMillis(30))
                                .send(ByteBuffer.wrap(new byte[1000]));
                    }
                    Thread.sleep(300);
                    pipe[0].dropping = false;
                }
                assertTrue(onTimer.get(), "the handler never ran on the timer thread");
                // a reliable message whose first transmission is lost arrives only through the retransmission timer
                pipe[0].dropping = true;
                stream.send(PROTOCOL, ByteBuffer.wrap(new byte[]{42}));
                Thread.sleep(50);
                pipe[0].dropping = false;
                Message arrived = null;
                var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (System.nanoTime() < deadline) {
                    var message = receiver.receive(Duration.ofMillis(200));
                    if (message != null && message.payload().remaining() == 1) {
                        arrived = message;
                        break;
                    }
                }
                assertNotNull(arrived, "the lost message was never retransmitted");
            }
        }
    }
}
