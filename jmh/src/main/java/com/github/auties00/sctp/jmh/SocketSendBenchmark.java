package com.github.auties00.sctp.jmh;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.MessageHandler;
import com.github.auties00.sctp.PacketReceiver;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.PushPacketTransport;
import com.github.auties00.sctp.SctpSocket;
import com.github.auties00.sctp.StreamId;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The send and query path of a socket whose messages a relay carries one at a time: two sockets
 * over an in-memory datagram path that delivers each packet into the peer on the sending thread,
 * as a DTLS association on an in-memory or kernel-bypass path does, with a transport that sends
 * without blocking, so every packet is written by the thread that generated it.
 *
 * <ul>
 *   <li>{@code send}: reads the stream's buffered amount, then offers one message with
 *       {@code trySend}, and waits for the peer's message handler to take it, which it does on
 *       the sending thread unless another thread was writing.</li>
 *   <li>{@code bufferedAmount}: reads the stream's buffered amount on an idle association.</li>
 *   <li>{@code contended}: one thread sends as {@code send} does while another reads the
 *       buffered amount in a loop, as a producer that paces itself on it does.</li>
 * </ul>
 *
 * <p>Run with {@code -prof com.github.auties00.sctp.jmh.ThreadParkProfiler}: every packet of
 * these paths is handled on the thread that sent it, so the parks that remain come from the
 * threads that run beside the path (the sockets' timers and writers) and from the contention on
 * the association's lock.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class SocketSendBenchmark {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final PayloadProtocolId BINARY = PayloadProtocolId.of(53);
    private static final StreamId STREAM = StreamId.of(1);

    @Param({"160"})
    int payloadSize;

    private SctpSocket sender;
    private SctpSocket receiver;
    private SctpSocket.Stream stream;
    private byte[] payload;

    /**
     * The messages the receiver's handler took; written by the delivering thread.
     */
    private volatile long delivered;

    /**
     * The messages the sender offered and the socket accepted; written by the sending thread.
     */
    private long sent;

    @Setup(Level.Trial)
    public void setup() throws Exception {
        payload = new byte[payloadSize];
        new Random(1).nextBytes(payload);
        var pipe = SyncPipe.pair();
        var other = new AtomicReference<SctpSocket>();
        var failure = new AtomicReference<Throwable>();
        var thread = Thread.ofVirtual().start(() -> {
            try {
                other.set(builder(pipe[1], "relay").connect(TIMEOUT));
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });
        sender = builder(pipe[0], "local").connect(TIMEOUT);
        thread.join();
        if (failure.get() != null) {
            sender.close();
            throw new IllegalStateException(failure.get());
        }
        receiver = other.get();
        receiver.startDelivery(new MessageHandler() {
            @Override
            public void onMessage(Message message) {
                delivered++;
            }
        });
        stream = sender.selectStream(STREAM);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        sender.close();
        receiver.close();
    }

    @Benchmark
    public int send() throws Exception {
        return sendOne();
    }

    @Benchmark
    public int bufferedAmount() {
        return stream.bufferedAmount();
    }

    @Benchmark
    @Group("contended")
    @GroupThreads(1)
    public int contendedSend() throws Exception {
        return sendOne();
    }

    @Benchmark
    @Group("contended")
    @GroupThreads(1)
    public int contendedBufferedAmount() {
        return stream.bufferedAmount();
    }

    /**
     * Offers one message after reading the buffered amount, as a sender that drops what does not
     * fit does, and waits for the receiver to take it.
     *
     * @return the buffered amount read before the send
     */
    private int sendOne() throws Exception {
        var buffered = stream.bufferedAmount();
        var request = stream.prepareSend(BINARY).ordered(false);
        while (!request.trySend(ByteBuffer.wrap(payload))) {
            Thread.onSpinWait();
        }
        var target = ++sent;
        while (delivered < target) {
            Thread.onSpinWait();
        }
        return buffered;
    }

    private static SctpSocket.Builder.Addressed builder(SyncPipe transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .heartbeatInterval(Duration.ZERO);
    }

    /**
     * One end of an in-memory datagram path that hands each sent datagram, copied as a DTLS record
     * would be opened into a buffer of its own, to the peer's receiver on the sending thread.
     */
    private static final class SyncPipe implements PushPacketTransport {
        private volatile SyncPipe peer;
        private volatile PacketReceiver receiver;
        private volatile boolean closed;

        static SyncPipe[] pair() {
            var first = new SyncPipe();
            var second = new SyncPipe();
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
            return true;
        }

        @Override
        public void send(ByteBuffer packet) throws IOException {
            if (closed) {
                throw new ClosedChannelException();
            }
            var target = peer;
            var other = target.receiver;
            if (target.closed || other == null) {
                return;
            }
            var copy = new byte[packet.remaining()];
            packet.get(copy);
            other.receive(ByteBuffer.wrap(copy));
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
