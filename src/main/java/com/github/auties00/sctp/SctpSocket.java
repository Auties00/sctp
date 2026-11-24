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

import com.github.auties00.sctp.association.Socket;
import com.github.auties00.sctp.exception.AssociationAbortedException;
import com.github.auties00.sctp.exception.BatchSendException;
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.exception.SuspendException;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.transmit.SendQueue;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.ByteChannel;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectableChannel;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.Set;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * A blocking SCTP socket that owns its transport: the headline API of this library.
 *
 * <p>An {@code SctpSocket} runs one SCTP association over a user-provided datagram transport: a
 * connected {@link DatagramSocket}, a connected blocking {@link DatagramChannel}, or any custom
 * {@link ByteChannel} that moves one datagram per read/write (a DTLS engine, a test pipe). The
 * socket is created through one of the {@link #builder(ByteChannel) builder} methods and its
 * {@linkplain Builder builder} terminals, configured with the same options as the protocol engine,
 * and used through plain blocking calls; there is no listener interface and no event loop to
 * drive.
 *
 * <p><strong>Threading model.</strong> Internally the socket runs three threads: a reader that
 * blocks on the transport and feeds received packets to the protocol engine, a timer that sleeps
 * until the engine's next timeout, and a writer that hands generated packets to the transport.
 * They are {@linkplain Thread#ofVirtual() virtual threads} unless a
 * {@linkplain Builder#threadFactory(ThreadFactory) thread factory} is configured, in which case
 * all three come from it; no executors are exposed. All state is guarded by one internal lock
 * (never held across a transport read or write, so a slow transport cannot freeze the socket),
 * making every method safe to call from any thread, including virtual threads belonging to the
 * caller.
 *
 * <p><strong>Notifications.</strong> What the peer or the passage of time causes (the peer
 * resetting streams, a stream's buffered amount falling to its low threshold, a non-fatal
 * protocol error) is delivered to the optional handlers registered on the builder. Handlers run
 * on whichever thread processed the event (usually the reader or the timer), after the socket's
 * lock is released, so they may call back into the socket; packet processing waits for them, so
 * they should not block for long.
 *
 * <p><strong>Logging.</strong> The socket logs through {@link System.Logger}: the normal events
 * of an association (a handshake collision, a duplicated chunk, a restart, a non-fatal protocol
 * error) at {@code DEBUG}, and only a failure of one of the caller's handlers at
 * {@code WARNING}.
 *
 * <p><strong>Blocking semantics.</strong> {@link #receive()} blocks until a message arrives;
 * send operations validate synchronously and block while the send buffer is full, resuming as the
 * peer acknowledges data. If the association dies (aborted by either peer, closed, or the
 * transport failed), every blocked call and every subsequent call throws
 * {@link AssociationAbortedException}. Blocking calls honor {@linkplain Thread#interrupt()
 * interruption} by throwing {@link InterruptedException}.
 *
 * <p><strong>Receive payload contract.</strong> The payload of a {@link Message} returned by
 * {@link #receive()} is a read-only {@link ByteBuffer} over memory the socket never modifies or
 * reuses: the caller may keep it, and hand it on, without copying it. On the send path, payload buffers are handed over to the socket following the {@link Message} contract:
 * the bytes between position and limit must not be modified once a send operation is invoked.
 *
 * <p><strong>Transport ownership.</strong> The socket owns its transport once a builder terminal
 * returns: {@link #close()} closes it, and a successful {@link #suspend(Duration)} (which
 * retires the socket silently, without any wire traffic) closes it as well. Suspended
 * associations are resumed over a fresh transport with the builders'
 * {@code resume(...)} terminals.
 *
 * <p>Typical usage:
 * {@snippet lang = java:
 * try (var socket = SctpSocket.builder(datagramSocket).connect(Duration.ofSeconds(5))) {
 *     socket.selectStream(StreamId.of(1))
 *             .send(PayloadProtocolId.of(53), ByteBuffer.wrap(payload));
 *     var reply = socket.receive();
 * }
 *}
 */
public final class SctpSocket implements AutoCloseable {
    private static final System.Logger LOGGER = System.getLogger(SctpSocket.class.getName());

    /**
     * The most bytes a single datagram can carry, used to size transport receive buffers.
     */
    private static final int MAX_DATAGRAM_SIZE = 65535;

    private final Socket engine;
    private final Transport transport;
    private final Hooks hooks;
    private final ReentrantLock lock;

    /**
     * Signalled whenever the engine was driven, for the callers waiting on the association's
     * state: send capacity, buffered amounts, tracked sends, stream resets, the handshake, the
     * shutdown and suspend quiescence. Receivers, the writer and the timer wait on conditions of
     * their own, so a packet wakes only the threads whose predicate it may have changed.
     */
    private final Condition changed;

    /**
     * Signalled when a received message is ready to be retrieved, once per ready message (each
     * woken receiver passes the signal on while messages remain), and when the association ends.
     */
    private final Condition messageReady;

    /**
     * Signalled when packets are queued for the writer thread, and when the socket ends.
     */
    private final Condition writerWake;

    /**
     * Signalled when the engine's next timeout moved before the one the timer thread sleeps
     * until, and when the socket ends.
     */
    private final Condition timerWake;

    /**
     * The engine time, in nanoseconds, the timer thread sleeps until, or {@link Long#MIN_VALUE}
     * while it is not sleeping; guarded by {@link #lock}.
     */
    private long timerSleepsUntil;

    /**
     * The {@link #suspend(Duration)} calls waiting for quiescence, which retrieving a message may
     * complete; guarded by {@link #lock}.
     */
    private int suspendWaiters;

    /**
     * The serialized packets generated by the engine and not yet written to the transport;
     * guarded by {@link #lock}. Packets are queued by {@link #dispatchLocked(List)} and written
     * in FIFO order by {@link #flushWrites()}, never while holding {@link #lock}, so a blocking
     * transport write cannot freeze the socket.
     */
    private final ArrayDeque<byte[]> pendingWrites;

    /**
     * Serializes transport writes across threads, so queued packets keep their FIFO order while
     * {@link #lock} stays free during the (possibly blocking) writes.
     */
    private final ReentrantLock writeLock;

    private final Map<Long, TrackedSend> trackedSends;
    /**
     * The blocked stream reset calls, each woken through its own condition when the last of its
     * streams completes, so a packet that completes none of them wakes none of them; guarded by
     * {@link #lock}.
     */
    private final List<ResetWaiter> resetWaiters;
    private final long epochNanos;
    private final int streamingChunkSize;
    private final int streamingHighWaterMark;

    /**
     * The next lifecycle id used to correlate tracked sends; guarded by {@link #lock}.
     */
    private long nextLifecycleId;

    /**
     * Whether the engine reported the association as connected; guarded by {@link #lock}.
     */
    private boolean connected;

    /**
     * Whether the engine reported the association as closed (gracefully or by {@link #close()});
     * guarded by {@link #lock}.
     */
    private boolean closed;

    /**
     * Whether the socket has been terminated: closed, shut down or suspended. Stops the internal
     * threads; guarded by {@link #lock}.
     */
    private boolean terminated;

    /**
     * Whether the association ended through the graceful SHUTDOWN procedure, started by either
     * side, rather than by {@link #close()} or {@link #suspend(Duration)}; guarded by
     * {@link #lock}.
     */
    private boolean shutDown;

    /**
     * The category and reason of the error that ended the association, or {@code null} kind while
     * the association is alive; guarded by {@link #lock}.
     */
    private ErrorKind deathKind;
    private String deathReason;

    /**
     * The error cause codes of the ABORT chunk that ended the association, empty when it did not
     * end because of a received ABORT chunk; guarded by {@link #lock}.
     */
    private List<Integer> deathCauseCodes;

    private SctpSocket(String name, SctpOptions options, RandomGenerator random,
                       Transport transport, Hooks hooks) {
        this.engine = new Socket(name, options, random);
        this.transport = transport;
        this.hooks = hooks;
        this.deathCauseCodes = List.of();
        this.lock = new ReentrantLock();
        this.changed = lock.newCondition();
        this.messageReady = lock.newCondition();
        this.writerWake = lock.newCondition();
        this.timerWake = lock.newCondition();
        this.timerSleepsUntil = Long.MIN_VALUE;
        this.pendingWrites = new ArrayDeque<>();
        this.writeLock = new ReentrantLock();
        this.trackedSends = new HashMap<>();
        this.resetWaiters = new ArrayList<>();
        this.epochNanos = System.nanoTime();
        this.nextLifecycleId = 1;
        this.streamingChunkSize = Math.max(1,
                options.mtu() - SctpPacket.COMMON_HEADER_SIZE - DataChunk.HEADER_SIZE);
        this.streamingHighWaterMark = Math.max(2 * streamingChunkSize,
                Math.min(Math.min(options.maxSendBufferSize(), options.perStreamSendQueueLimit()),
                        MAX_DATAGRAM_SIZE) / 2);
    }

    /**
     * Starts building a socket over an already-addressed {@link ByteChannel} transport: each
     * {@code read} must return exactly one received datagram and each {@code write} must send its
     * whole buffer as one datagram. A connected blocking {@link DatagramChannel} qualifies
     * directly; DTLS engines and in-memory pipes implement the same contract. The channel must
     * support one concurrently blocked read alongside writes from other threads.
     *
     * @param channel the transport channel; must be open and in blocking mode, and, when it is a
     *                {@link DatagramChannel}, connected
     * @return an addressed builder over {@code channel}
     * @throws NullPointerException     if {@code channel} is {@code null}
     * @throws IllegalArgumentException if {@code channel} is closed, non-blocking, or an
     *                                  unconnected {@link DatagramChannel}
     */
    public static Builder.Addressed builder(ByteChannel channel) {
        Objects.requireNonNull(channel, "channel");
        if (!channel.isOpen()) {
            throw new IllegalArgumentException("channel must be open");
        }
        if (channel instanceof SelectableChannel selectable && !selectable.isBlocking()) {
            throw new IllegalArgumentException("channel must be in blocking mode");
        }
        if (channel instanceof DatagramChannel datagram && !datagram.isConnected()) {
            throw new IllegalArgumentException("datagram channel must be connected");
        }
        return new Builder.Addressed(new ByteChannelTransport(channel));
    }

    /**
     * Starts building a socket over an already-addressed {@link PacketTransport}, which hands
     * whole datagrams to the socket without the copy a {@link ByteChannel} read makes: each
     * received buffer is given to the socket, and each sent packet is lent to the transport for
     * the duration of the call.
     *
     * @param transport the transport; it must be open
     * @return an addressed builder over {@code transport}
     * @throws NullPointerException if {@code transport} is {@code null}
     */
    public static Builder.Addressed builder(PacketTransport transport) {
        Objects.requireNonNull(transport, "transport");
        return new Builder.Addressed(new PacketTransportAdapter(transport));
    }

    /**
     * Starts building a socket over an already-addressed {@link DatagramSocket} transport.
     *
     * @param socket the transport socket; must be open and connected
     * @return an addressed builder over {@code socket}
     * @throws NullPointerException     if {@code socket} is {@code null}
     * @throws IllegalArgumentException if {@code socket} is closed or not connected
     */
    public static Builder.Addressed builder(DatagramSocket socket) {
        Objects.requireNonNull(socket, "socket");
        if (socket.isClosed()) {
            throw new IllegalArgumentException("socket must be open");
        }
        if (!socket.isConnected()) {
            throw new IllegalArgumentException("socket must be connected");
        }
        return new Builder.Addressed(new DatagramSocketTransport(socket));
    }

    /**
     * Starts building a socket whose transport this library creates, addresses and owns: the
     * supplier provides an unconnected {@link DatagramSocket} (typically
     * {@code new DatagramSocket()} wrapped to handle the checked exception, or a pre-bound one),
     * and the builder's terminals connect it to the remote address they are given.
     * {@link DatagramChannel} users adapt with {@code () -> channel.socket()}.
     *
     * @param transportFactory the factory of the transport socket, invoked once per terminal call
     * @return an unaddressed builder over the factory
     * @throws NullPointerException if {@code transportFactory} is {@code null}
     */
    public static Builder.Unaddressed builder(Supplier<DatagramSocket> transportFactory) {
        Objects.requireNonNull(transportFactory, "transportFactory");
        return new Builder.Unaddressed(transportFactory);
    }

    /**
     * Returns the version of this library.
     *
     * <p>The version is read from the {@code Implementation-Version} attribute of the jar
     * manifest, which is available when running from the released jar; when it is not available,
     * for example when running from exploded classes, {@code "dev"} is returned.
     *
     * @return the version of this library, or {@code "dev"} if it is unknown
     */
    public static String version() {
        return Socket.version();
    }

    /**
     * The builder of an {@link SctpSocket}, sealed into two families named for who owns transport
     * addressing: {@link Addressed} wraps a transport that already knows its peer, while
     * {@link Unaddressed} creates, addresses and owns the transport itself. The shared option
     * methods configure the association and are implemented once here, each returning the
     * concrete builder through the self type {@code B} so chaining stays typed; each family
     * finishes with its own terminals.
     *
     * <p>Options are validated when a terminal is invoked; invalid values are rejected with an
     * {@link IllegalArgumentException} (or {@link NullPointerException} for {@code null}s).
     * Builders are single-use and not thread-safe.
     *
     * @param <B> the self type, the concrete builder family that every option method returns
     */
    public static abstract sealed class Builder<B extends Builder<B>>
            permits Builder.Addressed, Builder.Unaddressed {
        private final SctpOptions.Builder options;
        private String name;
        private RandomGenerator random;
        private Consumer<List<SctpStream>> onIncomingStreamsReset;
        private Consumer<SctpStream> onBufferedAmountLow;
        private Runnable onTotalBufferedAmountLow;
        private Consumer<SocketEvent.Error> onError;
        private ThreadFactory threadFactory;

        private Builder() {
            this.options = SctpOptions.builder();
            this.name = "sctp";
        }

        /**
         * Names the socket, for log messages only.
         *
         * @param name the socket name
         * @return this builder
         * @throws NullPointerException if {@code name} is {@code null}
         */
        public B name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return self();
        }

        /**
         * Sets the source of the socket's random material (initial transmission sequence number,
         * verification tags, tie tags). Defaults to {@link SecureRandom#getInstanceStrong()};
         * tests inject a deterministic generator here.
         *
         * @param random the random generator
         * @return this builder
         * @throws NullPointerException if {@code random} is {@code null}
         */
        public B random(RandomGenerator random) {
            this.random = Objects.requireNonNull(random, "random");
            return self();
        }

        /**
         * Registers the handler invoked when the peer resets some of its outgoing streams, the
         * one asynchronous notification of this API, as it is initiated by the peer. The handler
         * receives the affected streams as handles (an empty list means every stream was reset)
         * and runs on an internal virtual thread without holding the socket's lock, so it may
         * freely call back into the socket; it should not block for long, as packet processing
         * waits for it.
         *
         * @param handler the handler of peer-initiated stream resets
         * @return this builder
         * @throws NullPointerException if {@code handler} is {@code null}
         */
        public B onIncomingStreamsReset(Consumer<List<SctpStream>> handler) {
            this.onIncomingStreamsReset = Objects.requireNonNull(handler, "handler");
            return self();
        }

        /**
         * Registers the handler invoked when a stream's buffered amount falls from above its
         * {@linkplain Stream#setBufferedAmountLowThreshold(int) low threshold} to at or below
         * it, once per such crossing; raising a stream's threshold to or above its buffered
         * amount counts as a crossing too. The handler receives the stream's handle and runs like
         * the {@linkplain #onIncomingStreamsReset(Consumer) stream reset handler}: without the
         * socket's lock, on the thread that processed the acknowledgement (or, for a threshold
         * change, on the thread that changed it).
         *
         * @param handler the handler of per-stream buffered-amount-low crossings
         * @return this builder
         * @throws NullPointerException if {@code handler} is {@code null}
         */
        public B onBufferedAmountLow(Consumer<SctpStream> handler) {
            this.onBufferedAmountLow = Objects.requireNonNull(handler, "handler");
            return self();
        }

        /**
         * Registers the handler invoked when the buffered amount of every stream together falls
         * from above the {@linkplain #totalBufferedAmountLowThreshold(int) total low threshold}
         * to at or below it, once per such crossing. It runs like
         * {@link #onBufferedAmountLow(Consumer)}.
         *
         * @param handler the handler of total buffered-amount-low crossings
         * @return this builder
         * @throws NullPointerException if {@code handler} is {@code null}
         */
        public B onTotalBufferedAmountLow(Runnable handler) {
            this.onTotalBufferedAmountLow = Objects.requireNonNull(handler, "handler");
            return self();
        }

        /**
         * Registers the handler invoked for every non-fatal error the association reports: a
         * packet that fails to parse or carries the wrong verification tag, a chunk that arrives
         * in the wrong state, or an ERROR chunk from the peer. The association stays usable
         * after each of them, so by default they are only logged, at {@code DEBUG}; the handler
         * lets the caller count or surface them. It runs like
         * {@link #onBufferedAmountLow(Consumer)}.
         *
         * @param handler the handler of non-fatal errors
         * @return this builder
         * @throws NullPointerException if {@code handler} is {@code null}
         */
        public B onError(Consumer<SocketEvent.Error> handler) {
            this.onError = Objects.requireNonNull(handler, "handler");
            return self();
        }

        /**
         * Sets the factory of the socket's three internal threads (reader, timer and writer).
         * The terminals create the threads with {@link ThreadFactory#newThread(Runnable)} and
         * start them; a factory that returns {@code null} makes the terminal fail with an
         * {@link IllegalStateException}. By default the threads are virtual threads named
         * {@code sctp-reader}, {@code sctp-timer} and {@code sctp-writer}.
         *
         * @param threadFactory the factory of the internal threads
         * @return this builder
         * @throws NullPointerException if {@code threadFactory} is {@code null}
         */
        public B threadFactory(ThreadFactory threadFactory) {
            this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
            return self();
        }

        /**
         * Sets the local SCTP port written in the common header of every packet. Incoming packets
         * are verified to be addressed to it (default: 5000).
         *
         * @param localPort the local port, an unsigned 16-bit value
         * @return this builder
         */
        public B localPort(int localPort) {
            options.localPort(localPort);
            return self();
        }

        /**
         * Sets the remote SCTP port written in the common header of every packet (default: 5000).
         *
         * @param remotePort the remote port, an unsigned 16-bit value
         * @return this builder
         */
        public B remotePort(int remotePort) {
            options.remotePort(remotePort);
            return self();
        }

        /**
         * Sets the announced maximum number of incoming streams. The value is constant for the
         * association's lifetime (default: 65535).
         *
         * @param announcedMaximumIncomingStreams the maximum, an unsigned 16-bit value
         * @return this builder
         */
        public B announcedMaximumIncomingStreams(int announcedMaximumIncomingStreams) {
            options.announcedMaximumIncomingStreams(announcedMaximumIncomingStreams);
            return self();
        }

        /**
         * Sets the announced maximum number of outgoing streams. The value is constant for the
         * association's lifetime (default: 65535).
         *
         * @param announcedMaximumOutgoingStreams the maximum, an unsigned 16-bit value
         * @return this builder
         */
        public B announcedMaximumOutgoingStreams(int announcedMaximumOutgoingStreams) {
            options.announcedMaximumOutgoingStreams(announcedMaximumOutgoingStreams);
            return self();
        }

        /**
         * Sets the maximum SCTP packet size: generated packets never exceed it. It does not
         * include any overhead from DTLS, TURN, UDP or IP headers (default: 1191, derived from
         * the minimum IPv6 MTU minus conservative header estimates).
         *
         * @param maxTransmissionUnit the maximum SCTP packet size, in bytes
         * @return this builder
         */
        public B maxTransmissionUnit(int maxTransmissionUnit) {
            options.mtu(maxTransmissionUnit);
            return self();
        }

        /**
         * Sets the largest allowed payload of a sent message; larger sends are rejected. Incoming
         * messages are limited by {@link #maxReceivedMessageSize(int)} instead (default: 262144).
         *
         * @param maxMessageSize the largest allowed sent payload, in bytes
         * @return this builder
         */
        public B maxMessageSize(int maxMessageSize) {
            options.maxMessageSize(maxMessageSize);
            return self();
        }

        /**
         * Sets the largest allowed payload of a received message (default: no limit). A peer
         * that sends a larger message gets it dropped, never delivered, and the association
         * aborted with a Protocol Violation error cause, failing with
         * {@link ErrorKind#PROTOCOL_VIOLATION}. A message must also fit in the receive window to
         * be received.
         *
         * @param maxReceivedMessageSize the largest allowed received payload, in bytes
         * @return this builder
         */
        public B maxReceivedMessageSize(int maxReceivedMessageSize) {
            options.maxReceivedMessageSize(maxReceivedMessageSize);
            return self();
        }

        /**
         * Sets the priority streams start with, until overridden per stream with
         * {@link SctpStream#setPriority(int)} (default: 256).
         *
         * @param defaultStreamPriority the default priority, an unsigned 16-bit value
         * @return this builder
         */
        public B defaultStreamPriority(int defaultStreamPriority) {
            options.defaultStreamPriority(defaultStreamPriority);
            return self();
        }

        /**
         * Sets the maximum receive window buffer size, which bounds receive-side memory and
         * should exceed the largest message to be received (default: 5242880).
         *
         * @param maxReceiverWindowBufferSize the receive window buffer size, in bytes
         * @return this builder
         */
        public B maxReceiverWindowBufferSize(int maxReceiverWindowBufferSize) {
            options.maxReceiverWindowBufferSize(maxReceiverWindowBufferSize);
            return self();
        }

        /**
         * Sets the total send buffer size: blocking sends wait while the buffered amount is at or
         * above it (default: 2000000).
         *
         * @param maxSendBufferSize the send buffer size limit, in bytes
         * @return this builder
         */
        public B maxSendBufferSize(int maxSendBufferSize) {
            options.maxSendBufferSize(maxSendBufferSize);
            return self();
        }

        /**
         * Sets the per-stream send buffer limit, the per-stream counterpart of
         * {@link #maxSendBufferSize(int)} (default: 2000000).
         *
         * @param perStreamSendQueueLimit the per-stream send buffer limit, in bytes
         * @return this builder
         */
        public B perStreamSendQueueLimit(int perStreamSendQueueLimit) {
            options.perStreamSendQueueLimit(perStreamSendQueueLimit);
            return self();
        }

        /**
         * Sets the threshold under which the total buffered send amount is considered "low"
         * (default: 1800000).
         *
         * @param totalBufferedAmountLowThreshold the threshold, in bytes
         * @return this builder
         */
        public B totalBufferedAmountLowThreshold(int totalBufferedAmountLowThreshold) {
            options.totalBufferedAmountLowThreshold(totalBufferedAmountLowThreshold);
            return self();
        }

        /**
         * Sets the default per-stream threshold under which a stream's buffered send amount is
         * considered "low" (default: 0).
         *
         * @param defaultStreamBufferedAmountLowThreshold the threshold, in bytes
         * @return this builder
         */
        public B defaultStreamBufferedAmountLowThreshold(int defaultStreamBufferedAmountLowThreshold) {
            options.defaultStreamBufferedAmountLowThreshold(defaultStreamBufferedAmountLowThreshold);
            return self();
        }

        /**
         * Sets the largest accepted round-trip time measurement; larger measurements are
         * discarded (default: 60 seconds).
         *
         * @param roundTripTimeMax the largest accepted round-trip time
         * @return this builder
         */
        public B roundTripTimeMax(Duration roundTripTimeMax) {
            options.rttMax(roundTripTimeMax);
            return self();
        }

        /**
         * Sets the initial retransmission timeout (default: 500 milliseconds).
         *
         * @param retransmissionTimeoutInitial the initial retransmission timeout
         * @return this builder
         */
        public B retransmissionTimeoutInitial(Duration retransmissionTimeoutInitial) {
            options.rtoInitial(retransmissionTimeoutInitial);
            return self();
        }

        /**
         * Sets the minimum retransmission timeout, which must exceed the peer's expected delayed
         * acknowledgement timeout (default: 400 milliseconds).
         *
         * @param retransmissionTimeoutMin the minimum retransmission timeout
         * @return this builder
         */
        public B retransmissionTimeoutMin(Duration retransmissionTimeoutMin) {
            options.rtoMin(retransmissionTimeoutMin);
            return self();
        }

        /**
         * Sets the maximum retransmission timeout (default: 60 seconds).
         *
         * @param retransmissionTimeoutMax the maximum retransmission timeout
         * @return this builder
         */
        public B retransmissionTimeoutMax(Duration retransmissionTimeoutMax) {
            options.rtoMax(retransmissionTimeoutMax);
            return self();
        }

        /**
         * Sets the T1-init timer, which paces INIT retransmissions during connection
         * establishment (default: 1 second).
         *
         * @param t1InitTimeout the T1-init timeout
         * @return this builder
         */
        public B t1InitTimeout(Duration t1InitTimeout) {
            options.t1InitTimeout(t1InitTimeout);
            return self();
        }

        /**
         * Sets the T1-cookie timer, which paces COOKIE-ECHO retransmissions during connection
         * establishment (default: 1 second).
         *
         * @param t1CookieTimeout the T1-cookie timeout
         * @return this builder
         */
        public B t1CookieTimeout(Duration t1CookieTimeout) {
            options.t1CookieTimeout(t1CookieTimeout);
            return self();
        }

        /**
         * Sets the T2-shutdown timer, which paces SHUTDOWN retransmissions during graceful
         * shutdown (default: 1 second).
         *
         * @param t2ShutdownTimeout the T2-shutdown timeout
         * @return this builder
         */
        public B t2ShutdownTimeout(Duration t2ShutdownTimeout) {
            options.t2ShutdownTimeout(t2ShutdownTimeout);
            return self();
        }

        /**
         * Caps how large the exponentially backed-off timers (T1-init, T1-cookie, T2-shutdown,
         * T3-rtx) can grow. Lower caps recover faster from transient network issues but may
         * require raising the retransmission limits (default: uncapped).
         *
         * @param maxTimerBackoffDuration the upper bound on backed-off timeouts
         * @return this builder
         * @throws NullPointerException if {@code maxTimerBackoffDuration} is {@code null}
         */
        public B maxTimerBackoffDuration(Duration maxTimerBackoffDuration) {
            options.maxTimerBackoffDuration(maxTimerBackoffDuration);
            return self();
        }

        /**
         * Sets the heartbeat interval, used on idle connections only; zero disables heartbeats
         * (default: 30 seconds).
         *
         * @param heartbeatInterval the heartbeat interval
         * @return this builder
         */
        public B heartbeatInterval(Duration heartbeatInterval) {
            options.heartbeatInterval(heartbeatInterval);
            return self();
        }

        /**
         * Sets the longest time between receiving an unacknowledged packet and sending the SACK
         * for it; the smaller of half the retransmission timeout and this value is used
         * (default: 200 milliseconds).
         *
         * @param delayedAcknowledgementMaxTimeout the delayed acknowledgement timeout
         * @return this builder
         */
        public B delayedAcknowledgementMaxTimeout(Duration delayedAcknowledgementMaxTimeout) {
            options.delayedAckMaxTimeout(delayedAcknowledgementMaxTimeout);
            return self();
        }

        /**
         * Sets the lower limit of the measured round-trip time variance. Values below the peer's
         * delayed acknowledgement timeout (plus margin) risk unnecessary retransmissions
         * (default: 220 milliseconds).
         *
         * @param minRoundTripTimeVariance the minimum round-trip time variance
         * @return this builder
         */
        public B minRoundTripTimeVariance(Duration minRoundTripTimeVariance) {
            options.minRttVariance(minRoundTripTimeVariance);
            return self();
        }

        /**
         * Sets the initial congestion window size, in units of the maximum transmission unit
         * (default: 10).
         *
         * @param maxTransmissionUnits the initial congestion window, in packets
         * @return this builder
         */
        public B initialCongestionWindow(int maxTransmissionUnits) {
            options.cwndMtusInitial(maxTransmissionUnits);
            return self();
        }

        /**
         * Sets the minimum congestion window size upon detection of packet loss by selective
         * acknowledgement, in units of the maximum transmission unit (default: 4).
         *
         * @param maxTransmissionUnits the minimum congestion window, in packets
         * @return this builder
         */
        public B minCongestionWindow(int maxTransmissionUnits) {
            options.cwndMtusMin(maxTransmissionUnits);
            return self();
        }

        /**
         * Sets the congestion window size, in units of the maximum transmission unit, at or above
         * which the congestion controller avoids filling the window completely when that would
         * fragment large messages into very small packets (default: 6).
         *
         * @param maxTransmissionUnits the threshold, in packets
         * @return this builder
         */
        public B avoidFragmentationCongestionWindow(int maxTransmissionUnits) {
            options.avoidFragmentationCwndMtus(maxTransmissionUnits);
            return self();
        }

        /**
         * Sets the number of packets that may be sent in one burst (default: 4).
         *
         * @param maxBurst the burst limit, in packets
         * @return this builder
         */
        public B maxBurst(int maxBurst) {
            options.maxBurst(maxBurst);
            return self();
        }

        /**
         * Sets the maximum number of retransmission attempts per DATA chunk before the
         * association is considered lost (default: 10).
         *
         * @param maxRetransmissions the retransmission limit
         * @return this builder
         */
        public B maxRetransmissions(int maxRetransmissions) {
            options.maxRetransmissions(maxRetransmissions);
            return self();
        }

        /**
         * Sets the maximum number of INIT retransmission attempts before a connection attempt is
         * abandoned (default: 8).
         *
         * @param maxInitRetransmissions the INIT retransmission limit
         * @return this builder
         */
        public B maxInitRetransmissions(int maxInitRetransmissions) {
            options.maxInitRetransmits(maxInitRetransmissions);
            return self();
        }

        /**
         * Enables or disables the RFC 3758 Partial Reliability Extension, which message
         * lifetimes, retransmission limits and streaming sends rely on (default: enabled).
         *
         * @param partialReliability whether partial reliability is negotiated
         * @return this builder
         */
        public B partialReliability(boolean partialReliability) {
            options.enablePartialReliability(partialReliability);
            return self();
        }

        /**
         * Enables or disables RFC 8260 stream schedulers and user message interleaving
         * (default: disabled).
         *
         * @param messageInterleaving whether message interleaving is negotiated
         * @return this builder
         */
        public B messageInterleaving(boolean messageInterleaving) {
            options.enableMessageInterleaving(messageInterleaving);
            return self();
        }

        /**
         * Sets whether the current retransmission timeout is added to the heartbeat interval
         * (default: true).
         *
         * @param include whether the retransmission timeout is added
         * @return this builder
         */
        public B heartbeatIntervalIncludesRoundTripTime(boolean include) {
            options.heartbeatIntervalIncludeRtt(include);
            return self();
        }

        /**
         * Sets the RFC 9653 zero-checksum alternate error detection method. Both peers must be
         * configured with the same explicit method for checksums to be elided (default:
         * {@link ZeroChecksumMethod#NONE}).
         *
         * @param zeroChecksumMethod the alternate error detection method
         * @return this builder
         * @throws NullPointerException if {@code zeroChecksumMethod} is {@code null}
         */
        public B zeroChecksumMethod(ZeroChecksumMethod zeroChecksumMethod) {
            options.zeroChecksumMethod(zeroChecksumMethod);
            return self();
        }

        /**
         * Sets the SCTP implementation identity this socket declares: the state cookie minted
         * during connection establishment starts with that identity's
         * {@linkplain SctpImplementation#cookieSignature() cookie signature}, which is what
         * peers' implementation detection heuristics read (default:
         * {@link SctpImplementation#DCSCTP_JAVA}).
         *
         * <p>Any identity with a nonzero cookie signature is accepted: the built-in constants,
         * including {@link SctpImplementation#USRSCTP}, and custom identities created with the
         * {@link SctpImplementation} factories. Only {@link SctpImplementation#UNKNOWN}, the
         * detection sentinel with signature zero, is rejected when a terminal is invoked. The
         * state cookie is opaque to the peer and echoed back verbatim, so the choice has no wire
         * interoperability impact beyond how the peer reports this socket in its equivalent of
         * {@link NegotiatedCapabilities#peerImplementation()}.
         *
         * @param implementation the identity whose cookie signature is minted
         * @return this builder
         * @throws NullPointerException     if {@code implementation} is {@code null}
         * @throws IllegalArgumentException if {@code implementation} has a cookie signature of
         *                                  zero (thrown by the terminal)
         */
        public B implementation(SctpImplementation implementation) {
            options.implementation(implementation);
            return self();
        }

        /**
         * Enables or disables wire and event tracing: every sent and received packet is dumped in
         * Wireshark {@code text2pcap} format through {@link System.Logger} (default: disabled).
         *
         * @param packetLogging whether packet dumps and event traces are emitted
         * @return this builder
         */
        public B packetLogging(boolean packetLogging) {
            options.packetLogging(packetLogging);
            return self();
        }

        /**
         * Returns this builder with its concrete family type, which lets the shared option
         * methods keep chains typed.
         *
         * @return this builder
         */
        abstract B self();

        SctpSocket build(Transport transport) {
            var random = this.random != null ? this.random : strongRandom();
            return new SctpSocket(name, options.build(), random, transport,
                    new Hooks(threadFactory, onIncomingStreamsReset, onBufferedAmountLow,
                            onTotalBufferedAmountLow, onError));
        }

        private static RandomGenerator strongRandom() {
            try {
                return SecureRandom.getInstanceStrong();
            } catch (NoSuchAlgorithmException exception) {
                // Every Java platform is required to ship at least one strong SecureRandom
                throw new AssertionError("no strong SecureRandom available", exception);
            }
        }

        /**
         * The builder family over an already-addressed transport: the caller created the
         * transport and connected it to the peer; the socket owns it from the first terminal
         * call onwards.
         */
        public static final class Addressed extends Builder<Addressed> {
            private final Transport transport;

            private Addressed(Transport transport) {
                this.transport = transport;
            }

            @Override
            Addressed self() {
                return this;
            }

            /**
             * Connects: performs the blocking SCTP four-way handshake over the transport and
             * returns the connected socket. On failure (handshake timeout, abort or
             * interruption), the socket and its transport are closed before throwing.
             *
             * @param timeout how long to wait for the handshake to complete
             * @return the connected socket
             * @throws IOException                 if the transport fails, or, as a
             *                                     {@link SocketTimeoutException}, if the
             *                                     handshake does not complete within
             *                                     {@code timeout}
             * @throws AssociationAbortedException if the connection attempt is aborted, for
             *                                     example after too many INIT retransmissions
             * @throws InterruptedException        if the calling thread is interrupted while
             *                                     waiting
             * @throws NullPointerException        if {@code timeout} is {@code null}
             * @throws IllegalArgumentException    if {@code timeout} is negative or any option
             *                                     is out of range
             */
            public SctpSocket connect(Duration timeout)
                    throws IOException, AssociationAbortedException, InterruptedException {
                var socket = build(transport);
                return socket.connectBlocking(timeout);
            }

            /**
             * Builds the socket without initiating a handshake: outgoing messages queue until an
             * association exists, and a peer-initiated handshake (passive open) is accepted and
             * completes the association.
             *
             * @return the socket, listening for a peer-initiated handshake
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpSocket unconnected() {
                var socket = build(transport);
                socket.startThreadsOrClose();
                return socket;
            }

            /**
             * Resumes an association previously captured by {@link SctpSocket#suspend(Duration)}:
             * the socket picks up exactly where the suspended one stopped, with the same
             * verification tags and sequence numbers, so the peer never notices the move.
             *
             * @param suspended the suspended association to resume
             * @return the resumed socket, connected if {@code suspended} was captured from a
             *         connected association
             * @throws NullPointerException     if {@code suspended} is {@code null}
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpSocket resume(SuspendedAssociation suspended) {
                Objects.requireNonNull(suspended, "suspended");
                var socket = build(transport);
                socket.resumeFromState(suspended);
                return socket;
            }
        }

        /**
         * The builder family whose transport this library creates, addresses and owns: the
         * terminals receive the remote address, connect the supplied {@link DatagramSocket} to it
         * and hand the transport to the socket. There is no {@code unconnected()} terminal, as a
         * passive open requires an already-known peer.
         */
        public static final class Unaddressed extends Builder<Unaddressed> {
            private final Supplier<DatagramSocket> transportFactory;

            private Unaddressed(Supplier<DatagramSocket> transportFactory) {
                this.transportFactory = transportFactory;
            }

            @Override
            Unaddressed self() {
                return this;
            }

            /**
             * Connects: creates the transport, connects it to {@code remote}, performs the
             * blocking SCTP four-way handshake and returns the connected socket. On failure the
             * socket and its transport are closed before throwing.
             *
             * @param remote  the remote transport address to connect to
             * @param timeout how long to wait for the handshake to complete
             * @return the connected socket
             * @throws IOException                 if creating or connecting the transport fails,
             *                                     or, as a {@link SocketTimeoutException}, if
             *                                     the handshake does not complete within
             *                                     {@code timeout}
             * @throws AssociationAbortedException if the connection attempt is aborted
             * @throws InterruptedException        if the calling thread is interrupted while
             *                                     waiting
             * @throws NullPointerException        if {@code remote} or {@code timeout} is
             *                                     {@code null}
             * @throws IllegalArgumentException    if {@code timeout} is negative or any option
             *                                     is out of range
             */
            public SctpSocket connect(SocketAddress remote, Duration timeout)
                    throws IOException, AssociationAbortedException, InterruptedException {
                var socket = build(createTransport(remote));
                return socket.connectBlocking(timeout);
            }

            /**
             * Resumes an association previously captured by {@link SctpSocket#suspend(Duration)}
             * over a freshly created transport connected to {@code remote}: the socket picks up
             * exactly where the suspended one stopped.
             *
             * @param suspended the suspended association to resume
             * @param remote    the remote transport address to connect to
             * @return the resumed socket, connected if {@code suspended} was captured from a
             *         connected association
             * @throws IOException              if creating or connecting the transport fails
             * @throws NullPointerException     if {@code suspended} or {@code remote} is
             *                                  {@code null}
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpSocket resume(SuspendedAssociation suspended, SocketAddress remote)
                    throws IOException {
                Objects.requireNonNull(suspended, "suspended");
                var socket = build(createTransport(remote));
                socket.resumeFromState(suspended);
                return socket;
            }

            private Transport createTransport(SocketAddress remote) throws IOException {
                Objects.requireNonNull(remote, "remote");
                var socket = transportFactory.get();
                if (socket == null) {
                    throw new IllegalArgumentException("the transport factory returned null");
                }
                if (socket.isClosed()) {
                    throw new IllegalArgumentException("the transport factory returned a closed socket");
                }
                try {
                    socket.connect(remote);
                } catch (Exception exception) {
                    socket.close();
                    throw exception;
                }
                return new DatagramSocketTransport(socket);
            }
        }
    }

    /**
     * Returns a handle for one outgoing stream, owning every per-stream operation: sending,
     * resetting, prioritization and buffer inspection. Handles are cheap, stateless views;
     * selecting the same stream twice returns equivalent handles.
     *
     * @param streamId the stream to select
     * @return the stream handle
     * @throws NullPointerException if {@code streamId} is {@code null}
     */
    public Stream selectStream(StreamId streamId) {
        Objects.requireNonNull(streamId, "streamId");
        return new StreamHandle(streamId);
    }

    /**
     * The blocking refinement of {@link SctpStream} returned by
     * {@link SctpSocket#selectStream(StreamId)}: every send operation blocks while the socket's
     * send buffer is full, resuming as the peer acknowledges data (backpressure), and
     * {@link #reset()} blocks for the full RE-CONFIG round-trip. Its
     * {@linkplain #prepareSend(PayloadProtocolId) send requests} are
     * {@link SctpSocket.SendRequest}s, which add the streaming and tracked terminals that need a
     * thread to block.
     *
     * <p>Like its socket, this handle is safe to share and use from any number of threads;
     * blocking operations of different threads proceed independently, serialized only by the
     * socket's internal lock. Blocked calls throw {@link AssociationAbortedException} if the
     * association dies while they wait.
     */
    public interface Stream extends SctpStream {
        /**
         * {@inheritDoc}
         *
         * <p>The returned request carries the socket's blocking terminals, including the
         * streaming and tracked sends.
         */
        @Override
        SctpSocket.SendRequest prepareSend(PayloadProtocolId payloadProtocol);

        @Override
        Stream setPriority(int priority);

        /**
         * Sets the threshold at or below which this stream's {@linkplain #bufferedAmount()
         * buffered amount} is considered low: whenever the buffered amount falls from above the
         * threshold to at or below it, the builder's
         * {@linkplain Builder#onBufferedAmountLow(Consumer) buffered-amount-low handler} is
         * invoked once. Raising the threshold to or above a buffered amount that was above the
         * old threshold counts as such a fall. The initial value is the
         * {@linkplain Builder#defaultStreamBufferedAmountLowThreshold(int) default stream
         * threshold}.
         *
         * @param bytes the threshold, in bytes, not negative
         * @return this stream, for chaining
         * @throws IllegalArgumentException if {@code bytes} is negative
         */
        Stream setBufferedAmountLowThreshold(int bytes);

        /**
         * Returns the threshold at or below which this stream's buffered amount is considered
         * low.
         *
         * @return the threshold, in bytes
         * @see #setBufferedAmountLowThreshold(int)
         */
        int bufferedAmountLowThreshold();

        /**
         * Blocks until this stream's {@linkplain #bufferedAmount() buffered amount} is at or
         * below {@code bytes}, or {@code timeout} elapses. The wait is woken by the socket's own
         * progress (acknowledgements, expirations, resets), never by polling.
         *
         * @param bytes   the buffered amount to wait for, in bytes, not negative
         * @param timeout how long to wait at most
         * @return {@code true} if the buffered amount is at or below {@code bytes},
         *         {@code false} if {@code timeout} elapsed first
         * @throws AssociationAbortedException if the association is dead or dies while waiting
         * @throws InterruptedException        if the calling thread is interrupted while waiting
         * @throws NullPointerException        if {@code timeout} is {@code null}
         * @throws IllegalArgumentException    if {@code bytes} or {@code timeout} is negative
         */
        boolean awaitBufferedAmount(int bytes, Duration timeout)
                throws AssociationAbortedException, InterruptedException;
    }

    /**
     * The blocking refinement of {@link SctpStream.SendRequest} produced by
     * {@link Stream#prepareSend(PayloadProtocolId)}: the {@link #send(ByteBuffer)} terminal
     * blocks while the socket's send buffer is full, and the additional terminals (streaming
     * from an {@link InputStream}, streaming through an {@link OutputStream} and tracked sends)
     * tie the calling thread to the message for even longer, which is why they exist only on the
     * blocking socket. The one exception is {@link #trySend(ByteBuffer)}, the best-effort
     * terminal that drops the message instead of blocking when the send buffer is full.
     */
    public interface SendRequest extends SctpStream.SendRequest {
        @Override
        SendRequest ordered(boolean ordered);

        @Override
        SendRequest lifetime(Duration lifetime);

        @Override
        SendRequest maxRetransmissions(int maxRetransmissions);

        /**
         * Attempts to send the message with the configured attributes exactly once, dropping it
         * instead of blocking when the send buffer is full: a {@code false} return means the
         * buffer had no space and the message was not enqueued, and the call never waits for the
         * peer to acknowledge data. This is the terminal for real-time and best-effort producers
         * (media senders, telemetry) whose producing thread must never stall on a congested
         * association; {@link #send(ByteBuffer)} is the counterpart that blocks until buffer
         * space frees.
         *
         * <p>Only the full send buffer is reported as a {@code false} return
         * ({@link SendException.ResourceExhaustion} is never thrown); every genuinely erroneous
         * condition throws exactly as {@link #send(ByteBuffer)} does.
         *
         * @param payload the payload; the remaining bytes are handed over to the socket when the
         *                message is accepted and must not be modified afterwards
         * @return true if the message was accepted into the send buffer, false if it was dropped
         *         because the buffer had no space
         * @throws SendException               if the message fails validation: the payload is
         *                                     empty ({@link SendException.EmptyPayload}) or
         *                                     exceeds the configured maximum message size
         *                                     ({@link SendException.MessageTooLarge}), or the
         *                                     socket is shutting down
         *                                     ({@link SendException.ShuttingDown})
         * @throws AssociationAbortedException if the association is dead
         */
        boolean trySend(ByteBuffer payload) throws SendException, AssociationAbortedException;

        /**
         * Sends the message with the configured attributes, waiting at most {@code timeout} for
         * room in the send buffer: the bounded counterpart of {@link #send(ByteBuffer)}, which
         * waits as long as it takes, and of {@link #trySend(ByteBuffer)}, which never waits. The
         * wait is woken by the socket's own progress (the peer's acknowledgements), never by
         * polling. A zero timeout behaves as {@link #trySend(ByteBuffer)}.
         *
         * @param payload the payload; the remaining bytes are handed over to the socket when the
         *                message is accepted and must not be modified afterwards
         * @param timeout how long to wait for room at most
         * @return true if the message was accepted into the send buffer, false if the buffer had
         *         no room for it within {@code timeout}
         * @throws SendException               if the message fails validation, as
         *                                     {@link #trySend(ByteBuffer)} reports it
         * @throws AssociationAbortedException if the association is dead or dies while waiting
         * @throws InterruptedException        if the calling thread is interrupted while waiting
         * @throws NullPointerException        if {@code payload} or {@code timeout} is
         *                                     {@code null}
         * @throws IllegalArgumentException    if {@code timeout} is negative
         */
        boolean trySend(ByteBuffer payload, Duration timeout)
                throws SendException, AssociationAbortedException, InterruptedException;

        /**
         * Sends one message whose payload is streamed from {@code payload} until end of stream,
         * without ever holding the whole payload in memory: the calling thread pumps
         * fragment-sized reads into the socket, pacing itself on the socket's send buffer, so
         * memory usage stays bounded by the congestion window while the peer receives a single
         * message whose size is only bounded by its receive buffer and this socket's configured
         * maximum message size.
         *
         * <p>Streaming sends require an established association whose peer supports the RFC 3758
         * Partial Reliability Extension: if {@code payload} fails mid-stream, the partially sent
         * message is abandoned through that machinery (the peer skips it) and the
         * {@link IOException} is rethrown; the association remains fully usable.
         *
         * <p>While a streaming send is producing, fragments of other messages are not
         * transmitted (message fragments must be contiguous on the wire), so a slow
         * {@code payload} can stall other senders on this socket for its duration.
         *
         * @param payload the stream supplying the payload; read fully until end of stream, but
         *                not closed
         * @throws IOException                   if reading {@code payload} fails, or if the
         *                                       message left the send queue before completing
         *                                       (its {@linkplain #lifetime(Duration) lifetime}
         *                                       elapsed, or a stream reset or connection restart
         *                                       purged it); the partially sent message has been
         *                                       abandoned when this is thrown
         * @throws SendException                 if the stream ends with no bytes at all
         *                                       ({@link SendException.EmptyPayload}), the
         *                                       payload exceeds the configured maximum message
         *                                       size ({@link SendException.MessageTooLarge}), or
         *                                       the socket is shutting down
         * @throws UnsupportedOperationException if the peer does not support RFC 3758
         * @throws IllegalStateException         if the association is not established yet
         * @throws AssociationAbortedException   if the association dies mid-stream
         * @throws InterruptedException          if the calling thread is interrupted while
         *                                       blocked
         */
        void send(InputStream payload)
                throws IOException, SendException, AssociationAbortedException,
                       InterruptedException;

        /**
         * Sends the message with the configured attributes and blocks until the socket stops
         * tracking it, reporting its final fate: delivery was acknowledged by the peer, the
         * message expired, or expiry could not be ruled out. Unlike {@link #send(ByteBuffer)},
         * which returns when the message is enqueued, this ties the calling thread to the
         * message until the peer's acknowledgements (or the configured
         * {@linkplain #lifetime(Duration) lifetime}/{@linkplain #maxRetransmissions(int)
         * retransmission limits}) decide the outcome.
         *
         * @param payload the payload; the remaining bytes are handed over to the socket and must
         *                not be modified afterwards
         * @return the message's final fate
         * @throws SendException               if the message fails validation: the payload is
         *                                     empty or exceeds the configured maximum message
         *                                     size, or the socket is shutting down
         * @throws AssociationAbortedException if the association dies before the outcome is
         *                                     known
         * @throws InterruptedException        if the calling thread is interrupted while blocked
         */
        SendOutcome sendTracked(ByteBuffer payload)
                throws SendException, AssociationAbortedException, InterruptedException;

        /**
         * Opens one message as an {@link OutputStream}: bytes written to the stream are
         * transmitted as fragments of a single message, and closing the stream marks the end of
         * the message. This is the push-style counterpart of {@link #send(InputStream)} and
         * shares its semantics: memory stays bounded by the congestion window, writes block on
         * the socket's send buffer for backpressure, the peer receives one message on
         * {@code close()}, and a failure abandons the partially sent message through the
         * RFC 3758 machinery.
         *
         * <p>The returned stream is not thread-safe. Failed writes throw {@link IOException}
         * (with the underlying {@code SctpException} as the cause, or as an
         * {@link java.io.InterruptedIOException} when the writer is interrupted); writes and
         * {@code close()} also fail with an {@link IOException} when the message left the send
         * queue before completing (its {@linkplain #lifetime(Duration) lifetime} elapsed, or a
         * stream reset or connection restart purged it). Closing a stream that never wrote a
         * byte fails, as messages cannot be empty. The stream must be closed to send the final
         * fragment; abandoning it without closing leaves the message unfinished until the socket
         * is closed.
         *
         * @return the output stream of a new message
         * @throws SendException                 if the socket is shutting down
         * @throws UnsupportedOperationException if the peer does not support RFC 3758
         * @throws IllegalStateException         if the association is not established yet
         * @throws AssociationAbortedException   if the association is already dead
         */
        OutputStream openStream() throws SendException, AssociationAbortedException;
    }

    /**
     * Resets several outgoing streams (RFC 6525) and blocks until the peer answered for every one
     * of them: as {@link Stream#reset()} on each stream, except that the streams travel in as few
     * RE-CONFIG requests as fit in a packet, one blocked thread waits for all of them, and a
     * denial fails only the streams of the denied request.
     *
     * <p>A reset the peer keeps answering "In progress" after it acknowledged every message sent
     * before the request is failed, since RFC 6525 allows that answer only while such messages are
     * missing; so the call returns once the peer answers, however it answers.
     *
     * @param streams the streams to reset; an empty collection returns at once
     * @return the streams whose reset the peer denied or failed, in the order given; empty when
     *         every reset was performed
     * @throws ResetStreamsException       if the socket is not connected
     *                                     ({@link ResetStreamsException.NotConnected}) or the peer
     *                                     does not support stream resetting
     *                                     ({@link ResetStreamsException.NotSupported})
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     * @throws NullPointerException        if {@code streams} or one of its elements is
     *                                     {@code null}
     * @see <a href="https://www.rfc-editor.org/rfc/rfc6525.html">RFC 6525: Stream Control
     *      Transmission Protocol (SCTP) Stream Reconfiguration</a>
     */
    public Set<StreamId> resetStreams(Collection<StreamId> streams)
            throws ResetStreamsException, AssociationAbortedException, InterruptedException {
        var unique = new LinkedHashSet<StreamId>(Math.max(16, streams.size() * 2));
        for (var stream : streams) {
            unique.add(Objects.requireNonNull(stream, "streams cannot contain null"));
        }
        if (unique.isEmpty()) {
            return Set.of();
        }
        return resetStreamsBlocking(unique);
    }

    /**
     * Receives the next message, blocking until one arrives.
     *
     * <p>The returned message's payload is a read-only buffer the socket never modifies or
     * reuses, so it may be kept without a copy.
     *
     * @return the next received message
     * @throws AssociationAbortedException if the association is dead or dies while waiting
     * @throws InterruptedException        if the calling thread is interrupted while waiting
     */
    public Message receive() throws AssociationAbortedException, InterruptedException {
        lock.lock();
        try {
            while (true) {
                var message = engine.nextMessage();
                if (message.isPresent()) {
                    onMessageRetrievedLocked();
                    return lentMessage(message.get());
                }
                throwIfDeadLocked();
                messageReady.await();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Receives the next message, blocking until one arrives or the timeout elapses.
     *
     * <p>The returned message's payload follows the same contract as {@link #receive()}.
     *
     * @param timeout how long to wait for a message
     * @return the next received message, or {@code null} if none arrived within {@code timeout}
     * @throws AssociationAbortedException if the association is dead or dies while waiting
     * @throws InterruptedException        if the calling thread is interrupted while waiting
     * @throws NullPointerException        if {@code timeout} is {@code null}
     * @throws IllegalArgumentException    if {@code timeout} is negative
     */
    public Message receive(Duration timeout)
            throws AssociationAbortedException, InterruptedException {
        var remainingNanos = saturatedNanos(timeout);
        lock.lock();
        try {
            while (true) {
                var message = engine.nextMessage();
                if (message.isPresent()) {
                    onMessageRetrievedLocked();
                    return lentMessage(message.get());
                }
                throwIfDeadLocked();
                if (remainingNanos <= 0) {
                    return null;
                }
                remainingNanos = messageReady.awaitNanos(remainingNanos);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Sends messages, possibly on different streams, with default attributes (ordered, fully
     * reliable). Equivalent to {@link #send(SequencedCollection)}; build the messages with
     * {@link SctpStream#message(PayloadProtocolId, ByteBuffer)}.
     *
     * @param messages the messages to send, in order
     * @throws BatchSendException          if one or more messages failed validation; the others
     *                                     were enqueued
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     * @throws NullPointerException        if {@code messages} or any element is {@code null}
     */
    public void send(Message... messages)
            throws BatchSendException, AssociationAbortedException, InterruptedException {
        send(List.of(messages));
    }

    /**
     * Sends messages, possibly on different streams, with default attributes (ordered, fully
     * reliable). Messages are enqueued in iteration order and may share packets; the call blocks
     * whenever the send buffer is full and resumes as the peer acknowledges data (backpressure).
     *
     * <p>Validation failures do not stop the batch: every message is attempted, and the failures
     * are collected into the thrown {@link BatchSendException} with their batch indices;
     * messages not listed there were enqueued.
     *
     * @param messages the messages to send, in order
     * @throws BatchSendException          if one or more messages failed validation
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     * @throws NullPointerException        if {@code messages} or any element is {@code null}
     */
    public void send(SequencedCollection<Message> messages)
            throws BatchSendException, AssociationAbortedException, InterruptedException {
        Objects.requireNonNull(messages, "messages");
        var failures = new ArrayList<BatchSendException.Failure>();
        var callbacks = new ArrayList<Runnable>();
        lock.lock();
        try {
            var index = 0;
            for (var message : messages) {
                Objects.requireNonNull(message, "message");
                try {
                    enqueueBlockingLocked(message, SendOptions.defaults(), callbacks);
                } catch (SendException exception) {
                    failures.add(new BatchSendException.Failure(index, message, exception));
                }
                index++;
            }
        } finally {
            lock.unlock();
        }
        runCallbacks(callbacks);
        if (!failures.isEmpty()) {
            throw new BatchSendException(failures);
        }
    }

    /**
     * Waits until the association is quiescent (all sent data acknowledged, nothing buffered in
     * either direction, no stream reset in flight and every received message retrieved), then
     * captures its state and retires this socket silently: nothing is sent on the wire, the
     * socket transitions to {@link SocketState#CLOSED}, its transport is closed, and a later
     * {@link #close()} is an idempotent no-op. The peer keeps the association alive and never
     * notices; the captured state resumes it (typically in another process) through the
     * builders' {@code resume(...)} terminals.
     *
     * <p>On timeout, the highest-priority blocking condition is thrown as the matching sealed
     * {@link SuspendException} subtype, checked in the fixed order
     * {@link SuspendException.NotConnected NotConnected},
     * {@link SuspendException.SendQueueNotEmpty SendQueueNotEmpty},
     * {@link SuspendException.DataInFlight DataInFlight},
     * {@link SuspendException.ReceiveIncomplete ReceiveIncomplete},
     * {@link SuspendException.StreamResetPending StreamResetPending}; the message lists every
     * precise reason. A failed suspend is non-destructive: the socket keeps working.
     *
     * @param timeout how long to wait for quiescence
     * @return the captured association state
     * @throws SuspendException            if the association is not quiescent when the timeout
     *                                     elapses
     * @throws AssociationAbortedException if the association is dead or dies while waiting
     * @throws InterruptedException        if the calling thread is interrupted while waiting
     * @throws NullPointerException        if {@code timeout} is {@code null}
     * @throws IllegalArgumentException    if {@code timeout} is negative
     */
    public SuspendedAssociation suspend(Duration timeout)
            throws SuspendException, AssociationAbortedException, InterruptedException {
        var remainingNanos = saturatedNanos(timeout);
        SuspendedAssociation state;
        var callbacks = new ArrayList<Runnable>();
        lock.lock();
        try {
            while (true) {
                throwIfDeadLocked();
                advanceEngineClockLocked();
                if (engine.messagesReadyCount() == 0 && engine.handoverReadiness().isReady()) {
                    state = engine.handoverStateAndClose();
                    terminated = true;
                    dispatchLocked(callbacks);
                    closed = true;
                    signalEveryoneLocked();
                    break;
                }
                if (remainingNanos <= 0) {
                    // Blocking categories are thrown in the documented fixed order, with the
                    // socket-level receive-incomplete condition slotted into its category
                    throw Socket.suspendException(
                            engine.handoverReadiness(),
                            engine.messagesReadyCount() > 0
                                    ? "received messages have not been retrieved with receive()"
                                    : null);
                }
                suspendWaiters++;
                try {
                    remainingNanos = changed.awaitNanos(remainingNanos);
                } finally {
                    suspendWaiters--;
                }
            }
        } finally {
            lock.unlock();
        }
        runCallbacks(callbacks);
        flushWrites();
        closeTransportQuietly();
        return state;
    }

    /**
     * Shuts the association down gracefully: all queued data is delivered to the peer, the
     * SHUTDOWN handshake completes on both sides, and this socket (including its transport) is
     * closed. Concurrently blocked calls observe the closure as an
     * {@link AssociationAbortedException} whose {@link AssociationAbortedException#isShutdown()}
     * is {@code true}, as calls on the peer's socket do once the handshake completes there.
     *
     * @param timeout how long to wait for the shutdown handshake to complete
     * @throws SocketTimeoutException      if the shutdown does not complete within
     *                                     {@code timeout}; the socket keeps shutting down in the
     *                                     background
     * @throws AssociationAbortedException if the association is dead or dies during the shutdown
     * @throws InterruptedException        if the calling thread is interrupted while waiting
     * @throws NullPointerException        if {@code timeout} is {@code null}
     * @throws IllegalArgumentException    if {@code timeout} is negative
     */
    public void shutdown(Duration timeout)
            throws SocketTimeoutException, AssociationAbortedException, InterruptedException {
        var remainingNanos = saturatedNanos(timeout);
        var callbacks = new ArrayList<Runnable>();
        lock.lock();
        try {
            if (closed) {
                return;
            }
            throwIfDeadLocked();
            advanceEngineClockLocked();
            engine.shutdown();
            dispatchLocked(callbacks);
            while (!closed) {
                throwIfDeadLocked();
                if (remainingNanos <= 0) {
                    throw new SocketTimeoutException("SCTP shutdown did not complete within " + timeout);
                }
                remainingNanos = changed.awaitNanos(remainingNanos);
            }
            terminated = true;
            signalEveryoneLocked();
        } finally {
            lock.unlock();
        }
        runCallbacks(callbacks);
        flushWrites();
        closeTransportQuietly();
    }

    /**
     * Closes the socket abortively: an ABORT is sent if an association exists, the transport is
     * closed and the internal threads stop. Concurrently blocked calls observe the closure as an
     * {@link AssociationAbortedException}. Idempotent, and a no-op after a successful
     * {@link #suspend(Duration)}; never throws.
     */
    @Override
    public void close() {
        var callbacks = new ArrayList<Runnable>();
        lock.lock();
        try {
            if (terminated) {
                return;
            }
            terminated = true;
            if (deathKind == null) {
                advanceEngineClockLocked();
                engine.close();
                dispatchLocked(callbacks);
            }
            closed = true;
            signalEveryoneLocked();
        } finally {
            lock.unlock();
        }
        runCallbacks(callbacks);
        flushWrites(); // the ABORT, if one was generated, goes out before the transport closes
        closeTransportQuietly();
    }

    /**
     * Returns the association state: closed, connecting, connected or shutting down.
     *
     * @return the association state
     */
    public SocketState state() {
        lock.lock();
        try {
            return engine.state();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the latest telemetry snapshot, or an empty optional if the socket is not fully
     * connected. The facts fixed at connection establishment are reported separately by
     * {@link #capabilities()}.
     *
     * @return the latest metrics
     */
    public Optional<Metrics> metrics() {
        lock.lock();
        try {
            return engine.metrics();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the {@linkplain NegotiatedCapabilities capabilities negotiated with the peer}
     * during connection establishment, or an empty optional until the association is established.
     * Once reported, the value never changes for the lifetime of the association; the evolving
     * counters and gauges are reported by {@link #metrics()}.
     *
     * @return the negotiated capabilities
     */
    public Optional<NegotiatedCapabilities> capabilities() {
        lock.lock();
        try {
            return engine.capabilities();
        } finally {
            lock.unlock();
        }
    }

    /**
     * The {@link Stream} implementation: a stateless view over the socket for one stream.
     */
    private final class StreamHandle implements Stream {
        private final StreamId streamId;

        private StreamHandle(StreamId streamId) {
            this.streamId = streamId;
        }

        @Override
        public StreamId id() {
            return streamId;
        }

        @Override
        public void send(PayloadProtocolId payloadProtocol, ByteBuffer payload)
                throws SendException, AssociationAbortedException, InterruptedException {
            prepareSend(payloadProtocol).send(payload);
        }

        @Override
        public SctpSocket.SendRequest prepareSend(PayloadProtocolId payloadProtocol) {
            Objects.requireNonNull(payloadProtocol, "payloadProtocol");
            return new SendRequestHandle(streamId, payloadProtocol);
        }

        @Override
        public Message message(PayloadProtocolId payloadProtocol, ByteBuffer payload) {
            return new Message(streamId, payloadProtocol, payload);
        }

        @Override
        public void reset()
                throws ResetStreamsException, AssociationAbortedException, InterruptedException {
            var single = new LinkedHashSet<StreamId>();
            single.add(streamId);
            if (!resetStreamsBlocking(single).isEmpty()) {
                throw new ResetStreamsException.Failed();
            }
        }

        @Override
        public Stream setPriority(int priority) {
            lock.lock();
            try {
                engine.setStreamPriority(streamId, priority);
            } finally {
                lock.unlock();
            }
            return this;
        }

        @Override
        public int priority() {
            lock.lock();
            try {
                return engine.streamPriority(streamId);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public int bufferedAmount() {
            lock.lock();
            try {
                return engine.bufferedAmount(streamId);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Stream setBufferedAmountLowThreshold(int bytes) {
            if (bytes < 0) {
                throw new IllegalArgumentException("bytes must not be negative: " + bytes);
            }
            var callbacks = new ArrayList<Runnable>();
            lock.lock();
            try {
                engine.setBufferedAmountLowThreshold(streamId, bytes);
                dispatchLocked(callbacks);
            } finally {
                lock.unlock();
            }
            runCallbacks(callbacks);
            return this;
        }

        @Override
        public int bufferedAmountLowThreshold() {
            lock.lock();
            try {
                return engine.bufferedAmountLowThreshold(streamId);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public boolean awaitBufferedAmount(int bytes, Duration timeout)
                throws AssociationAbortedException, InterruptedException {
            if (bytes < 0) {
                throw new IllegalArgumentException("bytes must not be negative: " + bytes);
            }
            var remainingNanos = saturatedNanos(timeout);
            lock.lock();
            try {
                while (true) {
                    if (engine.bufferedAmount(streamId) <= bytes) {
                        return true;
                    }
                    throwIfDeadLocked();
                    if (remainingNanos <= 0) {
                        return false;
                    }
                    remainingNanos = changed.awaitNanos(remainingNanos);
                }
            } finally {
                lock.unlock();
            }
        }

        @Override
        public String toString() {
            return "SctpStream[" + streamId.value() + "]";
        }
    }

    /**
     * The {@link SendRequest} implementation.
     */
    private final class SendRequestHandle implements SendRequest {
        private final StreamId streamId;
        private final PayloadProtocolId payloadProtocol;
        private boolean ordered = true;
        private Duration lifetime;
        private int maxRetransmissions = -1;

        private SendRequestHandle(StreamId streamId, PayloadProtocolId payloadProtocol) {
            this.streamId = streamId;
            this.payloadProtocol = payloadProtocol;
        }

        @Override
        public SendRequest ordered(boolean ordered) {
            this.ordered = ordered;
            return this;
        }

        @Override
        public SendRequest lifetime(Duration lifetime) {
            Objects.requireNonNull(lifetime, "lifetime");
            if (lifetime.isNegative()) {
                throw new IllegalArgumentException("lifetime must not be negative: " + lifetime);
            }
            this.lifetime = lifetime;
            return this;
        }

        @Override
        public SendRequest maxRetransmissions(int maxRetransmissions) {
            if (maxRetransmissions < 0 || maxRetransmissions > 0xFFFF) {
                throw new IllegalArgumentException(
                        "maxRetransmissions must be an unsigned 16-bit integer: " + maxRetransmissions);
            }
            this.maxRetransmissions = maxRetransmissions;
            return this;
        }

        private SendOptions.Builder engineOptions() {
            var builder = SendOptions.builder().unordered(!ordered);
            if (lifetime != null) {
                builder.lifetime(lifetime);
            }
            if (maxRetransmissions >= 0) {
                builder.maxRetransmissions(maxRetransmissions);
            }
            return builder;
        }

        @Override
        public void send(ByteBuffer payload)
                throws SendException, AssociationAbortedException, InterruptedException {
            Objects.requireNonNull(payload, "payload");
            var message = new Message(streamId, payloadProtocol, payload);
            var callbacks = new ArrayList<Runnable>();
            lock.lock();
            try {
                enqueueBlockingLocked(message, engineOptions().build(), callbacks);
            } finally {
                lock.unlock();
            }
            runCallbacks(callbacks);
        }

        @Override
        public boolean trySend(ByteBuffer payload)
                throws SendException, AssociationAbortedException {
            Objects.requireNonNull(payload, "payload");
            var message = new Message(streamId, payloadProtocol, payload);
            var callbacks = new ArrayList<Runnable>();
            boolean accepted;
            lock.lock();
            try {
                accepted = enqueueOnceLocked(message, engineOptions().build(), callbacks);
            } finally {
                lock.unlock();
            }
            runCallbacks(callbacks);
            return accepted;
        }

        @Override
        public boolean trySend(ByteBuffer payload, Duration timeout)
                throws SendException, AssociationAbortedException, InterruptedException {
            Objects.requireNonNull(payload, "payload");
            var remainingNanos = saturatedNanos(timeout);
            var message = new Message(streamId, payloadProtocol, payload);
            var options = engineOptions().build();
            var callbacks = new ArrayList<Runnable>();
            try {
                lock.lock();
                try {
                    while (true) {
                        if (enqueueOnceLocked(message, options, callbacks)) {
                            return true;
                        }
                        if (remainingNanos <= 0) {
                            return false;
                        }
                        remainingNanos = changed.awaitNanos(remainingNanos);
                    }
                } finally {
                    lock.unlock();
                }
            } finally {
                runCallbacks(callbacks);
            }
        }

        @Override
        public void send(InputStream payload)
                throws IOException, SendException, AssociationAbortedException,
                       InterruptedException {
            Objects.requireNonNull(payload, "payload");
            sendStreamingBlocking(streamId, payloadProtocol, engineOptions().build(), payload);
        }

        @Override
        public SendOutcome sendTracked(ByteBuffer payload)
                throws SendException, AssociationAbortedException, InterruptedException {
            Objects.requireNonNull(payload, "payload");
            return sendTrackedBlocking(
                    new Message(streamId, payloadProtocol, payload), this::engineOptions);
        }

        @Override
        public OutputStream openStream() throws SendException, AssociationAbortedException {
            return new MessageOutputStream(
                    startStreaming(streamId, payloadProtocol, engineOptions().build()));
        }
    }

    /**
     * Enqueues one message, blocking while the send buffer is full. Must be called with the lock
     * held; dispatches generated events.
     *
     * @param message   the message to enqueue
     * @param options   the engine send options
     * @param callbacks collects the user callbacks to run once the lock is released
     * @throws SendException               if the message fails validation
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     */
    private void enqueueBlockingLocked(Message message, SendOptions options,
                                       List<Runnable> callbacks)
            throws SendException, AssociationAbortedException, InterruptedException {
        while (true) {
            throwIfDeadLocked();
            if (hasSendCapacityLocked(message.streamId())) {
                advanceEngineClockLocked();
                try {
                    engine.send(message, options);
                } catch (SendException.ResourceExhaustion _) {
                    // Raced with data produced by our own enqueues in this batch: wait for space
                    dispatchLocked(callbacks);
                    changed.await();
                    continue;
                }
                dispatchLocked(callbacks);
                return;
            }
            changed.await();
        }
    }

    /**
     * Attempts to enqueue one message without ever waiting: a full send buffer is reported as a
     * {@code false} return instead of the wait that
     * {@link #enqueueBlockingLocked(Message, SendOptions, List)} performs. Must be called with
     * the lock held; dispatches generated events.
     *
     * @param message   the message to enqueue
     * @param options   the engine send options
     * @param callbacks collects the user callbacks to run once the lock is released
     * @return true if the message was accepted into the send buffer, false if the buffer had no
     *         space
     * @throws SendException               if the message fails validation for a reason other
     *                                     than a full send buffer
     * @throws AssociationAbortedException if the association is dead
     */
    private boolean enqueueOnceLocked(Message message, SendOptions options,
                                      List<Runnable> callbacks)
            throws SendException, AssociationAbortedException {
        throwIfDeadLocked();
        if (!hasSendCapacityLocked(message.streamId())) {
            return false;
        }
        advanceEngineClockLocked();
        try {
            engine.send(message, options);
        } catch (SendException.ResourceExhaustion _) {
            // Raced with data produced by a concurrent enqueue: a full buffer either way
            dispatchLocked(callbacks);
            return false;
        }
        dispatchLocked(callbacks);
        return true;
    }

    /**
     * Returns whether the engine would accept one more message on the given stream, mirroring
     * the resource-exhaustion checks of the engine's send validation. Used to block <em>before</em>
     * submitting, so rejected attempts do not spam error events.
     *
     * @param streamId the stream the message would be sent on
     * @return true if the engine has capacity for one more message
     */
    private boolean hasSendCapacityLocked(StreamId streamId) {
        var options = engine.options();
        return engine.totalBufferedAmount() < options.maxSendBufferSize()
                && engine.bufferedAmount(streamId) < options.perStreamSendQueueLimit();
    }

    /**
     * Sends one message and blocks until its lifecycle ends, mapping the observed lifecycle
     * events to a {@link SendOutcome}. The lifecycle id used for correlation is internal and
     * fresh for every attempt.
     *
     * @param message        the message to send
     * @param optionsFactory supplies the engine options builder of the request (re-read per
     *                       attempt, as retries need a fresh lifecycle id)
     * @return the message's final fate
     * @throws SendException               if the message fails validation
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     */
    private SendOutcome sendTrackedBlocking(Message message,
                                            Supplier<SendOptions.Builder> optionsFactory)
            throws SendException, AssociationAbortedException, InterruptedException {
        var callbacks = new ArrayList<Runnable>();
        try {
            lock.lock();
            try {
                while (true) {
                    throwIfDeadLocked();
                    if (!hasSendCapacityLocked(message.streamId())) {
                        changed.await();
                        continue;
                    }
                    var id = nextLifecycleId++;
                    var tracker = new TrackedSend();
                    trackedSends.put(id, tracker);
                    advanceEngineClockLocked();
                    try {
                        engine.send(message,
                                optionsFactory.get().lifecycleId(LifecycleId.of(id)).build());
                    } catch (SendException.ResourceExhaustion _) {
                        trackedSends.remove(id);
                        dispatchLocked(callbacks);
                        changed.await();
                        continue;
                    } catch (SendException exception) {
                        trackedSends.remove(id);
                        dispatchLocked(callbacks);
                        throw exception;
                    }
                    dispatchLocked(callbacks);
                    while (!tracker.done) {
                        throwIfDeadLocked();
                        changed.await();
                    }
                    if (tracker.delivered) {
                        return SendOutcome.DELIVERED;
                    }
                    if (tracker.expired) {
                        return SendOutcome.EXPIRED;
                    }
                    return SendOutcome.MAYBE_EXPIRED;
                }
            } finally {
                lock.unlock();
            }
        } finally {
            runCallbacks(callbacks);
        }
    }

    /**
     * Resets outgoing streams and blocks for the RE-CONFIG round-trips, waiting on a condition of
     * its own that only the completion of its last stream, or the end of the association,
     * signals.
     *
     * @param streamIds the streams to reset, not empty; the set becomes the waiter's
     * @return the streams whose reset failed, in the order given
     * @throws ResetStreamsException       if the reset cannot be requested
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     */
    private Set<StreamId> resetStreamsBlocking(LinkedHashSet<StreamId> streamIds)
            throws ResetStreamsException, AssociationAbortedException, InterruptedException {
        var waiter = new ResetWaiter(streamIds, lock.newCondition());
        var callbacks = new ArrayList<Runnable>();
        try {
            lock.lock();
            try {
                throwIfDeadLocked();
                advanceEngineClockLocked();
                engine.resetStreams(waiter.requested);
                resetWaiters.add(waiter);
                dispatchLocked(callbacks);
                while (!waiter.pending.isEmpty()) {
                    throwIfDeadLocked();
                    waiter.done.await();
                }
                if (waiter.failed.isEmpty()) {
                    return Set.of();
                }
                var failed = new LinkedHashSet<StreamId>();
                for (var streamId : waiter.requested) {
                    if (waiter.failed.contains(streamId)) {
                        failed.add(streamId);
                    }
                }
                return failed;
            } finally {
                resetWaiters.remove(waiter);
                lock.unlock();
            }
        } finally {
            runCallbacks(callbacks);
        }
    }

    /**
     * Starts a streaming send.
     *
     * @param streamId        the stream to send on
     * @param payloadProtocol the payload protocol identifier
     * @param options         the engine send options
     * @return the engine's streaming handle
     * @throws SendException               if the socket is shutting down
     * @throws AssociationAbortedException if the association is dead
     */
    private SendQueue.StreamingMessage startStreaming(StreamId streamId,
                                                      PayloadProtocolId payloadProtocol,
                                                      SendOptions options)
            throws SendException, AssociationAbortedException {
        lock.lock();
        try {
            throwIfDeadLocked();
            advanceEngineClockLocked();
            return engine.startStreamingSend(streamId, payloadProtocol, options);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Streams one message from an input stream: reads fragment-sized chunks ahead by one, so the
     * final chunk is always delivered together with the end-of-message marker, and pushes them
     * into the engine gated on send-buffer space.
     *
     * @param streamId        the stream to send on
     * @param payloadProtocol the payload protocol identifier
     * @param options         the engine send options
     * @param payload         the payload source
     * @throws IOException                 if reading {@code payload} fails; the partial message
     *                                     is abandoned first
     * @throws SendException               if validation fails (empty payload, size limit,
     *                                     shutting down)
     * @throws AssociationAbortedException if the association is dead or dies mid-stream
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     */
    private void sendStreamingBlocking(StreamId streamId, PayloadProtocolId payloadProtocol,
                                       SendOptions options, InputStream payload)
            throws IOException, SendException, AssociationAbortedException, InterruptedException {
        var handle = startStreaming(streamId, payloadProtocol, options);
        try {
            var pending = payload.readNBytes(streamingChunkSize);
            while (pending.length == streamingChunkSize) {
                var next = payload.readNBytes(streamingChunkSize);
                if (next.length == 0) {
                    break;
                }
                if (!pushStreamingBlocking(handle, pending)) {
                    throw abandonedMidStream();
                }
                pending = next;
            }
            if (!finishStreamingBlocking(handle, pending)) {
                throw abandonedMidStream();
            }
        } catch (Throwable throwable) {
            abandonStreamingQuietly(handle);
            throw throwable;
        }
    }

    /**
     * Returns the exception reporting that a streaming message silently left the send queue
     * before completing (it expired, or was purged by a stream reset or a connection restart),
     * so the streaming senders never report success for a message the peer will not receive.
     *
     * @return the exception for the streaming sender to throw
     */
    private static IOException abandonedMidStream() {
        return new IOException("the streaming message was abandoned before completion: "
                + "it expired, or was purged by a stream reset or a connection restart");
    }

    /**
     * Pushes one chunk of a streaming message, blocking while the message's
     * pushed-but-unproduced bytes are above the streaming high-water mark (that gate is what
     * bounds the memory of a streaming send).
     *
     * @param handle the engine's streaming handle
     * @param chunk  the bytes to push; handed over to the engine
     * @return true if the chunk was accepted, false if the message is no longer enqueued
     * @throws SendException               if the pushed bytes would exceed the maximum message
     *                                     size (the message is abandoned by the engine first)
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     */
    private boolean pushStreamingBlocking(SendQueue.StreamingMessage handle, byte[] chunk)
            throws SendException, AssociationAbortedException, InterruptedException {
        var callbacks = new ArrayList<Runnable>();
        try {
            lock.lock();
            try {
                while (true) {
                    throwIfDeadLocked();
                    if (!handle.isActive()) {
                        return false;
                    }
                    if (hasStreamingCapacityLocked(handle)) {
                        advanceEngineClockLocked();
                        engine.pushStreamingSend(handle, chunk);
                        dispatchLocked(callbacks);
                        return true;
                    }
                    changed.await();
                }
            } finally {
                lock.unlock();
            }
        } finally {
            runCallbacks(callbacks);
        }
    }

    /**
     * Completes a streaming message with its final chunk, under the same gating as
     * {@link #pushStreamingBlocking(SendQueue.StreamingMessage, byte[])}.
     *
     * @param handle     the engine's streaming handle
     * @param finalChunk the final bytes; may only be empty when nothing was pushed at all, which
     *                   the engine rejects as an empty message
     * @return true if the message was completed, false if it is no longer enqueued
     * @throws SendException               if the message is empty or the final bytes would
     *                                     exceed the maximum message size
     * @throws AssociationAbortedException if the association is dead or dies while blocked
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     */
    private boolean finishStreamingBlocking(SendQueue.StreamingMessage handle, byte[] finalChunk)
            throws SendException, AssociationAbortedException, InterruptedException {
        var callbacks = new ArrayList<Runnable>();
        try {
            lock.lock();
            try {
                while (true) {
                    throwIfDeadLocked();
                    if (!handle.isActive()) {
                        return false;
                    }
                    if (hasStreamingCapacityLocked(handle)) {
                        advanceEngineClockLocked();
                        engine.finishStreamingSend(handle, finalChunk);
                        dispatchLocked(callbacks);
                        return true;
                    }
                    changed.await();
                }
            } finally {
                lock.unlock();
            }
        } finally {
            runCallbacks(callbacks);
        }
    }

    /**
     * Returns whether a streaming send may push one more chunk: the message's own
     * pushed-but-unproduced bytes are under the streaming high-water mark. That gate is what
     * bounds the memory of a streaming send, and it deliberately looks at nothing but the
     * message itself: gating on the stream's or the socket's whole buffered amount would
     * deadlock, as bytes enqueued behind the unfinished streaming message (which pins its
     * stream's FIFO, and the round-robin scheduler once mid-production) can only drain after
     * the very pushes the gate would be blocking.
     *
     * @param handle the engine's streaming handle
     * @return true if one more chunk may be pushed
     */
    private boolean hasStreamingCapacityLocked(SendQueue.StreamingMessage handle) {
        return handle.unproducedBytes() < streamingHighWaterMark;
    }

    /**
     * Abandons a streaming message, ignoring the socket's death: used on the failure paths of
     * the streaming senders, where the original failure is the exception that matters.
     *
     * @param handle the engine's streaming handle
     */
    private void abandonStreamingQuietly(SendQueue.StreamingMessage handle) {
        var callbacks = new ArrayList<Runnable>();
        lock.lock();
        try {
            if (deathKind == null && !closed) {
                advanceEngineClockLocked();
                engine.abandonStreamingSend(handle);
                dispatchLocked(callbacks);
            }
        } finally {
            lock.unlock();
        }
        runCallbacks(callbacks);
    }

    /**
     * The {@link OutputStream} returned by {@link SendRequest#openStream()}: buffers
     * up to one fragment and pushes it into the streaming machinery when more bytes arrive, so
     * the buffer is never empty after the first write and {@code close()} always has final bytes
     * to mark the end of the message with.
     */
    private final class MessageOutputStream extends OutputStream {
        private final SendQueue.StreamingMessage handle;
        private final byte[] buffer;
        private int count;
        private boolean failed;
        private boolean streamClosed;

        private MessageOutputStream(SendQueue.StreamingMessage handle) {
            this.handle = handle;
            this.buffer = new byte[streamingChunkSize];
        }

        @Override
        public void write(int value) throws IOException {
            write(new byte[]{(byte) value}, 0, 1);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            ensureOpen();
            while (length > 0) {
                if (count == buffer.length) {
                    pushBuffer();
                }
                var copied = Math.min(length, buffer.length - count);
                System.arraycopy(bytes, offset, buffer, count, copied);
                count += copied;
                offset += copied;
                length -= copied;
            }
        }

        @Override
        public void close() throws IOException {
            if (streamClosed || failed) {
                return;
            }
            streamClosed = true;
            boolean completed;
            try {
                completed = finishStreamingBlocking(handle, Arrays.copyOf(buffer, count));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                abandon();
                throw (IOException) new InterruptedIOException(
                        "interrupted while completing the message").initCause(exception);
            } catch (SendException | AssociationAbortedException exception) {
                abandon();
                throw new IOException("failed to complete the message", exception);
            }
            if (!completed) {
                abandon();
                throw abandonedMidStream();
            }
        }

        private void pushBuffer() throws IOException {
            var chunk = Arrays.copyOf(buffer, count);
            count = 0;
            boolean accepted;
            try {
                accepted = pushStreamingBlocking(handle, chunk);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                abandon();
                throw (IOException) new InterruptedIOException(
                        "interrupted while writing the message").initCause(exception);
            } catch (SendException | AssociationAbortedException exception) {
                abandon();
                throw new IOException("failed to write the message", exception);
            }
            if (!accepted) {
                abandon();
                throw abandonedMidStream();
            }
        }

        private void ensureOpen() throws IOException {
            if (streamClosed || failed) {
                throw new IOException("message stream is closed");
            }
        }

        private void abandon() {
            failed = true;
            abandonStreamingQuietly(handle);
        }
    }

    /**
     * Starts the internal threads, initiates the SCTP handshake and blocks until connected. On
     * failure the socket is closed before the exception propagates.
     *
     * @param timeout how long to wait for the handshake
     * @return this socket, connected
     * @throws IOException                 as {@link SocketTimeoutException} if the handshake
     *                                     does not complete in time
     * @throws AssociationAbortedException if the connection attempt is aborted
     * @throws InterruptedException        if the calling thread is interrupted while waiting
     */
    private SctpSocket connectBlocking(Duration timeout)
            throws IOException, AssociationAbortedException, InterruptedException {
        var remainingNanos = saturatedNanos(timeout);
        try {
            startThreads();
            var callbacks = new ArrayList<Runnable>();
            lock.lock();
            try {
                advanceEngineClockLocked();
                engine.connect();
                dispatchLocked(callbacks);
                while (!connected) {
                    throwIfDeadLocked();
                    if (remainingNanos <= 0) {
                        throw new SocketTimeoutException(
                                "SCTP handshake did not complete within " + timeout);
                    }
                    remainingNanos = changed.awaitNanos(remainingNanos);
                }
            } finally {
                lock.unlock();
            }
            runCallbacks(callbacks);
            return this;
        } catch (Throwable throwable) {
            close();
            throw throwable;
        }
    }

    /**
     * Restores a captured association state into the fresh engine and starts the internal
     * threads.
     *
     * @param state the captured association state
     */
    private void resumeFromState(SuspendedAssociation state) {
        var callbacks = new ArrayList<Runnable>();
        lock.lock();
        try {
            engine.restoreFromState(state);
            dispatchLocked(callbacks);
        } finally {
            lock.unlock();
        }
        runCallbacks(callbacks);
        startThreadsOrClose();
    }

    /**
     * Starts the internal threads, closing the socket (and its transport) if they cannot be
     * created.
     *
     * @throws IllegalStateException if the configured factory returns {@code null}
     */
    private void startThreadsOrClose() {
        try {
            startThreads();
        } catch (RuntimeException | Error failure) {
            close();
            throw failure;
        }
    }

    /**
     * Starts the reader, timer and writer threads, from the configured factory or as virtual
     * threads. All three are created before any is started, so a factory that fails leaves no
     * thread running.
     *
     * @throws IllegalStateException if the configured factory returns {@code null}
     */
    private void startThreads() {
        var reader = newThread("sctp-reader", this::readLoop);
        var timer = newThread("sctp-timer", this::timerLoop);
        var writer = newThread("sctp-writer", this::writeLoop);
        reader.start();
        timer.start();
        writer.start();
    }

    /**
     * Creates one internal thread, unstarted.
     *
     * @param name the name of the default virtual thread
     * @param task the thread's body
     * @return the thread
     * @throws IllegalStateException if the configured factory returns {@code null}
     */
    private Thread newThread(String name, Runnable task) {
        if (hooks.threadFactory() == null) {
            return Thread.ofVirtual().name(name).unstarted(task);
        }
        var thread = hooks.threadFactory().newThread(task);
        if (thread == null) {
            throw new IllegalStateException("the thread factory returned null");
        }
        return thread;
    }

    /**
     * The reader thread: blocks on the transport, feeds packets to the engine and dispatches the
     * generated events. Exits when the transport fails or the socket terminates; a transport
     * failure while the association is alive kills the association.
     */
    private void readLoop() {
        while (true) {
            ByteBuffer packet;
            try {
                packet = transport.read();
            } catch (IOException exception) {
                onTransportFailure("transport read failed: " + exception);
                return;
            }
            if (packet == null) {
                onTransportFailure("transport reached end of stream");
                return;
            }
            if (packet.limit() == 0) {
                // A zero-length datagram is legal on UDP but can never be an SCTP packet: drop
                // it as non-SCTP noise instead of raising a parse error (and a warning log
                // line) per datagram
                continue;
            }
            var callbacks = new ArrayList<Runnable>();
            lock.lock();
            try {
                if (terminated || deathKind != null) {
                    return;
                }
                advanceEngineClockLocked();
                engine.handleInput(packet.array(), packet.limit(), true);
                dispatchLocked(callbacks);
            } finally {
                lock.unlock();
            }
            runCallbacks(callbacks);
        }
    }

    /**
     * The writer thread: waits until packets are queued for the transport and writes them
     * without holding the socket lock, so callers that generate packets and then keep waiting
     * under the lock (a blocked connect, send or shutdown) never depend on their own thread to
     * write, and a transport whose write blocks cannot freeze the socket. Exits when the socket
     * terminates or dies with nothing left to write.
     */
    private void writeLoop() {
        while (true) {
            lock.lock();
            try {
                while (pendingWrites.isEmpty()) {
                    if (terminated || deathKind != null) {
                        return;
                    }
                    writerWake.await();
                }
            } catch (InterruptedException _) {
                return; // Asked to stop
            } finally {
                lock.unlock();
            }
            flushWrites();
        }
    }

    /**
     * The timer thread: sleeps until the engine's next timeout, waking early only when a dispatch
     * moved that timeout earlier, then advances the engine clock and dispatches whatever the
     * expired timers generated. A wake before the timeout only re-reads it, so it neither drives
     * the engine nor wakes anyone.
     */
    private void timerLoop() {
        lock.lock();
        try {
            while (!terminated && deathKind == null) {
                var deadline = engine.pollTimeout().nanos();
                var nowNanos = Math.max(0, System.nanoTime() - epochNanos);
                if (deadline > nowNanos) {
                    timerSleepsUntil = deadline;
                    try {
                        if (deadline == Long.MAX_VALUE) {
                            timerWake.await();
                        } else {
                            timerWake.awaitNanos(deadline - nowNanos);
                        }
                    } finally {
                        timerSleepsUntil = Long.MIN_VALUE;
                    }
                    continue;
                }
                var callbacks = new ArrayList<Runnable>();
                advanceEngineClockLocked();
                dispatchLocked(callbacks);
                if (!callbacks.isEmpty()) {
                    lock.unlock();
                    try {
                        runCallbacks(callbacks);
                    } finally {
                        lock.lock();
                    }
                }
            }
        } catch (InterruptedException _) {
            // Asked to stop
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks the association dead because the transport failed, unless the socket was already
     * terminated (in which case the failure is the expected consequence of closing it).
     *
     * @param reason a description of the failure
     */
    private void onTransportFailure(String reason) {
        var died = false;
        lock.lock();
        try {
            if (!terminated && deathKind == null) {
                deathKind = ErrorKind.NOT_CONNECTED;
                deathReason = reason;
                signalEveryoneLocked();
                died = true;
            }
        } finally {
            lock.unlock();
        }
        if (died) {
            // The socket owns the failed transport: release it right away instead of leaking
            // it until the user gets around to close()
            closeTransportQuietly();
        }
    }

    /**
     * Drains and handles every event generated by the engine (packets to the write queue,
     * everything else to its consumer) and wakes the threads whose predicate the engine
     * interaction may have changed: the callers waiting on the association's state, the writer
     * when packets are queued, a receiver when a message is ready (the engine may have reassembled
     * messages, which stay queued inside it, counted against the advertised receive window, until
     * a {@code receive} call retrieves them), the timer when its next timeout moved earlier, and
     * everyone when the association ended. Must be called with the lock held after any engine
     * interaction.
     *
     * @param callbacks collects the user callbacks to run once the lock is released
     */
    private void dispatchLocked(List<Runnable> callbacks) {
        var ended = false;
        for (var polled = engine.pollEvent(); polled.isPresent(); polled = engine.pollEvent()) {
            switch (polled.get()) {
                case SocketEvent.SendPacket(byte[] packet) -> pendingWrites.addLast(packet);
                case SocketEvent.Connected() -> connected = true;
                case SocketEvent.Closed() -> {
                    // close() and suspend() terminate the socket before driving the engine, so a
                    // Closed event seen while the socket is live ends a SHUTDOWN handshake
                    if (!terminated) {
                        shutDown = true;
                    }
                    closed = true;
                    ended = true;
                }
                case SocketEvent.Aborted(ErrorKind kind, String message) -> {
                    ended = true;
                    if (deathKind == null) {
                        deathKind = kind;
                        deathReason = message;
                        deathCauseCodes = engine.abortCauseCodes();
                        // The association is dead and the socket owns its transport: release
                        // the transport (and with it the parked reader thread) right away
                        // instead of leaking both until the user gets around to close(), once
                        // the ABORT the engine queued with the event is written
                        callbacks.add(() -> {
                            flushWrites();
                            closeTransportQuietly();
                        });
                    }
                }
                case SocketEvent.ConnectionRestarted() -> LOGGER.log(
                        System.Logger.Level.DEBUG, "SCTP connection restarted by the peer");
                case SocketEvent.Error error -> {
                    LOGGER.log(System.Logger.Level.DEBUG, "SCTP error ({0}): {1}",
                            error.kind(), error.message());
                    var handler = hooks.onError();
                    if (handler != null) {
                        callbacks.add(() -> handler.accept(error));
                    }
                }
                case SocketEvent.BufferedAmountLow(StreamId stream) -> {
                    // Send waiters are woken by the unconditional signal below
                    var handler = hooks.onBufferedAmountLow();
                    if (handler != null) {
                        var handle = new StreamHandle(stream);
                        callbacks.add(() -> handler.accept(handle));
                    }
                }
                case SocketEvent.TotalBufferedAmountLow _ -> {
                    var handler = hooks.onTotalBufferedAmountLow();
                    if (handler != null) {
                        callbacks.add(handler);
                    }
                }
                case SocketEvent.StreamsResetPerformed(List<StreamId> streams) ->
                        completeResetWaitersLocked(streams, true);
                case SocketEvent.StreamsResetFailed(List<StreamId> streams) ->
                        completeResetWaitersLocked(streams, false);
                case SocketEvent.IncomingStreamsReset(List<StreamId> streams) -> {
                    var handler = hooks.onIncomingStreamsReset();
                    if (handler != null) {
                        List<SctpStream> handles = streams.stream()
                                .map(id -> (SctpStream) new StreamHandle(id))
                                .toList();
                        callbacks.add(() -> handler.accept(handles));
                    }
                }
                case SocketEvent.Lifecycle lifecycle -> handleLifecycleLocked(lifecycle);
            }
        }
        if (ended) {
            signalEveryoneLocked();
            return;
        }
        changed.signalAll();
        if (!pendingWrites.isEmpty()) {
            writerWake.signal();
        }
        if (engine.messagesReadyCount() > 0) {
            messageReady.signal();
        }
        if (timerSleepsUntil != Long.MIN_VALUE && engine.pollTimeout().nanos() < timerSleepsUntil) {
            timerWake.signal();
        }
    }

    /**
     * Records that a receiver retrieved a message: passes the wake-up on to the next receiver
     * while messages remain, and wakes a {@link #suspend(Duration)} caller, whose quiescence
     * the retrieval may complete. Must be called with the lock held.
     */
    private void onMessageRetrievedLocked() {
        if (engine.messagesReadyCount() > 0) {
            messageReady.signal();
        }
        if (suspendWaiters > 0) {
            changed.signalAll();
        }
    }

    /**
     * Wakes every waiting thread, as when the association or the socket ends. Must be called with
     * the lock held.
     */
    private void signalEveryoneLocked() {
        changed.signalAll();
        for (var waiter : resetWaiters) {
            waiter.done.signal();
        }
        messageReady.signalAll();
        writerWake.signalAll();
        timerWake.signalAll();
    }

    /**
     * Returns a received message honoring the public receive contract: the payload is a
     * read-only view of the engine's buffer, which nothing writes to afterwards, and the message
     * carries the handle of the stream it arrived on.
     *
     * @param message the message produced by the engine
     * @return the message with a read-only payload and its stream handle
     */
    private Message lentMessage(Message message) {
        var payload = message.payload();
        return new Message(
                message.streamId(),
                message.payloadProtocol(),
                payload.isReadOnly() ? payload : payload.asReadOnlyBuffer(),
                new StreamHandle(message.streamId()));
    }

    /**
     * Writes the queued packets to the transport in FIFO order, without holding the socket lock,
     * so a blocking transport write never freezes the socket; concurrent flushers are serialized
     * by {@link #writeLock}, which preserves the queue order. A write failure while the
     * association is alive, whether the transport throws an {@link IOException} or an unchecked
     * exception, kills the association.
     */
    private void flushWrites() {
        writeLock.lock();
        try {
            while (true) {
                byte[] packet;
                lock.lock();
                try {
                    packet = pendingWrites.pollFirst();
                } finally {
                    lock.unlock();
                }
                if (packet == null) {
                    return;
                }
                try {
                    transport.write(packet);
                } catch (IOException | RuntimeException exception) {
                    // An unchecked failure, such as a transport refusing a packet too large for it,
                    // kills the association like an I/O one: letting it end the writer instead
                    // would leave an association that reports itself alive but never sends again
                    lock.lock();
                    try {
                        pendingWrites.clear();
                        if (!terminated && deathKind == null) {
                            deathKind = ErrorKind.NOT_CONNECTED;
                            deathReason = "transport write failed: " + exception;
                        }
                        signalEveryoneLocked();
                    } finally {
                        lock.unlock();
                    }
                    return;
                }
            }
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Records a lifecycle event against its tracked send, if any, completing the tracker on the
     * terminal {@code End} event.
     *
     * @param lifecycle the lifecycle event
     */
    private void handleLifecycleLocked(SocketEvent.Lifecycle lifecycle) {
        var tracker = trackedSends.get(lifecycle.id().value());
        if (tracker == null) {
            return;
        }
        switch (lifecycle) {
            case SocketEvent.Lifecycle.FullySent _ -> {
                // Informational: the outcome is decided by the events below
            }
            case SocketEvent.Lifecycle.Delivered _ -> tracker.delivered = true;
            case SocketEvent.Lifecycle.Expired _ -> tracker.expired = true;
            case SocketEvent.Lifecycle.MaybeExpired _ -> {
                // Recorded implicitly: neither delivered nor expired maps to MAYBE_EXPIRED
            }
            case SocketEvent.Lifecycle.End _ -> {
                tracker.done = true;
                trackedSends.remove(lifecycle.id().value());
            }
        }
    }

    /**
     * Completes every reset waiter whose stream is contained in the event's stream list.
     *
     * @param streams the streams of the reset event
     * @param success whether the reset was performed or failed
     */
    private void completeResetWaitersLocked(List<StreamId> streams, boolean success) {
        if (resetWaiters.isEmpty() || streams.isEmpty()) {
            return;
        }
        // Each waiter walks the smaller of its pending streams and the event's, so neither many
        // single-stream waiters nor one large request costs a product of the two
        Set<StreamId> completedSet = null;
        for (var waiter : resetWaiters) {
            if (waiter.pending.isEmpty()) {
                continue;
            }
            var completed = false;
            if (waiter.pending.size() < streams.size()) {
                if (completedSet == null) {
                    completedSet = new HashSet<>(streams);
                }
                var iterator = waiter.pending.iterator();
                while (iterator.hasNext()) {
                    var streamId = iterator.next();
                    if (completedSet.contains(streamId)) {
                        iterator.remove();
                        completed = true;
                        if (!success) {
                            waiter.failed.add(streamId);
                        }
                    }
                }
            } else {
                for (var streamId : streams) {
                    if (waiter.pending.remove(streamId)) {
                        completed = true;
                        if (!success) {
                            waiter.failed.add(streamId);
                        }
                    }
                }
            }
            if (completed && waiter.pending.isEmpty()) {
                waiter.done.signal();
            }
        }
    }

    /**
     * Runs the user callbacks collected during a dispatch. Must be called without holding the
     * lock; callback failures are logged, never propagated.
     *
     * @param callbacks the callbacks to run
     */
    private static void runCallbacks(List<Runnable> callbacks) {
        for (var callback : callbacks) {
            try {
                callback.run();
            } catch (Throwable throwable) {
                LOGGER.log(System.Logger.Level.WARNING,
                        "an SCTP socket handler failed", throwable);
            }
        }
    }

    /**
     * Throws if the association is dead: aborted, failed, closed or shut down.
     *
     * @throws AssociationAbortedException always, when the association is dead; it reports
     *                                     {@linkplain AssociationAbortedException#isShutdown() a
     *                                     shutdown} when the SHUTDOWN procedure ended it
     */
    private void throwIfDeadLocked() throws AssociationAbortedException {
        if (deathKind != null) {
            throw new AssociationAbortedException(deathKind, deathReason, deathCauseCodes);
        }
        if (closed || terminated) {
            throw shutDown
                    ? new AssociationAbortedException(ErrorKind.NOT_CONNECTED,
                    "the association was shut down", List.of(), true)
                    : new AssociationAbortedException(ErrorKind.NOT_CONNECTED, "socket is closed");
        }
    }

    /**
     * Advances the engine's virtual clock to the current instant on the socket's nanoTime-based
     * timeline, firing any due timers. Must be called with the lock held before other engine
     * interactions.
     */
    private void advanceEngineClockLocked() {
        engine.advanceTime(new SocketTime(Math.max(0, System.nanoTime() - epochNanos)));
    }

    /**
     * Closes the transport, swallowing errors: used on the teardown paths where the socket is
     * already closing.
     */
    private void closeTransportQuietly() {
        try {
            transport.close();
        } catch (IOException exception) {
            LOGGER.log(System.Logger.Level.DEBUG, "failed to close the SCTP transport", exception);
        }
    }

    /**
     * Validates a timeout and converts it to nanoseconds, saturating at {@link Long#MAX_VALUE}.
     *
     * @param timeout the timeout to convert
     * @return the timeout in nanoseconds
     */
    private static long saturatedNanos(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative: " + timeout);
        }
        try {
            return timeout.toNanos();
        } catch (ArithmeticException _) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * The optional collaborators a builder hands to its socket.
     *
     * @param threadFactory            the factory of the internal threads, or {@code null} for
     *                                 named virtual threads
     * @param onIncomingStreamsReset   the handler of peer stream resets, or {@code null}
     * @param onBufferedAmountLow      the handler of per-stream buffered-amount-low crossings, or
     *                                 {@code null}
     * @param onTotalBufferedAmountLow the handler of total buffered-amount-low crossings, or
     *                                 {@code null}
     * @param onError                  the handler of non-fatal errors, or {@code null}
     */
    private record Hooks(ThreadFactory threadFactory,
                         Consumer<List<SctpStream>> onIncomingStreamsReset,
                         Consumer<SctpStream> onBufferedAmountLow,
                         Runnable onTotalBufferedAmountLow,
                         Consumer<SocketEvent.Error> onError) {
    }

    /**
     * The lifecycle observations of one tracked send; guarded by the socket lock.
     */
    private static final class TrackedSend {
        boolean delivered;
        boolean expired;
        boolean done;
    }

    /**
     * A blocked stream reset call; guarded by the socket lock.
     */
    private static final class ResetWaiter {
        /**
         * The streams the call asked to reset, in the order given.
         */
        final List<StreamId> requested;

        /**
         * The streams still waiting for the peer's answer; the call returns once it is empty.
         */
        final Set<StreamId> pending;

        /**
         * The streams whose reset the peer denied or failed.
         */
        final Set<StreamId> failed;

        /**
         * Signalled when {@link #pending} empties or the association ends.
         */
        final Condition done;

        ResetWaiter(LinkedHashSet<StreamId> streams, Condition done) {
            this.requested = List.copyOf(streams);
            this.pending = streams;
            this.failed = new HashSet<>();
            this.done = done;
        }
    }

    /**
     * The internal transport abstraction: a datagram pipe moving whole packets.
     */
    private interface Transport {
        /**
         * Reads one datagram, blocking until one arrives.
         *
         * @return the datagram, as a heap buffer whose bytes from index zero of its backing array
         *         up to its limit are the datagram, or {@code null} on an orderly end of stream
         * @throws IOException if the transport fails or is closed
         */
        ByteBuffer read() throws IOException;

        /**
         * Writes one datagram.
         *
         * @param packet the datagram's bytes
         * @throws IOException if the transport fails or is closed
         */
        void write(byte[] packet) throws IOException;

        /**
         * Closes the transport, unblocking a concurrently blocked {@link #read()}.
         *
         * @throws IOException if closing fails
         */
        void close() throws IOException;
    }

    /**
     * The transport over a connected {@link DatagramSocket}.
     */
    private static final class DatagramSocketTransport implements Transport {
        private final DatagramSocket socket;
        private final byte[] receiveBuffer;

        private DatagramSocketTransport(DatagramSocket socket) {
            this.socket = socket;
            this.receiveBuffer = new byte[MAX_DATAGRAM_SIZE];
        }

        @Override
        public ByteBuffer read() throws IOException {
            while (true) {
                var packet = new DatagramPacket(receiveBuffer, receiveBuffer.length);
                try {
                    socket.receive(packet);
                } catch (java.net.PortUnreachableException _) {
                    // A transient ICMP port-unreachable hint (e.g. the peer's transport briefly
                    // closed, or restarting). SCTP has its own liveness and retransmission
                    // handling, so keep reading instead of killing the association.
                    continue;
                }
                return ByteBuffer.wrap(Arrays.copyOfRange(receiveBuffer, 0, packet.getLength()));
            }
        }

        @Override
        public void write(byte[] packet) throws IOException {
            try {
                socket.send(new DatagramPacket(packet, packet.length));
            } catch (java.net.PortUnreachableException _) {
                // Treated as packet loss: SCTP retransmits on its own timers
            }
        }

        @Override
        public void close() {
            socket.close();
        }
    }

    /**
     * The transport over a {@link PacketTransport}: received buffers are used without a copy
     * when their backing array is exactly the datagram, and sent packets are wrapped, never
     * copied.
     */
    private static final class PacketTransportAdapter implements Transport {
        private final PacketTransport transport;

        private PacketTransportAdapter(PacketTransport transport) {
            this.transport = transport;
        }

        @Override
        public ByteBuffer read() throws IOException {
            var buffer = transport.receive();
            if (buffer == null) {
                return null;
            }
            if (buffer.hasArray() && buffer.arrayOffset() == 0 && buffer.position() == 0) {
                return buffer;
            }
            var packet = new byte[buffer.remaining()];
            buffer.get(packet);
            return ByteBuffer.wrap(packet);
        }

        @Override
        public void write(byte[] packet) throws IOException {
            transport.send(ByteBuffer.wrap(packet));
        }

        @Override
        public void close() throws IOException {
            transport.close();
        }
    }

    /**
     * The transport over a {@link ByteChannel} that moves one datagram per read/write.
     */
    private static final class ByteChannelTransport implements Transport {
        private final ByteChannel channel;
        private final ByteBuffer receiveBuffer;

        private ByteChannelTransport(ByteChannel channel) {
            this.channel = channel;
            this.receiveBuffer = ByteBuffer.allocate(MAX_DATAGRAM_SIZE);
        }

        @Override
        public ByteBuffer read() throws IOException {
            receiveBuffer.clear();
            var read = channel.read(receiveBuffer);
            if (read < 0) {
                return null;
            }
            return ByteBuffer.wrap(Arrays.copyOfRange(receiveBuffer.array(), 0, receiveBuffer.position()));
        }

        @Override
        public void write(byte[] packet) throws IOException {
            var buffer = ByteBuffer.wrap(packet);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
