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
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.exception.SuspendException;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ByteChannel;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectableChannel;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * A thread-less, non-blocking SCTP channel that owns its transport and is driven by the caller's
 * event loop: the poll-style counterpart of {@link SctpSocket}.
 *
 * <p>An {@code SctpChannel} runs one SCTP association over a user-provided non-blocking datagram
 * transport: a connected non-blocking {@link DatagramChannel}, or any custom {@link ByteChannel}
 * that moves one datagram per non-blocking read/write (a DTLS engine, a queue-backed in-memory
 * pipe). The channel is created through one of the {@link #builder(ByteChannel) builder} methods
 * and its {@linkplain Builder builder} terminals, configured with the same options as
 * {@link SctpSocket}, and driven explicitly:
 * <ul>
 *   <li>{@link #process()}: call when the transport is readable and whenever
 *       {@link #nextTimeout()} elapses. It drains every readable datagram into the protocol
 *       engine, advances the engine's clock to the current time (firing due timers), and flushes
 *       generated packets to the transport with non-blocking writes;</li>
 *   <li>{@link #nextTimeout()}: the relative deadline for the caller's selector or timer wheel;
 *       {@link #NO_TIMEOUT} when the channel is idle;</li>
 *   <li>{@link #pollEvent()} and {@link #pollMessage()}: the outcomes (connection lifecycle
 *       events, delivery notifications and reassembled messages).</li>
 * </ul>
 *
 * <p><strong>Threading model.</strong> The channel spawns no threads, takes no locks and is
 * <em>not thread-safe</em>: confine each instance (including its {@linkplain Stream stream
 * handles} and {@linkplain SendRequest send requests}) to a single thread, typically the event
 * loop thread that also owns the transport. Every state transition happens inside the caller's
 * own calls, and protocol time is read from the {@linkplain Builder#clock(SctpClock) clock}
 * configured on the builder, the system monotonic clock by default, on each of them.
 *
 * <p><strong>Non-blocking semantics.</strong> No method ever blocks. Send operations either
 * enqueue immediately or throw {@link SendException.ResourceExhaustion}; backpressure is
 * event-driven through {@link #setBufferedAmountLowThreshold(StreamId, int)} and the
 * {@link SocketEvent.BufferedAmountLow}/{@link SocketEvent.TotalBufferedAmountLow} events.
 * Delivery tracking is event-driven too: tag a send with
 * {@link SendRequest#lifecycleId(LifecycleId)} and observe the polled
 * {@link SocketEvent.Lifecycle} events. {@link #suspend()} does not wait for quiescence: it
 * either captures the association state immediately or throws the matching sealed
 * {@link SuspendException} subtype. Association death is an event as well: poll
 * {@link SocketEvent.Aborted}.
 *
 * <p><strong>Receive payload contract.</strong> The payload of a {@link Message} returned by
 * {@link #pollMessage()} is a read-only {@link ByteBuffer} over memory the channel never modifies
 * or reuses: the caller may keep it, and hand it on, without copying it. On the send path, payload buffers are handed over to the channel following the {@link Message}
 * contract: the bytes between position and limit must not be modified once a send operation is
 * invoked.
 *
 * <p><strong>Transport ownership.</strong> The channel owns its transport once a builder terminal
 * returns: {@link #close()} closes it, and a successful {@link #suspend()} (which retires the
 * channel silently, without any wire traffic) closes it as well. Packets that the transport
 * refuses to accept (a non-blocking write consuming nothing) are buffered inside the channel and
 * retried on the next {@link #process()} call; while such packets are pending,
 * {@link #nextTimeout()} returns {@link Duration#ZERO} so the caller retries promptly. If the
 * transport fails, the failure is rethrown from {@link #process()} (immediately when it failed
 * there, or on the following call when it failed during a send-path flush) and keeps being
 * rethrown until the channel is closed.
 *
 * <p>Typical usage:
 * {@snippet lang = java:
 * try (var channel = SctpChannel.builder(datagramChannel).connect()) {
 *     while (running) {
 *         selector.select(timeoutMillis(channel.nextTimeout())); // transport registered for reads
 *         channel.process();
 *         channel.pollEvent().ifPresent(event -> handle(event));
 *         channel.pollMessage().ifPresent(message -> handle(message));
 *     }
 * }
 *}
 */
public final class SctpChannel implements AutoCloseable {
    /**
     * The value returned by {@link #nextTimeout()} when the channel is idle (no protocol timer
     * is running and nothing is buffered), so the caller's event loop only needs to wake up for
     * transport readability: {@link ChronoUnit#FOREVER}'s duration, the largest representable
     * {@link Duration}. Always returned as this exact instance, so it can be compared with
     * {@code ==} as well as {@code equals}.
     */
    public static final Duration NO_TIMEOUT = ChronoUnit.FOREVER.getDuration();

    /**
     * The most bytes a single datagram can carry, used to size the reusable receive buffer.
     */
    private static final int MAX_DATAGRAM_SIZE = 65535;

    /**
     * The most packets that may queue in {@link #pendingPackets} while the transport refuses
     * writes. A persistently saturated transport would otherwise grow the queue without bound
     * (each retransmission timeout re-serializes DATA whose earlier copies are still queued, and
     * each received packet appends SACKs); beyond the cap the oldest packets are dropped, exactly
     * as a saturated datagram network would drop them: SCTP's retransmission machinery recovers,
     * and the retained newer packets carry the fresher acknowledgement state.
     */
    private static final int MAX_PENDING_PACKETS = 512;

    private final Socket engine;
    private final ByteChannel transport;
    private final ByteBuffer receiveBuffer;
    private final ArrayDeque<SocketEvent> events;
    private final ArrayDeque<ByteBuffer> pendingPackets;

    /**
     * The clock protocol time is measured on.
     */
    private final SctpClock clock;

    /**
     * The reading of {@link #clock} at the channel's creation, the origin of the engine's
     * timeline.
     */
    private final long epochNanos;

    /**
     * The transport failure observed on a send-path flush or a previous {@link #process()} call,
     * rethrown by every subsequent {@code process()} call; {@code null} while the transport
     * works.
     */
    private IOException transportFailure;

    /**
     * Whether the channel has been terminated: closed or suspended.
     */
    private boolean terminated;

    private SctpChannel(String name, SctpOptions options, RandomGenerator random,
                        ByteChannel transport, SctpClock clock) {
        this.engine = new Socket(name, options, random);
        this.transport = transport;
        this.receiveBuffer = ByteBuffer.allocate(MAX_DATAGRAM_SIZE);
        this.events = new ArrayDeque<>();
        this.pendingPackets = new ArrayDeque<>();
        this.clock = clock;
        this.epochNanos = clock.nanos();
    }

    /**
     * Starts building a channel over an already-addressed non-blocking {@link ByteChannel}
     * transport: each {@code read} must return exactly one received datagram (or nothing, never
     * blocking) and each {@code write} must send its whole buffer as one datagram or consume
     * nothing when the transport cannot accept it. A connected non-blocking
     * {@link DatagramChannel} qualifies directly; DTLS engines and queue-backed in-memory pipes
     * implement the same contract.
     *
     * @param channel the transport channel; must be open and in non-blocking mode, and, when it
     *                is a {@link DatagramChannel}, connected
     * @return an addressed builder over {@code channel}
     * @throws NullPointerException     if {@code channel} is {@code null}
     * @throws IllegalArgumentException if {@code channel} is closed, blocking, or an unconnected
     *                                  {@link DatagramChannel}
     */
    public static Builder.Addressed builder(ByteChannel channel) {
        Objects.requireNonNull(channel, "channel");
        if (!channel.isOpen()) {
            throw new IllegalArgumentException("channel must be open");
        }
        if (channel instanceof SelectableChannel selectable && selectable.isBlocking()) {
            throw new IllegalArgumentException("channel must be in non-blocking mode");
        }
        if (channel instanceof DatagramChannel datagram && !datagram.isConnected()) {
            throw new IllegalArgumentException("datagram channel must be connected");
        }
        return new Builder.Addressed(channel);
    }

    /**
     * Starts building a channel whose transport this library creates, addresses and owns: the
     * supplier provides an unconnected {@link DatagramChannel} (typically
     * {@code DatagramChannel::open} wrapped to handle the checked exception, or a pre-bound
     * one), and the builder's terminals configure it as non-blocking and connect it to the
     * remote address they are given.
     *
     * @param transportFactory the factory of the transport channel, invoked once per terminal
     *                         call
     * @return an unaddressed builder over the factory
     * @throws NullPointerException if {@code transportFactory} is {@code null}
     */
    public static Builder.Unaddressed builder(Supplier<DatagramChannel> transportFactory) {
        Objects.requireNonNull(transportFactory, "transportFactory");
        return new Builder.Unaddressed(transportFactory);
    }

    /**
     * The builder of an {@link SctpChannel}, sealed into two families named for who owns
     * transport addressing: {@link Addressed} wraps a transport that already knows its peer,
     * while {@link Unaddressed} creates, addresses and owns the transport itself. The shared
     * option methods, the same set as {@link SctpSocket.Builder}, configure the association and
     * are implemented once here, each returning the concrete builder through the self type
     * {@code B} so chaining stays typed; each family finishes with its own terminals.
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
        private SctpClock clock;

        private Builder() {
            this.options = SctpOptions.builder();
            this.name = "sctp";
        }

        /**
         * Names the channel, for log messages only.
         *
         * @param name the channel name
         * @return this builder
         * @throws NullPointerException if {@code name} is {@code null}
         */
        public B name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return self();
        }

        /**
         * Sets the source of the channel's random material (initial transmission sequence
         * number, verification tags, tie tags). Defaults to
         * {@link SecureRandom#getInstanceStrong()}; tests inject a deterministic generator here.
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
         * Sets the monotonic clock every protocol timer and timestamp of the channel is measured
         * on (default: {@link SctpClock#system()}). The channel reads it on the caller's thread,
         * in every call that drives the association and in {@link SctpChannel#nextTimeout()}, so
         * a test clock advanced by hand fires the timers it made due on the next
         * {@link SctpChannel#process()} call.
         *
         * @param clock the clock
         * @return this builder
         * @throws NullPointerException if {@code clock} is {@code null}
         */
        public B clock(SctpClock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return self();
        }

        /**
         * Sets the local SCTP port written in the common header of every packet. Incoming
         * packets are verified to be addressed to it (default: 5000).
         *
         * @param localPort the local port, an unsigned 16-bit value
         * @return this builder
         */
        public B localPort(int localPort) {
            options.localPort(localPort);
            return self();
        }

        /**
         * Sets the remote SCTP port written in the common header of every packet (default:
         * 5000).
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
         * Sets the largest allowed payload of a sent message; larger sends are rejected.
         * Incoming messages are limited by {@link #maxReceivedMessageSize(int)} instead (default:
         * 262144).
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
         * Sets the total send buffer size: send operations throw
         * {@link SendException.ResourceExhaustion} while the buffered amount is at or above it
         * (default: 2000000).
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
         * Sets the threshold under which the total buffered send amount is considered "low",
         * generating a {@link SocketEvent.TotalBufferedAmountLow} event when crossed (default:
         * 1800000).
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
         * considered "low", until overridden per stream with
         * {@link SctpChannel#setBufferedAmountLowThreshold(StreamId, int)} (default: 0).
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
         * T3-rtx, RE-CONFIG) can grow. Lower caps recover faster from transient network issues
         * but may require raising the retransmission limits (default: uncapped).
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
         * Sets the congestion window size, in units of the maximum transmission unit, at or
         * above which the congestion controller avoids filling the window completely when that
         * would fragment large messages into very small packets (default: 6).
         *
         * @param maxTransmissionUnits the threshold, in packets
         * @return this builder
         */
        public B avoidFragmentationCongestionWindow(int maxTransmissionUnits) {
            options.avoidFragmentationCwndMtus(maxTransmissionUnits);
            return self();
        }

        /**
         * Sets the congestion window size, in units of the maximum transmission unit, below which
         * sent data chunks set the I (Immediate SACK) bit of RFC 7053, so the receiver acknowledges
         * them without delay; zero disables it (default: 10).
         *
         * @param maxTransmissionUnits the threshold, in packets
         * @return this builder
         */
        public B immediateSackCongestionWindow(int maxTransmissionUnits) {
            options.immediateSackUnderCwndMtus(maxTransmissionUnits);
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
         * lifetimes and retransmission limits rely on (default: enabled).
         *
         * @param partialReliability whether partial reliability is negotiated
         * @return this builder
         */
        public B partialReliability(boolean partialReliability) {
            options.enablePartialReliability(partialReliability);
            return self();
        }

        /**
         * Enables or disables RFC 8260 user message interleaving (default: disabled); streams
         * are scheduled by weighted fair queuing per fragment with it, on message boundaries
         * without it.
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
         * Sets the SCTP implementation identity this channel declares: the state cookie minted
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
         * interoperability impact beyond how the peer reports this channel in its equivalent of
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
         * Enables or disables wire and event tracing: every sent and received packet is dumped
         * in Wireshark {@code text2pcap} format through {@link System.Logger} (default:
         * disabled).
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

        SctpChannel build(ByteChannel transport) {
            var random = this.random != null ? this.random : strongRandom();
            return new SctpChannel(name, options.build(), random, transport,
                    clock != null ? clock : SctpClock.system());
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
         * transport and connected it to the peer; the channel owns it from the first terminal
         * call onwards.
         */
        public static final class Addressed extends Builder<Addressed> {
            private final ByteChannel transport;

            private Addressed(ByteChannel transport) {
                this.transport = transport;
            }

            @Override
            Addressed self() {
                return this;
            }

            /**
             * Connects: initiates the SCTP four-way handshake and returns immediately, without
             * waiting for it to complete. The caller drives the handshake by calling
             * {@link SctpChannel#process()} on transport readability and
             * {@link SctpChannel#nextTimeout()} expiry; completion is reported through a polled
             * {@link SocketEvent.Connected} event (failure through {@link SocketEvent.Aborted}).
             *
             * @return the channel, with the handshake in progress
             * @throws IOException              if writing the handshake initiation to the
             *                                  transport fails; the channel and its transport
             *                                  are closed before throwing
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpChannel connect() throws IOException {
                return build(transport).initiateConnect();
            }

            /**
             * Builds the channel without initiating a handshake: outgoing messages queue until
             * an association exists, and a peer-initiated handshake (passive open) is accepted
             * and completes the association, reported through a polled
             * {@link SocketEvent.Connected} event.
             *
             * @return the channel, listening for a peer-initiated handshake
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpChannel unconnected() {
                return build(transport);
            }

            /**
             * Resumes an association previously captured by {@link SctpChannel#suspend()} (or
             * {@link SctpSocket#suspend(Duration)}): the channel picks up exactly where the
             * suspended one stopped, with the same verification tags and sequence numbers, so
             * the peer never notices the move. A {@link SocketEvent.Connected} event is queued
             * for polling if {@code suspended} was captured from a connected association.
             *
             * @param suspended the suspended association to resume
             * @return the resumed channel
             * @throws NullPointerException     if {@code suspended} is {@code null}
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpChannel resume(SuspendedAssociation suspended) {
                Objects.requireNonNull(suspended, "suspended");
                var channel = build(transport);
                channel.resumeFromState(suspended);
                return channel;
            }
        }

        /**
         * The builder family whose transport this library creates, addresses and owns: the
         * terminals receive the remote address, configure the supplied {@link DatagramChannel}
         * as non-blocking, connect it and hand it to the channel. There is no
         * {@code unconnected()} terminal, as a passive open requires an already-known peer.
         */
        public static final class Unaddressed extends Builder<Unaddressed> {
            private final Supplier<DatagramChannel> transportFactory;

            private Unaddressed(Supplier<DatagramChannel> transportFactory) {
                this.transportFactory = transportFactory;
            }

            @Override
            Unaddressed self() {
                return this;
            }

            /**
             * Connects: creates the transport, configures it as non-blocking, connects it to
             * {@code remote}, initiates the SCTP four-way handshake and returns immediately,
             * without waiting for it to complete. The caller drives the handshake by calling
             * {@link SctpChannel#process()} on transport readability and
             * {@link SctpChannel#nextTimeout()} expiry; completion is reported through a polled
             * {@link SocketEvent.Connected} event (failure through {@link SocketEvent.Aborted}).
             *
             * @param remote the remote transport address to connect to
             * @return the channel, with the handshake in progress
             * @throws IOException              if creating, configuring or connecting the
             *                                  transport fails, or if writing the handshake
             *                                  initiation fails; the transport is closed before
             *                                  throwing
             * @throws NullPointerException     if {@code remote} is {@code null}
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpChannel connect(SocketAddress remote) throws IOException {
                return build(createTransport(remote)).initiateConnect();
            }

            /**
             * Resumes an association previously captured by {@link SctpChannel#suspend()} (or
             * {@link SctpSocket#suspend(Duration)}) over a freshly created transport connected
             * to {@code remote}: the channel picks up exactly where the suspended one stopped. A
             * {@link SocketEvent.Connected} event is queued for polling if {@code suspended} was
             * captured from a connected association.
             *
             * @param suspended the suspended association to resume
             * @param remote    the remote transport address to connect to
             * @return the resumed channel
             * @throws IOException              if creating, configuring or connecting the
             *                                  transport fails
             * @throws NullPointerException     if {@code suspended} or {@code remote} is
             *                                  {@code null}
             * @throws IllegalArgumentException if any option is out of range
             */
            public SctpChannel resume(SuspendedAssociation suspended, SocketAddress remote)
                    throws IOException {
                Objects.requireNonNull(suspended, "suspended");
                var channel = build(createTransport(remote));
                channel.resumeFromState(suspended);
                return channel;
            }

            private DatagramChannel createTransport(SocketAddress remote) throws IOException {
                Objects.requireNonNull(remote, "remote");
                var channel = transportFactory.get();
                if (channel == null) {
                    throw new IllegalArgumentException("the transport factory returned null");
                }
                if (!channel.isOpen()) {
                    throw new IllegalArgumentException(
                            "the transport factory returned a closed channel");
                }
                try {
                    channel.configureBlocking(false);
                    channel.connect(remote);
                    return channel;
                } catch (IOException | RuntimeException exception) {
                    try {
                        channel.close();
                    } catch (IOException suppressed) {
                        exception.addSuppressed(suppressed);
                    }
                    throw exception;
                }
            }
        }
    }

    /**
     * Drives the channel: drains every readable datagram from the transport into the protocol
     * engine (through a reusable receive buffer), advances the engine's clock to the current
     * time (firing any timers that became due) and flushes generated packets to the transport
     * with non-blocking writes. Packets the transport does not accept are buffered and retried
     * on the next call.
     *
     * <p>Call this whenever the transport becomes readable and whenever {@link #nextTimeout()}
     * elapses; the outcomes are then available from {@link #pollEvent()} and
     * {@link #pollMessage()}.
     *
     * @throws IOException            if the transport fails: reads and writes rethrow their
     *                                failure here, an orderly transport end of stream is
     *                                reported as an {@link EOFException}, and a failure recorded
     *                                during an earlier send-path flush is rethrown here (and by
     *                                every subsequent call)
     * @throws ClosedChannelException if the channel was closed or suspended
     */
    public void process() throws IOException {
        if (terminated) {
            throw new ClosedChannelException();
        }
        if (transportFailure != null) {
            throw transportFailure;
        }
        advanceEngineClock();
        while (true) {
            receiveBuffer.clear();
            int read;
            try {
                read = transport.read(receiveBuffer);
            } catch (IOException exception) {
                transportFailure = exception;
                throw exception;
            }
            if (read < 0) {
                var failure = new EOFException("transport reached end of stream");
                transportFailure = failure;
                throw failure;
            }
            if (read == 0) {
                break;
            }
            engine.handleInput(Arrays.copyOfRange(receiveBuffer.array(), 0, read), true);
            drainEngine();
        }
        drainEngine();
        try {
            flushPending();
        } catch (IOException exception) {
            transportFailure = exception;
            throw exception;
        }
    }

    /**
     * Returns how long the caller may wait before the next {@link #process()} call, relative to
     * now: the time until the protocol engine's next timer expires, {@link Duration#ZERO} when a
     * timer is already due or unwritten packets are pending, and {@link #NO_TIMEOUT} (always
     * that exact instance) when the channel is idle or terminated, in which case only transport
     * readability requires a {@code process()} call.
     *
     * <p>The value is invalidated by any interaction with the channel: re-read it after every
     * {@code process()}, send, reset, shutdown or suspend call.
     *
     * @return the relative deadline for the next {@link #process()} call
     */
    public Duration nextTimeout() {
        if (terminated) {
            return NO_TIMEOUT;
        }
        if (transportFailure != null || !pendingPackets.isEmpty()) {
            return Duration.ZERO;
        }
        var timeout = engine.pollTimeout();
        if (timeout.equals(SocketTime.infiniteFuture())) {
            return NO_TIMEOUT;
        }
        var nowNanos = Math.max(0, clock.nanos() - epochNanos);
        return Duration.ofNanos(Math.max(0, timeout.nanos() - nowNanos));
    }

    /**
     * Returns the next application-level event, if any: connection lifecycle
     * ({@link SocketEvent.Connected}, {@link SocketEvent.Closed}, {@link SocketEvent.Aborted},
     * {@link SocketEvent.ConnectionRestarted}), non-fatal errors ({@link SocketEvent.Error}),
     * backpressure ({@link SocketEvent.BufferedAmountLow},
     * {@link SocketEvent.TotalBufferedAmountLow}), stream resets
     * ({@link SocketEvent.StreamsResetPerformed}, {@link SocketEvent.StreamsResetFailed},
     * {@link SocketEvent.IncomingStreamsReset}) and message delivery tracking
     * ({@link SocketEvent.Lifecycle}). Packet-sending events are consumed internally by the
     * channel and never surface here.
     *
     * <p>Events are queued by {@link #process()} and by the operations that trigger them; poll
     * until empty after each {@code process()} call.
     *
     * @return the next event, or an empty optional if none are queued
     */
    public Optional<SocketEvent> pollEvent() {
        drainEngine();
        return Optional.ofNullable(events.pollFirst());
    }

    /**
     * Returns the next fully reassembled received message, if any.
     *
     * <p>The returned message's payload is a read-only buffer the channel never modifies or
     * reuses, so it may be kept without a copy.
     *
     * @return the next received message, or an empty optional if none are ready
     */
    public Optional<Message> pollMessage() {
        return engine.nextMessage().map(this::lentMessage);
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
     * Sets the number of buffered outgoing bytes at or under which a stream's send buffer is
     * considered "low": when the stream's buffered amount crosses down to the threshold, a
     * {@link SocketEvent.BufferedAmountLow} event is generated, the channel's event-driven
     * counterpart of the blocking socket's send backpressure. The initial value is the
     * {@code defaultStreamBufferedAmountLowThreshold} builder option (zero by default).
     *
     * @param streamId the stream to configure
     * @param bytes    the new threshold, in bytes
     * @return this channel, for chaining
     * @throws NullPointerException if {@code streamId} is {@code null}
     */
    public SctpChannel setBufferedAmountLowThreshold(StreamId streamId, int bytes) {
        Objects.requireNonNull(streamId, "streamId");
        engine.setBufferedAmountLowThreshold(streamId, bytes);
        return this;
    }

    /**
     * Captures the association state and retires this channel silently, if the association is
     * quiescent <em>right now</em>: all sent data acknowledged, nothing buffered in either
     * direction, no stream reset in flight and every received message retrieved. Nothing is sent
     * on the wire, the channel transitions to {@link SocketState#CLOSED}, its transport is
     * closed, and a later {@link #close()} is an idempotent no-op. The peer keeps the
     * association alive and never notices; the captured state resumes it (typically in another
     * process) through the builders' {@code resume(...)} terminals of this class or of
     * {@link SctpSocket}.
     *
     * <p>Unlike {@link SctpSocket#suspend(Duration)}, this method never waits: when the
     * association is not quiescent it throws immediately, and the caller retries after driving
     * the channel further. The highest-priority blocking condition is thrown as the matching
     * sealed {@link SuspendException} subtype, checked in the fixed order
     * {@link SuspendException.NotConnected NotConnected},
     * {@link SuspendException.SendQueueNotEmpty SendQueueNotEmpty},
     * {@link SuspendException.DataInFlight DataInFlight},
     * {@link SuspendException.ReceiveIncomplete ReceiveIncomplete},
     * {@link SuspendException.StreamResetPending StreamResetPending}; the message lists every
     * precise reason. A failed suspend is non-destructive: the channel keeps working.
     *
     * @return the captured association state
     * @throws SuspendException if the association is not quiescent, or, as
     *                          {@link SuspendException.NotConnected}, if the channel was
     *                          already closed or suspended
     */
    public SuspendedAssociation suspend() throws SuspendException {
        if (terminated) {
            throw new SuspendException.NotConnected("channel is closed");
        }
        advanceEngineClock();
        drainEngine();
        tryFlush();
        var readiness = engine.handoverReadiness();
        var unretrievedMessages = engine.messagesReadyCount() > 0;
        if (!readiness.isReady() || unretrievedMessages) {
            // Blocking categories are thrown in the documented fixed order, with the
            // channel-level receive-incomplete condition slotted into its category
            throw Socket.suspendException(
                    readiness,
                    unretrievedMessages
                            ? "received messages have not been retrieved with pollMessage()"
                            : null);
        }
        var state = engine.handoverStateAndClose();
        // The suspension is silent: swallow the engine's Closed event (and any packet, though a
        // quiescent association generates none) instead of surfacing it through pollEvent()
        for (var polled = engine.pollEvent(); polled.isPresent(); polled = engine.pollEvent()) {
            switch (polled.get()) {
                case SocketEvent.SendPacket _, SocketEvent.Closed _ -> {
                }
                default -> events.addLast(polled.get());
            }
        }
        terminated = true;
        pendingPackets.clear();
        closeTransportQuietly();
        return state;
    }

    /**
     * Returns the number of payload bytes enqueued on every stream together and not yet handed to
     * the transmission machinery: the sum of the streams'
     * {@linkplain SctpStream#bufferedAmount() buffered amounts}, which the
     * {@linkplain Builder#maxSendBufferSize(int) send buffer size} bounds.
     *
     * @return the total buffered amount, in bytes
     */
    public int totalBufferedAmount() {
        return engine.totalBufferedAmount();
    }

    /**
     * Returns the association state: closed, connecting, connected or shutting down.
     *
     * @return the association state
     */
    public SocketState state() {
        return engine.state();
    }

    /**
     * Returns the latest telemetry snapshot, or an empty optional if the channel is not fully
     * connected. The facts fixed at connection establishment are reported separately by
     * {@link #capabilities()}.
     *
     * @return the latest metrics
     */
    public Optional<Metrics> metrics() {
        return engine.metrics();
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
        return engine.capabilities();
    }

    /**
     * Initiates a graceful shutdown and returns immediately: all queued data is still delivered
     * to the peer, then the SHUTDOWN handshake runs as the caller keeps driving the channel with
     * {@link #process()}; completion is reported through a polled {@link SocketEvent.Closed}
     * event, after which {@link #close()} releases the transport. Does nothing if the channel
     * was already closed or suspended.
     */
    public void shutdown() {
        if (terminated) {
            return;
        }
        advanceEngineClock();
        engine.shutdown();
        drainEngine();
        tryFlush();
    }

    /**
     * Closes the channel abortively: an ABORT is sent (with a best-effort non-blocking write) if
     * an association exists, the transport is closed and the channel stops working:
     * {@link #process()} throws {@link ClosedChannelException} afterwards, while the already
     * queued events and messages remain pollable. Idempotent, and a no-op after a successful
     * {@link #suspend()}; never throws.
     */
    @Override
    public void close() {
        if (terminated) {
            return;
        }
        terminated = true;
        advanceEngineClock();
        engine.close();
        drainEngine();
        tryFlush();
        pendingPackets.clear();
        closeTransportQuietly();
    }

    /**
     * The non-blocking refinement of {@link SctpStream} returned by
     * {@link SctpChannel#selectStream(StreamId)}: send operations either enqueue immediately or
     * throw {@link SendException.ResourceExhaustion}, and {@link #reset()} only initiates the
     * RE-CONFIG round-trip, whose outcome arrives as a polled
     * {@link SocketEvent.StreamsResetPerformed}/{@link SocketEvent.StreamsResetFailed} event.
     * Its {@linkplain #prepareSend(PayloadProtocolId) send requests} are
     * {@link SctpChannel.SendRequest}s, which add the {@code lifecycleId} knob for event-driven
     * delivery tracking.
     *
     * <p>Like its channel, this handle is not thread-safe: confine it to the channel's thread.
     */
    public interface Stream extends SctpStream {
        /**
         * {@inheritDoc}
         *
         * <p>This refinement never blocks and throws {@link SendException.ResourceExhaustion}
         * when the send buffer is full.
         *
         * @throws SendException if the message fails validation: the payload is empty or exceeds
         *                       the configured maximum message size, the channel is shutting
         *                       down or closed ({@link SendException.ShuttingDown}), or the send
         *                       buffer is full ({@link SendException.ResourceExhaustion})
         */
        @Override
        void send(PayloadProtocolId payloadProtocol, ByteBuffer payload) throws SendException;

        /**
         * {@inheritDoc}
         *
         * <p>The returned request carries the channel's non-blocking terminal and the
         * {@code lifecycleId} tracking knob.
         */
        @Override
        SctpChannel.SendRequest prepareSend(PayloadProtocolId payloadProtocol);

        /**
         * {@inheritDoc}
         *
         * <p>This refinement never blocks: it initiates the RE-CONFIG round-trip and returns;
         * the outcome arrives as a polled {@link SocketEvent.StreamsResetPerformed} or
         * {@link SocketEvent.StreamsResetFailed} event while the caller keeps driving the
         * channel.
         *
         * @throws ResetStreamsException if the channel is not connected (or was closed or
         *                               suspended), as
         *                               {@link ResetStreamsException.NotConnected}, or the peer
         *                               does not support stream resetting, as
         *                               {@link ResetStreamsException.NotSupported}
         */
        @Override
        void reset() throws ResetStreamsException;

        @Override
        Stream setPriority(int priority);
    }

    /**
     * The non-blocking refinement of {@link SctpStream.SendRequest} produced by
     * {@link Stream#prepareSend(PayloadProtocolId)}: the {@link #send(ByteBuffer)} terminal
     * never blocks (it throws {@link SendException.ResourceExhaustion} when the send buffer is
     * full), and there are no streaming or tracked terminals, as those need a thread to block.
     * Delivery tracking is event-driven instead: tag the send with
     * {@link #lifecycleId(LifecycleId)} and correlate the polled {@link SocketEvent.Lifecycle}
     * events through that identifier.
     */
    public interface SendRequest extends SctpStream.SendRequest {
        @Override
        SendRequest ordered(boolean ordered);

        @Override
        SendRequest lifetime(Duration lifetime);

        @Override
        SendRequest maxRetransmissions(int maxRetransmissions);

        /**
         * Tags the message with a caller-chosen lifecycle identifier: as the message progresses,
         * {@link SocketEvent.Lifecycle} events carrying the identifier are generated for polling:
         * {@link SocketEvent.Lifecycle.FullySent FullySent},
         * {@link SocketEvent.Lifecycle.Delivered Delivered},
         * {@link SocketEvent.Lifecycle.Expired Expired},
         * {@link SocketEvent.Lifecycle.MaybeExpired MaybeExpired} and the terminal
         * {@link SocketEvent.Lifecycle.End End}. Without a tag, no lifecycle events are
         * generated for the message.
         *
         * @param lifecycleId the identifier to correlate the message's lifecycle events with
         * @return this request, for chaining
         * @throws NullPointerException if {@code lifecycleId} is {@code null}
         */
        SendRequest lifecycleId(LifecycleId lifecycleId);

        /**
         * {@inheritDoc}
         *
         * <p>This refinement never blocks and throws {@link SendException.ResourceExhaustion}
         * when the send buffer is full.
         *
         * @throws SendException if the message fails validation: the payload is empty or exceeds
         *                       the configured maximum message size, the channel is shutting
         *                       down or closed ({@link SendException.ShuttingDown}), or the send
         *                       buffer is full ({@link SendException.ResourceExhaustion})
         */
        @Override
        void send(ByteBuffer payload) throws SendException;
    }

    /**
     * The {@link Stream} implementation: a stateless view over the channel for one stream.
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
                throws SendException {
            prepareSend(payloadProtocol).send(payload);
        }

        @Override
        public SctpChannel.SendRequest prepareSend(PayloadProtocolId payloadProtocol) {
            Objects.requireNonNull(payloadProtocol, "payloadProtocol");
            return new SendRequestHandle(streamId, payloadProtocol);
        }

        @Override
        public Message message(PayloadProtocolId payloadProtocol, ByteBuffer payload) {
            return new Message(streamId, payloadProtocol, payload);
        }

        @Override
        public void reset() throws ResetStreamsException {
            if (terminated) {
                throw new ResetStreamsException.NotConnected();
            }
            advanceEngineClock();
            try {
                engine.resetStreams(List.of(streamId));
            } finally {
                drainEngine();
                tryFlush();
            }
        }

        @Override
        public Stream setPriority(int priority) {
            engine.setStreamPriority(streamId, priority);
            return this;
        }

        @Override
        public int priority() {
            return engine.streamPriority(streamId);
        }

        @Override
        public int bufferedAmount() {
            return engine.bufferedAmount(streamId);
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
        private LifecycleId lifecycleId;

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

        @Override
        public SendRequest lifecycleId(LifecycleId lifecycleId) {
            this.lifecycleId = Objects.requireNonNull(lifecycleId, "lifecycleId");
            return this;
        }

        @Override
        public void send(ByteBuffer payload) throws SendException {
            Objects.requireNonNull(payload, "payload");
            if (terminated) {
                throw new SendException.ShuttingDown();
            }
            advanceEngineClock();
            try {
                engine.send(new Message(streamId, payloadProtocol, payload), engineOptions());
            } finally {
                // Even a rejected send may have generated events (e.g. an Error); and an
                // accepted one produced packets to flush
                drainEngine();
                tryFlush();
            }
        }

        private SendOptions engineOptions() {
            var builder = SendOptions.builder().unordered(!ordered);
            if (lifetime != null) {
                builder.lifetime(lifetime);
            }
            if (maxRetransmissions >= 0) {
                builder.maxRetransmissions(maxRetransmissions);
            }
            if (lifecycleId != null) {
                builder.lifecycleId(lifecycleId);
            }
            return builder.build();
        }
    }

    /**
     * Initiates the SCTP handshake and flushes the initiation packet. On a transport failure the
     * channel is closed before the exception propagates.
     *
     * @return this channel
     * @throws IOException if writing to the transport fails
     */
    private SctpChannel initiateConnect() throws IOException {
        advanceEngineClock();
        engine.connect();
        drainEngine();
        try {
            flushPending();
        } catch (IOException exception) {
            close();
            throw exception;
        }
        return this;
    }

    /**
     * Restores a captured association state into the fresh engine; the generated
     * {@link SocketEvent.Connected} event is queued for polling.
     *
     * @param state the captured association state
     */
    private void resumeFromState(SuspendedAssociation state) {
        engine.restoreFromState(state);
        drainEngine();
    }

    /**
     * Moves every event generated by the engine to its destination: packets to the pending write
     * queue (bounded at {@link #MAX_PENDING_PACKETS}, dropping the oldest packets like a
     * saturated datagram network would), everything else to the user-visible event queue.
     */
    private void drainEngine() {
        for (var polled = engine.pollEvent(); polled.isPresent(); polled = engine.pollEvent()) {
            if (polled.get() instanceof SocketEvent.SendPacket(byte[] packet)) {
                pendingPackets.addLast(ByteBuffer.wrap(packet));
                while (pendingPackets.size() > MAX_PENDING_PACKETS) {
                    pendingPackets.removeFirst();
                }
            } else {
                events.addLast(polled.get());
            }
        }
    }

    /**
     * Writes the pending packets to the transport with non-blocking writes, stopping at the
     * first packet the transport does not fully accept (it stays queued for the next attempt).
     *
     * @throws IOException if a transport write fails
     */
    private void flushPending() throws IOException {
        while (!pendingPackets.isEmpty()) {
            var packet = pendingPackets.peekFirst();
            transport.write(packet);
            if (packet.hasRemaining()) {
                // The transport is saturated: retried on the next process() call
                return;
            }
            pendingPackets.removeFirst();
        }
    }

    /**
     * Flushes the pending packets, recording instead of throwing a transport failure: used on
     * the paths whose contract has no {@link IOException} (sends, resets, shutdown, close). The
     * recorded failure is rethrown by the next {@link #process()} call.
     */
    private void tryFlush() {
        if (transportFailure != null) {
            return;
        }
        try {
            flushPending();
        } catch (IOException exception) {
            transportFailure = exception;
        }
    }

    /**
     * Advances the engine's virtual clock to the current reading of the channel's
     * {@linkplain Builder#clock(SctpClock) clock}, firing any due timers. Must be called before
     * other engine interactions.
     */
    private void advanceEngineClock() {
        engine.advanceTime(new SocketTime(Math.max(0, clock.nanos() - epochNanos)));
    }

    /**
     * Closes the transport, swallowing errors: used on the teardown paths where the channel is
     * already closing.
     */
    private void closeTransportQuietly() {
        try {
            transport.close();
        } catch (IOException exception) {
            System.getLogger(SctpChannel.class.getName()).log(
                    System.Logger.Level.DEBUG, "failed to close the SCTP transport", exception);
        }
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
}
