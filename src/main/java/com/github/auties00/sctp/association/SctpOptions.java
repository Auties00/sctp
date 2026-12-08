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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.SctpImplementation;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.ZeroChecksumMethod;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * User configurable options.
 *
 * <p>Build them with {@link #builder()} (which starts from {@link #defaults()}) or derive a
 * variant of an existing configuration with {@link #toBuilder()}. Construction validates every
 * component: {@code null} references are rejected with a {@link NullPointerException}, while
 * out-of-range ports, stream counts and priorities (unsigned 16-bit), negative sizes, limits and
 * durations, and negative present retransmit limits are rejected with an
 * {@link IllegalArgumentException}. Only {@code maxBurst} is unvalidated, as it deliberately
 * stays signed like the Rust {@code i32}.
 *
 * @param localPort                                the local port for which the socket is supposed
 *                                                 to be bound to. Incoming packets will be
 *                                                 verified that they are sent to this port number
 *                                                 and all outgoing packets will have this port
 *                                                 number as source port (default: 5000)
 * @param remotePort                               the remote port to send packets to. All
 *                                                 outgoing packets will have this port number as
 *                                                 destination port (default: 5000)
 * @param announcedMaximumIncomingStreams          the announced maximum number of incoming
 *                                                 streams. Note that this value is constant and
 *                                                 can't be currently increased in run-time as
 *                                                 "Add Incoming Streams Request" in
 *                                                 <a href="https://datatracker.ietf.org/doc/html/rfc6525">RFC 6525</a>
 *                                                 isn't supported (a peer's request is answered
 *                                                 "Denied"). The socket implementation
 *                                                 doesn't have any per-stream fixed costs, which
 *                                                 is why the default value is set to be the
 *                                                 maximum value (default: 65535)
 * @param announcedMaximumOutgoingStreams          the announced maximum number of outgoing
 *                                                 streams. Note that this value is constant and
 *                                                 can't be currently increased in run-time as
 *                                                 "Add Outgoing Streams Request" in
 *                                                 <a href="https://datatracker.ietf.org/doc/html/rfc6525">RFC 6525</a>
 *                                                 isn't supported (a peer's request is answered
 *                                                 "Denied"). The socket implementation
 *                                                 doesn't have any per-stream fixed costs, which
 *                                                 is why the default value is set to be the
 *                                                 maximum value (default: 65535)
 * @param mtu                                      maximum SCTP packet size. The library will
 *                                                 limit the size of generated packets to be less
 *                                                 than or equal to this number. This does not
 *                                                 include any overhead from DTLS, TURN, UDP or IP
 *                                                 headers (default: 1191, see the derivation on
 *                                                 {@link #defaults()})
 * @param maxMessageSize                           the largest allowed message payload to be sent.
 *                                                 Messages will be rejected if their payload is
 *                                                 larger than this value. Note that this doesn't
 *                                                 affect incoming messages, which
 *                                                 {@code maxReceivedMessageSize} limits
 *                                                 (default: 262144)
 * @param maxReceivedMessageSize                   the largest allowed payload of a received
 *                                                 message. The fragments of a larger message are
 *                                                 dropped as soon as they exceed it, the message
 *                                                 is never delivered, and the association is
 *                                                 aborted with a Protocol Violation error cause
 *                                                 and {@link com.github.auties00.sctp.ErrorKind#PROTOCOL_VIOLATION}. A
 *                                                 message must also fit in
 *                                                 {@code maxReceiverWindowBufferSize} to be
 *                                                 received (default: {@link Integer#MAX_VALUE},
 *                                                 no limit)
 * @param defaultStreamPriority                    the default stream priority. It can be
 *                                                 overridden by
 *                                                 {@code setStreamPriority(StreamId, int)} on the socket.
 *                                                 The default value was selected to be compatible
 *                                                 with
 *                                                 <a href="https://www.w3.org/TR/webrtc-priority/">webrtc-priority</a>,
 *                                                 sections 4.2 and 4.3 (default: 256)
 * @param maxReceiverWindowBufferSize              maximum received window buffer size. This
 *                                                 should be a bit larger than the largest sized
 *                                                 message you want to be able to receive. This
 *                                                 essentially limits the memory usage on the
 *                                                 receive side. Note that memory is allocated
 *                                                 dynamically, and this represents the maximum
 *                                                 amount of buffered data. The actual memory
 *                                                 usage of the library will be smaller in normal
 *                                                 operation, and will be larger than this due to
 *                                                 other allocations and overhead if the buffer is
 *                                                 fully utilized (default: 5242880, i.e. 5 MiB)
 * @param maxSendBufferSize                        send queue total size limit. It will not be
 *                                                 possible to queue more data if the queue size
 *                                                 is larger than this number (default: 2000000)
 * @param perStreamSendQueueLimit                  per stream send queue size limit. Similar to
 *                                                 {@code maxSendBufferSize}, but limiting the
 *                                                 size of individual streams
 *                                                 (default: 2000000)
 * @param totalBufferedAmountLowThreshold          a threshold that, when the amount of data in
 *                                                 the send buffer goes below this value, will
 *                                                 trigger {@link SocketEvent.TotalBufferedAmountLow}
 *                                                 (default: 1800000)
 * @param defaultStreamBufferedAmountLowThreshold  the default per-stream buffered_amount_low
 *                                                 threshold. In WebRTC it is initially zero, see
 *                                                 <a href="https://w3c.github.io/webrtc-pc/#dom-rtcdatachannel-bufferedamountlowthreshold">bufferedAmountLowThreshold</a>
 *                                                 (default: 0)
 * @param rttMax                                   max allowed RTT value. When the RTT is measured
 *                                                 and it's found to be larger than this value, it
 *                                                 will be discarded and not used for e.g. any RTO
 *                                                 calculation. The default value is an extreme
 *                                                 maximum but can be adapted to better match the
 *                                                 environment (default: 60 seconds)
 * @param rtoInitial                               initial RTO value (default: 500 milliseconds)
 * @param rtoMax                                   maximum RTO value (default: 60 seconds)
 * @param rtoMin                                   minimum RTO value. This must be larger than an
 *                                                 expected peer delayed ack timeout
 *                                                 (default: 400 milliseconds)
 * @param t1InitTimeout                            T1-init timeout (default: 1 second)
 * @param t1CookieTimeout                          T1-cookie timeout (default: 1 second)
 * @param t2ShutdownTimeout                        T2-shutdown timeout (default: 1 second)
 * @param maxTimerBackoffDuration                  for t1-init, t1-cookie, t2-shutdown, t3-rtx,
 *                                                 re-config, this value, if set, will be the upper
 *                                                 bound on how large the exponentially backed off
 *                                                 timeout can become. The lower the duration, the faster
 *                                                 the connection can recover on transient network
 *                                                 issues. Setting this value may require changing
 *                                                 {@code maxRetransmissions} and
 *                                                 {@code maxInitRetransmits} to ensure that the
 *                                                 connection is not closed too quickly
 *                                                 (default: empty)
 * @param heartbeatInterval                        heartbeat interval (on idle connections only).
 *                                                 Set to zero to disable (default: 30 seconds)
 * @param delayedAckMaxTimeout                     the maximum time when a SACK will be sent from
 *                                                 the arrival of an unacknowledged packet.
 *                                                 Whatever is smallest of RTO/2 and this will be
 *                                                 used (default: 200 milliseconds)
 * @param minRttVariance                           the minimum limit for the measured RTT
 *                                                 variance. Setting this below the expected
 *                                                 delayed ack timeout (plus margin) of the peer
 *                                                 might result in unnecessary retransmissions, as
 *                                                 the maximum time it takes to ACK a DATA chunk
 *                                                 is typically RTT plus ATO (delayed ack
 *                                                 timeout), and when the SCTP channel is quite
 *                                                 idle, and heartbeats dominate the source of RTT
 *                                                 measurement, the RTO would converge with the
 *                                                 smoothed RTT (SRTT). The default ATO is 200 ms
 *                                                 in usrsctp, and a 20 ms (10 %) margin would
 *                                                 include the processing time of received packets
 *                                                 and the clock granularity when setting the
 *                                                 delayed ack timer on the peer. This is
 *                                                 described for TCP in
 *                                                 <a href="https://datatracker.ietf.org/doc/html/rfc6298#section-4">RFC 6298, section 4</a>
 *                                                 (default: 220 milliseconds)
 * @param cwndMtusInitial                          the initial congestion window size, in number
 *                                                 of MTUs. See
 *                                                 <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.1">RFC 9260, section 7.2.1</a>
 *                                                 which defaults at ~3 and
 *                                                 <a href="https://research.google/pubs/pub36640/">this research</a>
 *                                                 which argues for at least ten segments
 *                                                 (default: 10)
 * @param cwndMtusMin                              the minimum congestion window size, in number
 *                                                 of MTUs, upon detection of packet loss by SACK.
 *                                                 Note that if the retransmission timer expires,
 *                                                 the congestion window will be as small as one
 *                                                 MTU. See
 *                                                 <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.3">RFC 9260, section 7.2.3</a>
 *                                                 (default: 4)
 * @param avoidFragmentationCwndMtus               when the congestion window is at or above this
 *                                                 number of MTUs, the congestion control
 *                                                 algorithm will avoid filling the congestion
 *                                                 window fully, if that results in fragmenting
 *                                                 large messages into quite small packets. When
 *                                                 the congestion window is smaller than this
 *                                                 option, it will aim to fill the congestion
 *                                                 window as much as it can, even if it results in
 *                                                 creating small fragmented packets (default: 6)
 * @param immediateSackUnderCwndMtus               when the congestion window is below this
 *                                                 number of MTUs, sent DATA and I-DATA chunks
 *                                                 have the I (Immediate SACK) bit of RFC 7053
 *                                                 set, so the receiver does not delay its SACK.
 *                                                 As the sender is driven by SACKs, this shortens
 *                                                 the time until it may send its next packet,
 *                                                 which reduces latency on lightly used and lossy
 *                                                 connections. Zero disables it (default: 10, the
 *                                                 initial congestion window)
 * @param maxBurst                                 the number of packets that may be sent at once.
 *                                                 This is limited to avoid bursts that too
 *                                                 quickly fill the send buffer. Typically in a
 *                                                 socket in its "slow start" phase (when it sends
 *                                                 as much as it can), it will send up to three
 *                                                 packets for every SACK received, so the default
 *                                                 limit is set just above that, and then mostly
 *                                                 applicable for (but not limited to) fast
 *                                                 retransmission scenarios. This value stays
 *                                                 signed, as in the Rust source (default: 4)
 * @param maxRetransmissions                       maximum Data Retransmit Attempts (per DATA
 *                                                 chunk). Set to empty for no limit
 *                                                 (default: 10)
 * @param maxInitRetransmits                       corresponds to {@code Max.Init.Retransmits}
 *                                                 from
 *                                                 <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-16-2.20.1">RFC 9260, section 16</a>.
 *                                                 Set to empty for no limit (default: 8)
 * @param enablePartialReliability                 <a href="https://datatracker.ietf.org/doc/html/rfc3758">RFC 3758</a>
 *                                                 Partial Reliability Extension (default: true)
 * @param enableMessageInterleaving                <a href="https://datatracker.ietf.org/doc/html/rfc8260">RFC 8260</a>
 *                                                 Stream Schedulers and User Message Interleaving
 *                                                 (default: false)
 * @param heartbeatIntervalIncludeRtt              if RTO should be added to
 *                                                 {@code heartbeatInterval} (default: true)
 * @param zeroChecksumMethod                       <a href="https://datatracker.ietf.org/doc/html/rfc9653">RFC 9653</a>
 *                                                 Zero Checksum. To have this enabled, both peers
 *                                                 must be configured to use the same explicit
 *                                                 alternate error detection method; the method
 *                                                 cannot be none (default:
 *                                                 {@link ZeroChecksumMethod#NONE})
 * @param implementation                           the SCTP implementation identity whose state
 *                                                 cookie signature this socket mints during
 *                                                 connection establishment, which is what peers'
 *                                                 implementation detection heuristics read. Any
 *                                                 identity with a nonzero
 *                                                 {@link SctpImplementation#cookieSignature()}
 *                                                 is accepted, including the built-in constants
 *                                                 and custom identities created with the
 *                                                 {@link SctpImplementation} factories; only
 *                                                 {@link SctpImplementation#UNKNOWN}, the
 *                                                 detection sentinel with signature zero, is
 *                                                 rejected. The state cookie is opaque to the
 *                                                 peer and echoed back verbatim, so the choice
 *                                                 has no wire interoperability impact beyond how
 *                                                 the peer reports this socket (default:
 *                                                 {@link SctpImplementation#DCSCTP_JAVA})
 * @param packetLogging                            opt-in wire and event tracing. When enabled,
 *                                                 every sent and received packet is dumped in
 *                                                 Wireshark {@code text2pcap} format and every
 *                                                 generated event is traced through
 *                                                 {@link System.Logger} at debug level. When
 *                                                 disabled, no logging code runs at all on the
 *                                                 packet path (default: false)
 * @param disableChecksumVerification              disables SCTP packet CRC-32 verification. Must
 *                                                 only be used by tests (default: false)
 */
public record SctpOptions(
        int localPort,
        int remotePort,
        int announcedMaximumIncomingStreams,
        int announcedMaximumOutgoingStreams,
        int mtu,
        int maxMessageSize,
        int maxReceivedMessageSize,
        int defaultStreamPriority,
        int maxReceiverWindowBufferSize,
        int maxSendBufferSize,
        int perStreamSendQueueLimit,
        int totalBufferedAmountLowThreshold,
        int defaultStreamBufferedAmountLowThreshold,
        Duration rttMax,
        Duration rtoInitial,
        Duration rtoMax,
        Duration rtoMin,
        Duration t1InitTimeout,
        Duration t1CookieTimeout,
        Duration t2ShutdownTimeout,
        Optional<Duration> maxTimerBackoffDuration,
        Duration heartbeatInterval,
        Duration delayedAckMaxTimeout,
        Duration minRttVariance,
        int cwndMtusInitial,
        int cwndMtusMin,
        int avoidFragmentationCwndMtus,
        int immediateSackUnderCwndMtus,
        int maxBurst,
        OptionalInt maxRetransmissions,
        OptionalInt maxInitRetransmits,
        boolean enablePartialReliability,
        boolean enableMessageInterleaving,
        boolean heartbeatIntervalIncludeRtt,
        ZeroChecksumMethod zeroChecksumMethod,
        SctpImplementation implementation,
        boolean packetLogging,
        boolean disableChecksumVerification) {
    private static final SctpOptions DEFAULTS = new SctpOptions(
            5000,
            5000,
            0xFFFF,
            0xFFFF,
            1191,
            256 * 1024,
            Integer.MAX_VALUE,
            256,
            5 * 1024 * 1024,
            2_000_000,
            2_000_000,
            1_800_000,
            0,
            Duration.ofSeconds(60),
            Duration.ofMillis(500),
            Duration.ofSeconds(60),
            Duration.ofMillis(400),
            Duration.ofSeconds(1),
            Duration.ofSeconds(1),
            Duration.ofSeconds(1),
            Optional.empty(),
            Duration.ofSeconds(30),
            Duration.ofMillis(200),
            Duration.ofMillis(220),
            10,
            4,
            6,
            10,
            4,
            OptionalInt.of(10),
            OptionalInt.of(8),
            true,
            false,
            true,
            ZeroChecksumMethod.NONE,
            SctpImplementation.DCSCTP_JAVA,
            false,
            false);

    /**
     * Validates the components.
     *
     * @throws NullPointerException     if a reference component is {@code null}
     * @throws IllegalArgumentException if a port, stream count or priority is not an unsigned
     *                                  16-bit value, if a size, count or duration that must be
     *                                  non-negative is negative, or if {@code implementation}
     *                                  has a cookie signature of zero and therefore cannot be
     *                                  minted
     */
    public SctpOptions {
        requireU16(localPort, "localPort");
        requireU16(remotePort, "remotePort");
        requireU16(announcedMaximumIncomingStreams, "announcedMaximumIncomingStreams");
        requireU16(announcedMaximumOutgoingStreams, "announcedMaximumOutgoingStreams");
        requireU16(defaultStreamPriority, "defaultStreamPriority");
        requireNonNegative(mtu, "mtu");
        requireNonNegative(maxMessageSize, "maxMessageSize");
        requireNonNegative(maxReceivedMessageSize, "maxReceivedMessageSize");
        requireNonNegative(maxReceiverWindowBufferSize, "maxReceiverWindowBufferSize");
        requireNonNegative(maxSendBufferSize, "maxSendBufferSize");
        requireNonNegative(perStreamSendQueueLimit, "perStreamSendQueueLimit");
        requireNonNegative(totalBufferedAmountLowThreshold, "totalBufferedAmountLowThreshold");
        requireNonNegative(defaultStreamBufferedAmountLowThreshold, "defaultStreamBufferedAmountLowThreshold");
        requireNonNegative(rttMax, "rttMax");
        requireNonNegative(rtoInitial, "rtoInitial");
        requireNonNegative(rtoMax, "rtoMax");
        requireNonNegative(rtoMin, "rtoMin");
        requireNonNegative(t1InitTimeout, "t1InitTimeout");
        requireNonNegative(t1CookieTimeout, "t1CookieTimeout");
        requireNonNegative(t2ShutdownTimeout, "t2ShutdownTimeout");
        Objects.requireNonNull(maxTimerBackoffDuration, "maxTimerBackoffDuration");
        if (maxTimerBackoffDuration.isPresent() && maxTimerBackoffDuration.get().isNegative()) {
            throw new IllegalArgumentException(
                    "maxTimerBackoffDuration must not be negative: " + maxTimerBackoffDuration.get());
        }
        requireNonNegative(heartbeatInterval, "heartbeatInterval");
        requireNonNegative(delayedAckMaxTimeout, "delayedAckMaxTimeout");
        requireNonNegative(minRttVariance, "minRttVariance");
        requireNonNegative(cwndMtusInitial, "cwndMtusInitial");
        requireNonNegative(cwndMtusMin, "cwndMtusMin");
        requireNonNegative(avoidFragmentationCwndMtus, "avoidFragmentationCwndMtus");
        requireNonNegative(immediateSackUnderCwndMtus, "immediateSackUnderCwndMtus");
        // maxBurst is an i32 in the Rust source: it deliberately stays signed and unvalidated
        requireNonNegative(maxRetransmissions, "maxRetransmissions");
        requireNonNegative(maxInitRetransmits, "maxInitRetransmits");
        Objects.requireNonNull(zeroChecksumMethod, "zeroChecksumMethod");
        Objects.requireNonNull(implementation, "implementation");
        if (implementation.cookieSignature() == 0) {
            throw new IllegalArgumentException(
                    "implementation must have a nonzero cookie signature to mint state cookies "
                            + "with, but " + implementation.name() + " has none");
        }
    }

    /**
     * Returns the default options, value for value the Rust {@code Options::default()}.
     *
     * <p>The default {@code mtu} of 1191 bytes is a safe default SCTP packet size. It is derived
     * from the minimum guaranteed MTU for IPv6 (1280 bytes), which may not support fragmentation,
     * by subtracting conservative estimates for headers and overhead:
     * <pre>
     *   1280 (IPv6 MTU)
     *    -40 (IPv6 header)
     *     -8 (UDP header)
     *    -24 (GCM AEAD overhead)
     *    -13 (DTLS record header)
     *     -4 (TURN ChannelData header)
     *   = 1191 bytes
     * </pre>
     *
     * @return the default options
     */
    public static SctpOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Returns a new builder, pre-filled with the default options.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder(DEFAULTS);
    }

    /**
     * Returns a new builder, pre-filled with the values of this instance.
     *
     * @return a new builder
     */
    public Builder toBuilder() {
        return new Builder(this);
    }

    private static void requireU16(int value, String name) {
        if (value < 0 || value > 0xFFFF) {
            throw new IllegalArgumentException(name + " must be an unsigned 16-bit integer: " + value);
        }
    }

    private static void requireNonNegative(int value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
    }

    private static void requireNonNegative(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
    }

    private static void requireNonNegative(OptionalInt value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isPresent() && value.getAsInt() < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + value.getAsInt());
        }
    }

    /**
     * A fluent builder of {@link SctpOptions}, starting from {@link SctpOptions#defaults()}.
     */
    public static final class Builder {
        private int localPort;
        private int remotePort;
        private int announcedMaximumIncomingStreams;
        private int announcedMaximumOutgoingStreams;
        private int mtu;
        private int maxMessageSize;
        private int maxReceivedMessageSize;
        private int defaultStreamPriority;
        private int maxReceiverWindowBufferSize;
        private int maxSendBufferSize;
        private int perStreamSendQueueLimit;
        private int totalBufferedAmountLowThreshold;
        private int defaultStreamBufferedAmountLowThreshold;
        private Duration rttMax;
        private Duration rtoInitial;
        private Duration rtoMax;
        private Duration rtoMin;
        private Duration t1InitTimeout;
        private Duration t1CookieTimeout;
        private Duration t2ShutdownTimeout;
        private Optional<Duration> maxTimerBackoffDuration;
        private Duration heartbeatInterval;
        private Duration delayedAckMaxTimeout;
        private Duration minRttVariance;
        private int cwndMtusInitial;
        private int cwndMtusMin;
        private int avoidFragmentationCwndMtus;
        private int immediateSackUnderCwndMtus;
        private int maxBurst;
        private OptionalInt maxRetransmissions;
        private OptionalInt maxInitRetransmits;
        private boolean enablePartialReliability;
        private boolean enableMessageInterleaving;
        private boolean heartbeatIntervalIncludeRtt;
        private ZeroChecksumMethod zeroChecksumMethod;
        private SctpImplementation implementation;
        private boolean packetLogging;
        private boolean disableChecksumVerification;

        private Builder(SctpOptions source) {
            this.localPort = source.localPort;
            this.remotePort = source.remotePort;
            this.announcedMaximumIncomingStreams = source.announcedMaximumIncomingStreams;
            this.announcedMaximumOutgoingStreams = source.announcedMaximumOutgoingStreams;
            this.mtu = source.mtu;
            this.maxMessageSize = source.maxMessageSize;
            this.maxReceivedMessageSize = source.maxReceivedMessageSize;
            this.defaultStreamPriority = source.defaultStreamPriority;
            this.maxReceiverWindowBufferSize = source.maxReceiverWindowBufferSize;
            this.maxSendBufferSize = source.maxSendBufferSize;
            this.perStreamSendQueueLimit = source.perStreamSendQueueLimit;
            this.totalBufferedAmountLowThreshold = source.totalBufferedAmountLowThreshold;
            this.defaultStreamBufferedAmountLowThreshold = source.defaultStreamBufferedAmountLowThreshold;
            this.rttMax = source.rttMax;
            this.rtoInitial = source.rtoInitial;
            this.rtoMax = source.rtoMax;
            this.rtoMin = source.rtoMin;
            this.t1InitTimeout = source.t1InitTimeout;
            this.t1CookieTimeout = source.t1CookieTimeout;
            this.t2ShutdownTimeout = source.t2ShutdownTimeout;
            this.maxTimerBackoffDuration = source.maxTimerBackoffDuration;
            this.heartbeatInterval = source.heartbeatInterval;
            this.delayedAckMaxTimeout = source.delayedAckMaxTimeout;
            this.minRttVariance = source.minRttVariance;
            this.cwndMtusInitial = source.cwndMtusInitial;
            this.cwndMtusMin = source.cwndMtusMin;
            this.avoidFragmentationCwndMtus = source.avoidFragmentationCwndMtus;
            this.immediateSackUnderCwndMtus = source.immediateSackUnderCwndMtus;
            this.maxBurst = source.maxBurst;
            this.maxRetransmissions = source.maxRetransmissions;
            this.maxInitRetransmits = source.maxInitRetransmits;
            this.enablePartialReliability = source.enablePartialReliability;
            this.enableMessageInterleaving = source.enableMessageInterleaving;
            this.heartbeatIntervalIncludeRtt = source.heartbeatIntervalIncludeRtt;
            this.zeroChecksumMethod = source.zeroChecksumMethod;
            this.implementation = source.implementation;
            this.packetLogging = source.packetLogging;
            this.disableChecksumVerification = source.disableChecksumVerification;
        }

        /**
         * Sets the local port. See {@link SctpOptions#localPort()}.
         *
         * @param localPort the local port, an unsigned 16-bit value
         * @return this builder
         */
        public Builder localPort(int localPort) {
            this.localPort = localPort;
            return this;
        }

        /**
         * Sets the remote port. See {@link SctpOptions#remotePort()}.
         *
         * @param remotePort the remote port, an unsigned 16-bit value
         * @return this builder
         */
        public Builder remotePort(int remotePort) {
            this.remotePort = remotePort;
            return this;
        }

        /**
         * Sets the announced maximum number of incoming streams. See
         * {@link SctpOptions#announcedMaximumIncomingStreams()}.
         *
         * @param announcedMaximumIncomingStreams the announced maximum number of incoming streams,
         *                                        an unsigned 16-bit value
         * @return this builder
         */
        public Builder announcedMaximumIncomingStreams(int announcedMaximumIncomingStreams) {
            this.announcedMaximumIncomingStreams = announcedMaximumIncomingStreams;
            return this;
        }

        /**
         * Sets the announced maximum number of outgoing streams. See
         * {@link SctpOptions#announcedMaximumOutgoingStreams()}.
         *
         * @param announcedMaximumOutgoingStreams the announced maximum number of outgoing streams,
         *                                        an unsigned 16-bit value
         * @return this builder
         */
        public Builder announcedMaximumOutgoingStreams(int announcedMaximumOutgoingStreams) {
            this.announcedMaximumOutgoingStreams = announcedMaximumOutgoingStreams;
            return this;
        }

        /**
         * Sets the maximum SCTP packet size. See {@link SctpOptions#mtu()}.
         *
         * @param mtu the maximum SCTP packet size
         * @return this builder
         */
        public Builder mtu(int mtu) {
            this.mtu = mtu;
            return this;
        }

        /**
         * Sets the largest allowed message payload to be sent. See
         * {@link SctpOptions#maxMessageSize()}.
         *
         * @param maxMessageSize the largest allowed message payload
         * @return this builder
         */
        public Builder maxMessageSize(int maxMessageSize) {
            this.maxMessageSize = maxMessageSize;
            return this;
        }

        /**
         * Sets the largest allowed payload of a received message. See
         * {@link SctpOptions#maxReceivedMessageSize()}.
         *
         * @param maxReceivedMessageSize the largest allowed received message payload
         * @return this builder
         */
        public Builder maxReceivedMessageSize(int maxReceivedMessageSize) {
            this.maxReceivedMessageSize = maxReceivedMessageSize;
            return this;
        }

        /**
         * Sets the default stream priority. See {@link SctpOptions#defaultStreamPriority()}.
         *
         * @param defaultStreamPriority the default stream priority, an unsigned 16-bit value
         * @return this builder
         */
        public Builder defaultStreamPriority(int defaultStreamPriority) {
            this.defaultStreamPriority = defaultStreamPriority;
            return this;
        }

        /**
         * Sets the maximum received window buffer size. See
         * {@link SctpOptions#maxReceiverWindowBufferSize()}.
         *
         * @param maxReceiverWindowBufferSize the maximum received window buffer size
         * @return this builder
         */
        public Builder maxReceiverWindowBufferSize(int maxReceiverWindowBufferSize) {
            this.maxReceiverWindowBufferSize = maxReceiverWindowBufferSize;
            return this;
        }

        /**
         * Sets the send queue total size limit. See {@link SctpOptions#maxSendBufferSize()}.
         *
         * @param maxSendBufferSize the send queue total size limit
         * @return this builder
         */
        public Builder maxSendBufferSize(int maxSendBufferSize) {
            this.maxSendBufferSize = maxSendBufferSize;
            return this;
        }

        /**
         * Sets the per stream send queue size limit. See
         * {@link SctpOptions#perStreamSendQueueLimit()}.
         *
         * @param perStreamSendQueueLimit the per stream send queue size limit
         * @return this builder
         */
        public Builder perStreamSendQueueLimit(int perStreamSendQueueLimit) {
            this.perStreamSendQueueLimit = perStreamSendQueueLimit;
            return this;
        }

        /**
         * Sets the threshold below which the total amount of buffered data triggers
         * {@link SocketEvent.TotalBufferedAmountLow}. See
         * {@link SctpOptions#totalBufferedAmountLowThreshold()}.
         *
         * @param totalBufferedAmountLowThreshold the threshold, in bytes
         * @return this builder
         */
        public Builder totalBufferedAmountLowThreshold(int totalBufferedAmountLowThreshold) {
            this.totalBufferedAmountLowThreshold = totalBufferedAmountLowThreshold;
            return this;
        }

        /**
         * Sets the default per-stream buffered_amount_low threshold. See
         * {@link SctpOptions#defaultStreamBufferedAmountLowThreshold()}.
         *
         * @param defaultStreamBufferedAmountLowThreshold the threshold, in bytes
         * @return this builder
         */
        public Builder defaultStreamBufferedAmountLowThreshold(int defaultStreamBufferedAmountLowThreshold) {
            this.defaultStreamBufferedAmountLowThreshold = defaultStreamBufferedAmountLowThreshold;
            return this;
        }

        /**
         * Sets the max allowed RTT value. See {@link SctpOptions#rttMax()}.
         *
         * @param rttMax the max allowed RTT value
         * @return this builder
         */
        public Builder rttMax(Duration rttMax) {
            this.rttMax = rttMax;
            return this;
        }

        /**
         * Sets the initial RTO value. See {@link SctpOptions#rtoInitial()}.
         *
         * @param rtoInitial the initial RTO value
         * @return this builder
         */
        public Builder rtoInitial(Duration rtoInitial) {
            this.rtoInitial = rtoInitial;
            return this;
        }

        /**
         * Sets the maximum RTO value. See {@link SctpOptions#rtoMax()}.
         *
         * @param rtoMax the maximum RTO value
         * @return this builder
         */
        public Builder rtoMax(Duration rtoMax) {
            this.rtoMax = rtoMax;
            return this;
        }

        /**
         * Sets the minimum RTO value. See {@link SctpOptions#rtoMin()}.
         *
         * @param rtoMin the minimum RTO value
         * @return this builder
         */
        public Builder rtoMin(Duration rtoMin) {
            this.rtoMin = rtoMin;
            return this;
        }

        /**
         * Sets the T1-init timeout. See {@link SctpOptions#t1InitTimeout()}.
         *
         * @param t1InitTimeout the T1-init timeout
         * @return this builder
         */
        public Builder t1InitTimeout(Duration t1InitTimeout) {
            this.t1InitTimeout = t1InitTimeout;
            return this;
        }

        /**
         * Sets the T1-cookie timeout. See {@link SctpOptions#t1CookieTimeout()}.
         *
         * @param t1CookieTimeout the T1-cookie timeout
         * @return this builder
         */
        public Builder t1CookieTimeout(Duration t1CookieTimeout) {
            this.t1CookieTimeout = t1CookieTimeout;
            return this;
        }

        /**
         * Sets the T2-shutdown timeout. See {@link SctpOptions#t2ShutdownTimeout()}.
         *
         * @param t2ShutdownTimeout the T2-shutdown timeout
         * @return this builder
         */
        public Builder t2ShutdownTimeout(Duration t2ShutdownTimeout) {
            this.t2ShutdownTimeout = t2ShutdownTimeout;
            return this;
        }

        /**
         * Sets the upper bound on how large an exponentially backed off timeout can become. See
         * {@link SctpOptions#maxTimerBackoffDuration()}.
         *
         * @param maxTimerBackoffDuration the upper bound on backed off timeouts
         * @return this builder
         * @throws NullPointerException if {@code maxTimerBackoffDuration} is {@code null}
         */
        public Builder maxTimerBackoffDuration(Duration maxTimerBackoffDuration) {
            this.maxTimerBackoffDuration = Optional.of(maxTimerBackoffDuration);
            return this;
        }

        /**
         * Sets the heartbeat interval (on idle connections only). Set to zero to disable. See
         * {@link SctpOptions#heartbeatInterval()}.
         *
         * @param heartbeatInterval the heartbeat interval
         * @return this builder
         */
        public Builder heartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        /**
         * Sets the maximum time when a SACK will be sent from the arrival of an unacknowledged
         * packet. See {@link SctpOptions#delayedAckMaxTimeout()}.
         *
         * @param delayedAckMaxTimeout the maximum delayed ack timeout
         * @return this builder
         */
        public Builder delayedAckMaxTimeout(Duration delayedAckMaxTimeout) {
            this.delayedAckMaxTimeout = delayedAckMaxTimeout;
            return this;
        }

        /**
         * Sets the minimum limit for the measured RTT variance. See
         * {@link SctpOptions#minRttVariance()}.
         *
         * @param minRttVariance the minimum limit for the measured RTT variance
         * @return this builder
         */
        public Builder minRttVariance(Duration minRttVariance) {
            this.minRttVariance = minRttVariance;
            return this;
        }

        /**
         * Sets the initial congestion window size, in number of MTUs. See
         * {@link SctpOptions#cwndMtusInitial()}.
         *
         * @param cwndMtusInitial the initial congestion window size, in number of MTUs
         * @return this builder
         */
        public Builder cwndMtusInitial(int cwndMtusInitial) {
            this.cwndMtusInitial = cwndMtusInitial;
            return this;
        }

        /**
         * Sets the minimum congestion window size, in number of MTUs. See
         * {@link SctpOptions#cwndMtusMin()}.
         *
         * @param cwndMtusMin the minimum congestion window size, in number of MTUs
         * @return this builder
         */
        public Builder cwndMtusMin(int cwndMtusMin) {
            this.cwndMtusMin = cwndMtusMin;
            return this;
        }

        /**
         * Sets the congestion window size, in number of MTUs, at or above which fragmenting large
         * messages into small packets is avoided. See
         * {@link SctpOptions#avoidFragmentationCwndMtus()}.
         *
         * @param avoidFragmentationCwndMtus the threshold, in number of MTUs
         * @return this builder
         */
        public Builder avoidFragmentationCwndMtus(int avoidFragmentationCwndMtus) {
            this.avoidFragmentationCwndMtus = avoidFragmentationCwndMtus;
            return this;
        }

        /**
         * Sets the congestion window size, in number of MTUs, below which sent data chunks ask
         * the receiver for an immediate SACK. See {@link SctpOptions#immediateSackUnderCwndMtus()}.
         *
         * @param immediateSackUnderCwndMtus the threshold, in number of MTUs, or zero to disable
         * @return this builder
         */
        public Builder immediateSackUnderCwndMtus(int immediateSackUnderCwndMtus) {
            this.immediateSackUnderCwndMtus = immediateSackUnderCwndMtus;
            return this;
        }

        /**
         * Sets the number of packets that may be sent at once. See
         * {@link SctpOptions#maxBurst()}.
         *
         * @param maxBurst the number of packets that may be sent at once
         * @return this builder
         */
        public Builder maxBurst(int maxBurst) {
            this.maxBurst = maxBurst;
            return this;
        }

        /**
         * Sets the maximum Data Retransmit Attempts (per DATA chunk). See
         * {@link SctpOptions#maxRetransmissions()}. To remove the limit, build the options and
         * pass {@link OptionalInt#empty()} to the canonical constructor instead.
         *
         * @param maxRetransmissions the retransmission limit
         * @return this builder
         */
        public Builder maxRetransmissions(int maxRetransmissions) {
            this.maxRetransmissions = OptionalInt.of(maxRetransmissions);
            return this;
        }

        /**
         * Sets the maximum INIT retransmission attempts. See
         * {@link SctpOptions#maxInitRetransmits()}. To remove the limit, build the options and
         * pass {@link OptionalInt#empty()} to the canonical constructor instead.
         *
         * @param maxInitRetransmits the INIT retransmission limit
         * @return this builder
         */
        public Builder maxInitRetransmits(int maxInitRetransmits) {
            this.maxInitRetransmits = OptionalInt.of(maxInitRetransmits);
            return this;
        }

        /**
         * Enables or disables the RFC 3758 Partial Reliability Extension. See
         * {@link SctpOptions#enablePartialReliability()}.
         *
         * @param enablePartialReliability whether partial reliability is enabled
         * @return this builder
         */
        public Builder enablePartialReliability(boolean enablePartialReliability) {
            this.enablePartialReliability = enablePartialReliability;
            return this;
        }

        /**
         * Enables or disables RFC 8260 Stream Schedulers and User Message Interleaving. See
         * {@link SctpOptions#enableMessageInterleaving()}.
         *
         * @param enableMessageInterleaving whether message interleaving is enabled
         * @return this builder
         */
        public Builder enableMessageInterleaving(boolean enableMessageInterleaving) {
            this.enableMessageInterleaving = enableMessageInterleaving;
            return this;
        }

        /**
         * Sets whether RTO should be added to the heartbeat interval. See
         * {@link SctpOptions#heartbeatIntervalIncludeRtt()}.
         *
         * @param heartbeatIntervalIncludeRtt whether RTO is added to the heartbeat interval
         * @return this builder
         */
        public Builder heartbeatIntervalIncludeRtt(boolean heartbeatIntervalIncludeRtt) {
            this.heartbeatIntervalIncludeRtt = heartbeatIntervalIncludeRtt;
            return this;
        }

        /**
         * Sets the RFC 9653 zero checksum alternate error detection method. See
         * {@link SctpOptions#zeroChecksumMethod()}.
         *
         * @param zeroChecksumMethod the alternate error detection method
         * @return this builder
         */
        public Builder zeroChecksumMethod(ZeroChecksumMethod zeroChecksumMethod) {
            this.zeroChecksumMethod = zeroChecksumMethod;
            return this;
        }

        /**
         * Sets the implementation whose state cookie signature this socket mints. See
         * {@link SctpOptions#implementation()}.
         *
         * @param implementation the implementation whose cookie signature is minted
         * @return this builder
         */
        public Builder implementation(SctpImplementation implementation) {
            this.implementation = implementation;
            return this;
        }

        /**
         * Enables or disables opt-in wire and event tracing. See
         * {@link SctpOptions#packetLogging()}.
         *
         * @param packetLogging whether packet dumps and event traces are emitted
         * @return this builder
         */
        public Builder packetLogging(boolean packetLogging) {
            this.packetLogging = packetLogging;
            return this;
        }

        /**
         * Enables or disables SCTP packet CRC-32 verification. Must only be used by tests. See
         * {@link SctpOptions#disableChecksumVerification()}.
         *
         * @param disableChecksumVerification whether checksum verification is disabled
         * @return this builder
         */
        public Builder disableChecksumVerification(boolean disableChecksumVerification) {
            this.disableChecksumVerification = disableChecksumVerification;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return the built options
         * @throws NullPointerException     if any reference value was set to {@code null}
         * @throws IllegalArgumentException if any value is out of its documented range
         */
        public SctpOptions build() {
            return new SctpOptions(
                    localPort,
                    remotePort,
                    announcedMaximumIncomingStreams,
                    announcedMaximumOutgoingStreams,
                    mtu,
                    maxMessageSize,
                    maxReceivedMessageSize,
                    defaultStreamPriority,
                    maxReceiverWindowBufferSize,
                    maxSendBufferSize,
                    perStreamSendQueueLimit,
                    totalBufferedAmountLowThreshold,
                    defaultStreamBufferedAmountLowThreshold,
                    rttMax,
                    rtoInitial,
                    rtoMax,
                    rtoMin,
                    t1InitTimeout,
                    t1CookieTimeout,
                    t2ShutdownTimeout,
                    maxTimerBackoffDuration,
                    heartbeatInterval,
                    delayedAckMaxTimeout,
                    minRttVariance,
                    cwndMtusInitial,
                    cwndMtusMin,
                    avoidFragmentationCwndMtus,
                    immediateSackUnderCwndMtus,
                    maxBurst,
                    maxRetransmissions,
                    maxInitRetransmits,
                    enablePartialReliability,
                    enableMessageInterleaving,
                    heartbeatIntervalIncludeRtt,
                    zeroChecksumMethod,
                    implementation,
                    packetLogging,
                    disableChecksumVerification);
        }
    }
}
