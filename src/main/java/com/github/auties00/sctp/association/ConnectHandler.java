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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.SctpImplementation;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.timer.BackoffAlgorithm;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.CookieAckChunk;
import com.github.auties00.sctp.packet.chunk.CookieEchoChunk;
import com.github.auties00.sctp.packet.cause.CookieReceivedWhileShuttingDownErrorCause;
import com.github.auties00.sctp.packet.chunk.ErrorChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.parameter.ForwardTsnSupportedParameter;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.InitAckChunk;
import com.github.auties00.sctp.packet.chunk.InitChunk;
import com.github.auties00.sctp.packet.cause.MissingMandatoryParameterErrorCause;
import com.github.auties00.sctp.packet.cause.ProtocolViolationErrorCause;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import com.github.auties00.sctp.packet.parameter.StateCookieParameter;
import com.github.auties00.sctp.packet.parameter.SupportedExtensionsParameter;
import com.github.auties00.sctp.packet.parameter.ZeroChecksumAcceptableParameter;
import com.github.auties00.sctp.packet.Wire;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * The connection establishment handler: the active-open INIT/COOKIE-ECHO sequence, the
 * passive-open INIT-ACK/COOKIE-ACK responses, and the association restart and collision
 * resolution of
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-5.2">RFC 9260, section 5.2</a>.
 *
 * <p>The handler is constructed once per socket with the shared {@link Association}, on which all
 * mutable state lives; only {@code now} remains an explicit parameter.
 */
final class ConnectHandler {
    private static final System.Logger LOGGER = System.getLogger(ConnectHandler.class.getName());

    /**
     * The lower bound of the random verification tag range, inclusive.
     */
    private static final long MIN_VERIFICATION_TAG = 1;

    /**
     * The upper bound of the random verification tag range, exclusive (the range is half-open, so
     * {@code u32::MAX} itself is never drawn).
     */
    private static final long MAX_VERIFICATION_TAG = 0xFFFF_FFFFL;

    /**
     * The lower bound of the random initial TSN range, inclusive.
     */
    private static final long MIN_INITIAL_TSN = 0;

    /**
     * The upper bound of the random initial TSN range, exclusive (the range is half-open, so
     * {@code u32::MAX} itself is never drawn).
     */
    private static final long MAX_INITIAL_TSN = 0xFFFF_FFFFL;

    private final Association association;

    /**
     * Creates the connection establishment handler of an association.
     *
     * @param association the shared association core
     */
    ConnectHandler(Association association) {
        this.association = association;
    }

    /**
     * Represents the action to take after analyzing the Cookie against the current state.
     * See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.4">RFC 9260,
     * section 5.2.4</a>.
     */
    private enum CookieResolution {
        /**
         * Case A: Peer restarted.
         */
        RESTART_DETECTED,

        /**
         * Case B: Simultaneous INIT.
         */
        SIMULTANEOUS_INIT,

        /**
         * Case C: Late arrival, silently discard.
         */
        DISCARD,

        /**
         * Case D: Tags match, proceed with existing TCB.
         */
        MAINTAIN_EXISTING,

        /**
         * No existing TCB, but tags match. Start new.
         */
        ESTABLISH_NEW,

        /**
         * Tags do not match expected values.
         */
        INVALID_TAG;

        /**
         * Resolves a received cookie against an existing transmission control block.
         *
         * @param header the common header of the packet carrying the COOKIE ECHO chunk
         * @param tcb    the existing transmission control block
         * @param cookie the received state cookie
         * @return the action to take
         */
        static CookieResolution fromTcb(SctpPacket.CommonHeader header,
                                        TransmissionControlBlock tcb,
                                        StateCookie cookie) {
            var vTagMismatch = header.verificationTag() != tcb.myVerificationTag();
            var peerTagMismatch = tcb.peerVerificationTag() != cookie.peerTag();

            // https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.4
            if (vTagMismatch && peerTagMismatch && cookie.tieTag() == tcb.tieTag()) {
                // Case A
                return CookieResolution.RESTART_DETECTED;
            } else if (!vTagMismatch && peerTagMismatch) {
                // Case B
                return CookieResolution.SIMULTANEOUS_INIT;
            } else if (vTagMismatch && !peerTagMismatch && cookie.tieTag() == 0) {
                // Case C
                return CookieResolution.DISCARD;
            } else if (!vTagMismatch && !peerTagMismatch) {
                // Case D
                return CookieResolution.MAINTAIN_EXISTING;
            } else {
                // Fallback for unhandled collisions or mismatching tags
                return CookieResolution.INVALID_TAG;
            }
        }
    }

    /**
     * Initiates the connection procedure: starts the T1-init timer,
     * picks a random initial TSN and verification tag, transitions from
     * {@link State.Closed} to {@link State.CookieWait} and sends the INIT chunk.
     *
     * @param now the current time on the socket's timeline
     */
    void connect(SocketTime now) {
        var t1Init = new BackoffTimer(
                association.options.t1InitTimeout(),
                BackoffAlgorithm.EXPONENTIAL,
                association.options.maxInitRetransmits(),
                association.options.maxTimerBackoffDuration());
        t1Init.start(now);
        var initialTsn = new TransmissionSequenceNumber((int) association.random.nextLong(MIN_INITIAL_TSN, MAX_INITIAL_TSN));
        var verificationTag = (int) association.random.nextLong(MIN_VERIFICATION_TAG, MAX_VERIFICATION_TAG);
        association.state(new State.CookieWait(t1Init, initialTsn, verificationTag));
        sendInit();
    }

    /**
     * Handles a received INIT chunk: responds with an INIT ACK
     * chunk carrying the state cookie, without creating any state (passive open,
     * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-5.1">RFC 9260, section
     * 5.1</a>), also covering initialization collisions and peer restarts.
     *
     * <p>Only the first INIT of a packet is answered.
     *
     * @param chunk the received INIT chunk
     */
    void handleInit(InitChunk chunk) {
        if (!association.claimReply(Association.Reply.INIT_ACK)) {
            return;
        }
        int myVerificationTag;
        TransmissionSequenceNumber myInitialTsn;
        long tieTag;

        switch (association.state()) {
            case State.Closed() -> {
                myInitialTsn = new TransmissionSequenceNumber((int) association.random.nextLong(MIN_INITIAL_TSN, MAX_INITIAL_TSN));
                myVerificationTag = (int) association.random.nextLong(MIN_VERIFICATION_TAG, MAX_VERIFICATION_TAG);
                tieTag = 0;
            }
            // The CookieWait and CookieEchoed arms are deliberately identical.
            case State.CookieWait(_, var initialTsn, var verificationTag) -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.1>:
                //
                //   This usually indicates an initialization collision, i.e., each endpoint is
                //   attempting, at about the same time, to establish an association with the other
                //   endpoint.
                LOGGER.log(System.Logger.Level.DEBUG,
                        "Received Init indicating simultaneous connections");
                myVerificationTag = verificationTag;
                myInitialTsn = initialTsn;
                tieTag = 0;
            }
            case State.CookieEchoed(_, _, var initialTsn, var verificationTag, _) -> {
                LOGGER.log(System.Logger.Level.DEBUG,
                        "Received Init indicating simultaneous connections");
                myVerificationTag = verificationTag;
                myInitialTsn = initialTsn;
                tieTag = 0;
            }
            case State.ShutdownAckSent(_, var tcb) -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-18>:
                //
                //   If an endpoint is in the SHUTDOWN-ACK-SENT state and receives an INIT chunk
                //   (e.g., if the SHUTDOWN COMPLETE chunk was lost) with source and destination
                //   transport addresses (either in the IP addresses or in the INIT chunk) that
                //   belong to this association, it SHOULD discard the INIT chunk and retransmit
                // the   SHUTDOWN ACK chunk.
                association.shutdownHandler.sendShutdownAck(tcb);
                return;
            }
            // The Established, ShutdownPending, ShutdownSent and ShutdownReceived arms are
            // deliberately identical.
            case State.Established(TransmissionControlBlock tcb) -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.2>:
                //
                //   The outbound SCTP packet containing this INIT ACK chunk MUST carry a
                //   Verification Tag value equal to the Initiate Tag found in the unexpected INIT
                //   chunk. And the INIT ACK chunk MUST contain a new Initiate Tag (randomly
                //   generated; see Section 5.3.1). Other parameters for the endpoint SHOULD be
                //   copied from the existing parameters of the association (e.g., number of
                //   outbound streams) into the INIT ACK chunk and cookie.
                //
                // Create a new verification tag, different from the previous one.
                myVerificationTag = (int) association.random.nextLong(MIN_VERIFICATION_TAG, MAX_VERIFICATION_TAG);
                myInitialTsn = tcb.retransmissionQueue().nextTsn().plus(1000000);
                tieTag = tcb.tieTag();
            }
            case State.ShutdownPending(TransmissionControlBlock tcb) -> {
                myVerificationTag = (int) association.random.nextLong(MIN_VERIFICATION_TAG, MAX_VERIFICATION_TAG);
                myInitialTsn = tcb.retransmissionQueue().nextTsn().plus(1000000);
                tieTag = tcb.tieTag();
            }
            case State.ShutdownSent(_, var tcb) -> {
                myVerificationTag = (int) association.random.nextLong(MIN_VERIFICATION_TAG, MAX_VERIFICATION_TAG);
                myInitialTsn = tcb.retransmissionQueue().nextTsn().plus(1000000);
                tieTag = tcb.tieTag();
            }
            case State.ShutdownReceived(TransmissionControlBlock tcb) -> {
                myVerificationTag = (int) association.random.nextLong(MIN_VERIFICATION_TAG, MAX_VERIFICATION_TAG);
                myInitialTsn = tcb.retransmissionQueue().nextTsn().plus(1000000);
                tieTag = tcb.tieTag();
            }
        }

        var capabilities = computeCapabilities(
                association.options,
                chunk.nbrOutboundStreams(),
                chunk.nbrInboundStreams(),
                chunk.parameters());
        var writeChecksum = !capabilities.zeroChecksum();
        var parameters = makeCapabilityParameters(association.options, capabilities.zeroChecksum());
        parameters.add(new StateCookieParameter(
                new StateCookie(
                        chunk.initiateTag(),
                        myVerificationTag,
                        chunk.initialTsn(),
                        myInitialTsn,
                        chunk.aRwnd(),
                        tieTag,
                        capabilities)
                        .serialize(association.options.implementation())));
        var initAck = new InitAckChunk(
                myVerificationTag,
                association.options.maxReceiverWindowBufferSize(),
                association.options.announcedMaximumOutgoingStreams(),
                association.options.announcedMaximumIncomingStreams(),
                myInitialTsn,
                parameters);

        association.events.add(new SocketEvent.SendPacket(
                SctpPacket.builder(
                        chunk.initiateTag(),
                        association.options.localPort(),
                        association.options.remotePort(),
                        association.options.mtu())
                        .writeChecksum(writeChecksum)
                        .add(initAck)
                        .build()));
        association.counters.packetSent();
    }

    /**
     * Handles a received INIT ACK chunk: builds the
     * transmission control block from the negotiated capabilities and transitions from
     * {@link State.CookieWait} to {@link State.CookieEchoed}, sending the COOKIE ECHO chunk. An
     * INIT ACK without a state cookie parameter aborts the association, reporting the missing
     * state cookie parameter to the peer.
     *
     * @param now   the current time on the socket's timeline
     * @param chunk the received INIT ACK chunk
     */
    void handleInitAck(SocketTime now, InitAckChunk chunk) {
        if (!(association.state() instanceof State.CookieWait(_, var initialTsn, var verificationTag))) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.3>:
            //
            //   If an INIT ACK chunk is received by an endpoint in any state other than the
            //   COOKIE-WAIT or CLOSED state, the endpoint SHOULD discard the INIT ACK chunk. An
            //   unexpected INIT ACK chunk usually indicates the processing of an old or duplicated
            //   INIT chunk.
            LOGGER.log(System.Logger.Level.DEBUG, "Received INIT_ACK in unexpected state");
            return;
        }

        var capabilities = computeCapabilities(
                association.options,
                chunk.nbrOutboundStreams(),
                chunk.nbrInboundStreams(),
                chunk.parameters());

        byte[] cookie = null;
        for (var parameter : chunk.parameters()) {
            if (parameter instanceof StateCookieParameter(byte[] c)) {
                cookie = c;
                break;
            }
        }
        if (cookie == null) {
            association.events.add(new SocketEvent.SendPacket(
                    SctpPacket.builder(
                            chunk.initiateTag(),
                            association.options.localPort(),
                            association.options.remotePort(),
                            SctpMath.roundDownTo4(association.options.mtu()))
                            .add(new AbortChunk(false, List.of(
                                    new MissingMandatoryParameterErrorCause(List.of(
                                            StateCookieParameter.TYPE)))))
                            .build()));
            association.counters.packetSent();
            association.internalClose(
                    ErrorKind.PROTOCOL_VIOLATION,
                    "InitAck chunk doesn't contain a cookie");
            return;
        }
        var abortBuilder = SctpPacket.builder(
                chunk.initiateTag(),
                association.options.localPort(),
                association.options.remotePort(),
                association.options.mtu());
        if (!abortBuilder.fits(new CookieEchoChunk(cookie))) {
            // The COOKIE ECHO must reach the peer in one packet (it is the first chunk of the
            // packet it travels in), so a state cookie too large for it cannot be echoed.
            var reason = "State cookie of " + cookie.length + " bytes does not fit in a packet";
            association.events.add(new SocketEvent.SendPacket(
                    abortBuilder
                            .add(new AbortChunk(false, List.of(new ProtocolViolationErrorCause(reason))))
                            .build()));
            association.counters.packetSent();
            association.internalClose(ErrorKind.PROTOCOL_VIOLATION, reason);
            return;
        }

        association.sendQueue.enableMessageInterleaving(capabilities.messageInterleaving());
        association.sendQueue.limitInterleavedMessages(Integer.toUnsignedLong(chunk.aRwnd()));
        var t1Cookie = new BackoffTimer(
                association.options.t1CookieTimeout(),
                BackoffAlgorithm.EXPONENTIAL,
                association.options.maxInitRetransmits(),
                association.options.maxTimerBackoffDuration());
        t1Cookie.start(now);
        association.sendQueue.reset();
        var tieTag = association.random.nextLong();
        var tcb = new TransmissionControlBlock(
                association.options,
                verificationTag,
                initialTsn,
                chunk.initiateTag(),
                chunk.initialTsn(),
                tieTag,
                chunk.aRwnd(),
                capabilities,
                association.events);
        tcb.setPeerImplementation(determineSctpImplementation(
                cookie, association.options.implementation()));
        association.state(new State.CookieEchoed(
                t1Cookie,
                new CookieEchoChunk(cookie),
                initialTsn,
                verificationTag,
                tcb));

        // The connection isn't fully established just yet.
        sendCookieEcho(now);
    }

    /**
     * Handles a received COOKIE ECHO chunk: resolves the
     * cookie against the current state per
     * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.4">RFC 9260, section
     * 5.2.4</a> (restart, simultaneous open, late arrival, duplicate or new association) and,
     * unless the chunk is discarded, responds with a COOKIE ACK chunk bundled with any buffered
     * chunks.
     *
     * @param now    the current time on the socket's timeline
     * @param header the common header of the packet carrying the chunk
     * @param chunk  the received COOKIE ECHO chunk
     */
    void handleCookieEcho(SocketTime now,
                          SctpPacket.CommonHeader header,
                          CookieEchoChunk chunk) {
        if (!association.claimReply(Association.Reply.COOKIE_ECHO)) {
            return;
        }
        StateCookie cookie;
        try {
            cookie = StateCookie.fromBytes(chunk.cookie(), association.options.implementation());
        } catch (StateCookie.ParseException exception) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PARSE_FAILED, exception.getMessage()));
            return;
        }

        CookieResolution resolution;
        var existingTcb = association.tcb();
        if (existingTcb != null) {
            resolution = CookieResolution.fromTcb(header, existingTcb, cookie);
        } else if (header.verificationTag() != cookie.myTag()) {
            resolution = CookieResolution.INVALID_TAG;
        } else {
            resolution = CookieResolution.ESTABLISH_NEW;
        }

        switch (resolution) {
            case DISCARD -> {
                return;
            }
            case INVALID_TAG -> {
                association.events.add(new SocketEvent.Error(
                        ErrorKind.PARSE_FAILED,
                        "Received CookieEcho with invalid verification tag"));
                return;
            }
            case RESTART_DETECTED -> {
                // If the socket is shutting down, reject the restart.
                if (association.state() instanceof State.ShutdownAckSent(_, var tcb)) {
                    var packet = tcb.newPacket()
                            .add(new ShutdownAckChunk())
                            .add(new ErrorChunk(List.of(
                                    new CookieReceivedWhileShuttingDownErrorCause())))
                            .build();

                    association.events.add(new SocketEvent.SendPacket(packet));
                    association.events.add(new SocketEvent.Error(
                            ErrorKind.WRONG_SEQUENCE,
                            "Received COOKIE-ECHO while shutting down"));
                    association.counters.packetSent();
                    return;
                }
                association.events.add(new SocketEvent.ConnectionRestarted());
                establishNewTcb(now, cookie, true);
            }
            case SIMULTANEOUS_INIT -> establishNewTcb(now, cookie, true);
            case ESTABLISH_NEW -> establishNewTcb(now, cookie, false);
            case MAINTAIN_EXISTING -> {
                if (association.state() instanceof State.CookieEchoed(_, _, _, _, var tcb)) {
                    // The new state variant reuses the same TCB reference.
                    association.state(new State.Established(tcb));
                    association.heartbeat.interval.start(now);
                    association.events.add(new SocketEvent.Connected());
                }
            }
        }

        var tcb = association.tcb();
        if (tcb == null) {
            throw new IllegalStateException("unreachable");
        }

        var writeChecksum = !tcb.capabilities().zeroChecksum();
        var b = SctpPacket.builder(
                cookie.peerTag(),
                association.options.localPort(),
                association.options.remotePort(),
                association.options.mtu());
        b.writeChecksum(writeChecksum);
        b.add(new CookieAckChunk());
        association.sendBufferedPacketsWith(now, b);
    }

    /**
     * Handles a received COOKIE ACK chunk: transitions from
     * {@link State.CookieEchoed} to {@link State.Established}, starts the heartbeat timer and
     * emits {@link SocketEvent.Connected}. In any other state, the chunk is silently discarded.
     *
     * @param now the current time on the socket's timeline
     */
    void handleCookieAck(SocketTime now) {
        if (!(association.state() instanceof State.CookieEchoed(_, _, _, _, var tcb))) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.2.5>:
            //
            //   At any state other than COOKIE-ECHOED, an endpoint SHOULD silently discard a
            //   received COOKIE ACK chunk.
            LOGGER.log(System.Logger.Level.DEBUG,
                    "Received COOKIE_ACK not in COOKIE_ECHOED state");
            return;
        }

        // The new state variant reuses the same TCB reference.
        association.state(new State.Established(tcb));

        association.heartbeat.interval.start(now);
        LOGGER.log(System.Logger.Level.DEBUG, "Socket is connected");
        association.events.add(new SocketEvent.Connected());
        association.sendBufferedPackets(now);
    }

    /**
     * Handles the T1-init timer: when the timer expires
     * with restarts remaining, the INIT chunk is retransmitted; when the retransmission limit is
     * reached, the socket is closed with {@link ErrorKind#TOO_MANY_RETRIES}. Must only be called
     * in the {@link State.CookieWait} state.
     *
     * @param now the current time on the socket's timeline
     * @return {@code true} if the timer expired
     */
    boolean handleT1initTimeout(SocketTime now) {
        if (!(association.state() instanceof State.CookieWait(var t1Init, _, _))) {
            throw new IllegalStateException("unreachable");
        }
        if (!t1Init.expire(now)) {
            return false;
        }

        if (t1Init.isRunning()) {
            sendInit();
        } else {
            association.internalClose(ErrorKind.TOO_MANY_RETRIES, "No INIT_ACK received");
        }
        return true;
    }

    /**
     * Handles the T1-cookie timer: when the timer
     * expires with restarts remaining, the COOKIE ECHO chunk is retransmitted; when the
     * retransmission limit is reached, the socket is closed with
     * {@link ErrorKind#TOO_MANY_RETRIES}. Must only be called in the {@link State.CookieEchoed}
     * state.
     *
     * @param now the current time on the socket's timeline
     * @return {@code true} if the timer expired
     */
    boolean handleT1cookieTimeout(SocketTime now) {
        if (!(association.state() instanceof State.CookieEchoed(var t1Cookie, _, _, _, _))) {
            throw new IllegalStateException("unreachable");
        }
        if (!t1Cookie.expire(now)) {
            return false;
        }

        if (!t1Cookie.isRunning()) {
            association.internalClose(ErrorKind.TOO_MANY_RETRIES, "No COOKIE_ACK received");
        } else {
            sendCookieEcho(now);
        }
        return true;
    }

    /**
     * Transitions the socket to Established using the data in the Cookie. If {@code resetQueue}
     * is true, reset message identifiers (used for restarts).
     *
     * @param now        the current time on the socket's timeline
     * @param cookie     the received state cookie
     * @param resetQueue whether the send queue's message identifiers are reset
     */
    private void establishNewTcb(SocketTime now, StateCookie cookie, boolean resetQueue) {
        association.sendQueue.enableMessageInterleaving(cookie.capabilities().messageInterleaving());
        association.sendQueue.limitInterleavedMessages(Integer.toUnsignedLong(cookie.aRwnd()));

        if (resetQueue) {
            association.sendQueue.reset();
        }

        var tieTag = association.random.nextLong();
        var newTcb = new TransmissionControlBlock(
                association.options,
                cookie.myTag(),
                cookie.myInitialTsn(),
                cookie.peerTag(),
                cookie.peerInitialTsn(),
                tieTag,
                cookie.aRwnd(),
                cookie.capabilities(),
                association.events);
        // The detected peer implementation and the RFC 3758 FORWARD-TSN rate limiter are
        // per-peer knowledge (upstream keeps both outside the TCB, where they survive the swap),
        // so a restarted or simultaneously-opened association carries them over from the
        // replaced block.
        var previousTcb = association.tcb();
        if (previousTcb != null) {
            newTcb.setPeerImplementation(previousTcb.peerImplementation());
            newTcb.setLimitForwardTsnUntil(previousTcb.limitForwardTsnUntil());
        }

        association.state(new State.Established(newTcb));
        association.heartbeat.interval.start(now);

        association.events.add(new SocketEvent.Connected());
    }

    /**
     * Sends the INIT chunk of the {@link State.CookieWait} state as a packet with a zero
     * verification tag. Must only be called in the {@link State.CookieWait} state.
     */
    private void sendInit() {
        if (!(association.state() instanceof State.CookieWait(_, var initialTsn, var verificationTag))) {
            throw new IllegalStateException("unreachable");
        }
        var supportZeroChecksum = association.options.zeroChecksumMethod() != ZeroChecksumMethod.NONE;
        association.events.add(new SocketEvent.SendPacket(
                SctpPacket.builder(
                        0,
                        association.options.localPort(),
                        association.options.remotePort(),
                        association.options.mtu())
                        .add(new InitChunk(
                                verificationTag,
                                association.options.maxReceiverWindowBufferSize(),
                                association.options.announcedMaximumOutgoingStreams(),
                                association.options.announcedMaximumIncomingStreams(),
                                initialTsn,
                                makeCapabilityParameters(association.options, supportZeroChecksum)))
                        .build()));
        association.counters.packetSent();
    }

    /**
     * Sends the COOKIE ECHO chunk of the {@link State.CookieEchoed} state, bundled with any
     * buffered chunks the congestion window allows. Must only
     * be called in the {@link State.CookieEchoed} state.
     *
     * @param now the current time on the socket's timeline
     */
    private void sendCookieEcho(SocketTime now) {
        if (!(association.state() instanceof State.CookieEchoed(_, var cookieEcho, _, _, var tcb))) {
            throw new IllegalStateException("unreachable");
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260.html#section-5.1-2.3.2>:
        //
        //   The COOKIE ECHO chunk MAY be bundled with any pending outbound DATA chunks, but it MUST
        //   be the first chunk in the packet [...]
        var builder = SctpPacket.builder(
                tcb.peerVerificationTag(),
                association.options.localPort(),
                association.options.remotePort(),
                association.options.mtu());

        builder.add(cookieEcho);
        association.sendBufferedPacketsWith(now, builder);
    }

    /**
     * Detects the peer's SCTP implementation from the leading magic signature of its serialized
     * state cookie, read as a big-endian u64. The locally configured
     * {@linkplain SctpOptions#implementation() identity} is recognized first, so two sockets
     * sharing the same custom identity detect each other as exactly that value; then the four
     * built-in signatures ({@link SctpImplementation#DCSCTP_JAVA},
     * {@link SctpImplementation#DCSCTP_CPP}, {@link SctpImplementation#DCSCTP_RUST} and
     * {@link SctpImplementation#USRSCTP}) are matched; any other signature is reported as
     * {@link SctpImplementation#UNKNOWN}. Note that a peer configured to masquerade as another
     * implementation mints that implementation's signature and is detected as it: by
     * construction, the cookie prefix is the self-declared identity, not proof of it.
     *
     * @param cookie the peer's serialized state cookie
     * @param local  the locally configured implementation identity
     * @return the detected implementation, or {@link SctpImplementation#UNKNOWN}
     */
    private static SctpImplementation determineSctpImplementation(byte[] cookie,
                                                                  SctpImplementation local) {
        if (cookie.length <= 8) {
            return SctpImplementation.UNKNOWN;
        }
        var signature = Wire.readU64(cookie, 0);
        if (signature == local.cookieSignature()) {
            return local;
        }
        if (signature == SctpImplementation.DCSCTP_JAVA.cookieSignature()) {
            return SctpImplementation.DCSCTP_JAVA;
        }
        if (signature == SctpImplementation.DCSCTP_CPP.cookieSignature()) {
            return SctpImplementation.DCSCTP_CPP;
        }
        if (signature == SctpImplementation.DCSCTP_RUST.cookieSignature()) {
            return SctpImplementation.DCSCTP_RUST;
        }
        if (signature == SctpImplementation.USRSCTP.cookieSignature()) {
            return SctpImplementation.USRSCTP;
        }
        return SctpImplementation.UNKNOWN;
    }

    /**
     * Computes the association's capabilities by intersecting this socket's options with the
     * parameters announced in the peer's INIT or INIT ACK chunk.
     *
     * @param options                the socket options
     * @param peerNbrOutboundStreams the peer's announced number of outbound streams, an unsigned
     *                               16-bit value
     * @param peerNbrInboundStreams  the peer's announced number of inbound streams, an unsigned
     *                               16-bit value
     * @param parameters             the parameters of the received INIT or INIT ACK chunk
     * @return the negotiated capabilities
     */
    private static Capabilities computeCapabilities(SctpOptions options,
                                                    int peerNbrOutboundStreams,
                                                    int peerNbrInboundStreams,
                                                    List<Parameter> parameters) {
        var supported = new LinkedHashSet<Integer>();
        for (var parameter : parameters) {
            // Only the first Supported Extensions parameter is considered.
            if (parameter instanceof SupportedExtensionsParameter(byte[] chunkTypes)) {
                for (var chunkType : chunkTypes) {
                    supported.add(Byte.toUnsignedInt(chunkType));
                }
                break;
            }
        }

        var hasForwardTsnSupportedParameter = false;
        for (var parameter : parameters) {
            if (parameter instanceof ForwardTsnSupportedParameter) {
                hasForwardTsnSupportedParameter = true;
                break;
            }
        }
        var partialReliability = options.enablePartialReliability()
                && (hasForwardTsnSupportedParameter || supported.contains(ForwardTsnChunk.TYPE));

        var messageInterleaving = options.enableMessageInterleaving()
                && supported.contains(IDataChunk.TYPE)
                && supported.contains(IForwardTsnChunk.TYPE);

        var peerZeroChecksum = ZeroChecksumMethod.NONE;
        for (var parameter : parameters) {
            // Only the first Zero Checksum Acceptable parameter is considered.
            if (parameter instanceof ZeroChecksumAcceptableParameter zeroChecksumAcceptable) {
                peerZeroChecksum = zeroChecksumAcceptable.errorDetectionMethod();
                break;
            }
        }
        var zeroChecksum = options.zeroChecksumMethod() != ZeroChecksumMethod.NONE
                && options.zeroChecksumMethod() == peerZeroChecksum;

        return new Capabilities(
                partialReliability,
                messageInterleaving,
                supported.contains(ReConfigChunk.TYPE),
                zeroChecksum,
                Math.min(options.announcedMaximumIncomingStreams(), peerNbrOutboundStreams),
                Math.min(options.announcedMaximumOutgoingStreams(), peerNbrInboundStreams));
    }

    /**
     * Builds the capability parameters announced in this socket's INIT and INIT ACK chunks: the
     * RE-CONFIG chunk type is always supported;
     * partial reliability, message interleaving and zero checksum are announced per the options.
     *
     * @param options             the socket options
     * @param supportZeroChecksum whether the Zero Checksum Acceptable parameter is announced
     * @return the mutable list of capability parameters
     */
    private static List<Parameter> makeCapabilityParameters(SctpOptions options,
                                                            boolean supportZeroChecksum) {
        var result = new ArrayList<Parameter>();
        var chunkTypes = new byte[4];
        var chunkTypesCount = 0;
        chunkTypes[chunkTypesCount++] = (byte) ReConfigChunk.TYPE;

        if (options.enablePartialReliability()) {
            result.add(new ForwardTsnSupportedParameter());
            chunkTypes[chunkTypesCount++] = (byte) ForwardTsnChunk.TYPE;
        }
        if (options.enableMessageInterleaving()) {
            chunkTypes[chunkTypesCount++] = (byte) IDataChunk.TYPE;
            chunkTypes[chunkTypesCount++] = (byte) IForwardTsnChunk.TYPE;
        }
        if (supportZeroChecksum) {
            result.add(new ZeroChecksumAcceptableParameter(options.zeroChecksumMethod()));
        }
        result.add(new SupportedExtensionsParameter(Arrays.copyOf(chunkTypes, chunkTypesCount)));

        return result;
    }
}
