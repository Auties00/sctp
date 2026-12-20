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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.exception.BatchSendException;
import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.exception.SuspendException;
import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.Metrics;
import com.github.auties00.sctp.NegotiatedCapabilities;
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.jfr.PacketReceivedEvent;
import com.github.auties00.sctp.transmit.SendQueue;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.CookieAckChunk;
import com.github.auties00.sctp.packet.chunk.CookieEchoChunk;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ErrorChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatAckChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatRequestChunk;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.InitAckChunk;
import com.github.auties00.sctp.packet.chunk.InitChunk;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownCompleteChunk;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.packet.chunk.UnknownChunk;
import com.github.auties00.sctp.packet.cause.ErrorCause;
import com.github.auties00.sctp.packet.cause.ProtocolViolationErrorCause;
import com.github.auties00.sctp.packet.cause.UnrecognizedChunkErrorCause;
import com.github.auties00.sctp.packet.cause.UserInitiatedAbortErrorCause;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.random.RandomGenerator;
import java.util.stream.Collectors;

/**
 * The sans-I/O SCTP engine, the Java port of the Rust {@code DcSctpSocket}.
 *
 * <p>This is the module-internal entry point that drives the association state machine: callers
 * feed received packets with {@link #handleInput(byte[])}, advance the virtual clock with
 * {@link #advanceTime(SocketTime)}/{@link #pollTimeout()} and drain generated events with
 * {@link #pollEvent()}. The public transport-owning API wraps this class; tests construct it
 * directly to inject a deterministic {@link RandomGenerator} and keep virtual-time control.
 *
 * <p>This class performs no I/O, spawns no threads and never reads the system clock; it performs
 * no synchronization either, so callers must serialize every access to an instance, except
 * {@link #publishedBufferedAmount(StreamId)} and {@link #publishedTotalBufferedAmount()}, which
 * any thread may call at any time.
 */
public final class Socket implements AutoCloseable {
    private static final System.Logger LOGGER = System.getLogger(Socket.class.getName());

    private final String name;
    private final Association association;
    private final boolean packetLogging;

    /**
     * Creates a new socket and wires its {@link Association} core and event sink together.
     *
     * <p>The provided {@code name} is only used for logging to identify this socket. The socket's
     * clock starts at {@link SocketTime#zero()}, the baseline for all time-based operations.
     *
     * <p>When {@link SctpOptions#packetLogging()} is enabled, the event sink is wrapped in a
     * {@link LoggingEventSink} decorator and every received packet is dumped through
     * {@link PacketLogging}; when it is disabled (the default), the plain sink is used directly
     * and no logging code runs on the packet path at all.
     *
     * @param name    the name of the socket, used only for logging
     * @param options the user configurable options
     * @param random  the source of the socket's random material (initial TSN, verification tags,
     *                tie tags)
     */
    public Socket(String name, SctpOptions options, RandomGenerator random) {
        this.name = name;
        this.packetLogging = options.packetLogging();
        if (packetLogging) {
            var events = new LoggingEventSink(new Events(), name);
            this.association = new Association(name, options, events, random);
            events.association(association);
        } else {
            this.association = new Association(name, options, new Events(), random);
        }
    }

    /**
     * Returns the version of this library.
     *
     * <p>The version is read from the module descriptor when the library runs as a named module
     * (the module path), falling back to the {@code Implementation-Version} manifest attribute
     * when it runs from the class path; when neither is available, for example when running from
     * exploded classes, {@code "dev"} is returned.
     *
     * @return the version of this library, or {@code "dev"} if it is unknown
     */
    public static String version() {
        var descriptor = Socket.class.getModule().getDescriptor();
        if (descriptor != null) {
            var moduleVersion = descriptor.rawVersion();
            if (moduleVersion.isPresent()) {
                return moduleVersion.get();
            }
        }
        var pkg = Socket.class.getPackage();
        var version = pkg == null ? null : pkg.getImplementationVersion();
        return version == null ? "dev" : version;
    }

    /**
     * Handles a received ABORT chunk: closes the socket with {@link ErrorKind#PEER_REPORTED} and
     * the joined error causes as the reason. Without an association, the chunk is silently
     * discarded.
     *
     * @param chunk the received ABORT chunk
     */
    private void handleAbort(AbortChunk chunk) {
        if (association.tcb() == null) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.7>:
            //
            //   If an endpoint receives an ABORT chunk with a format error or no TCB is found, it
            //   MUST silently discard it.
            return;
        }
        var reason = chunk.errorCauses().stream()
                .map(Object::toString)
                .collect(Collectors.joining(","));
        association.abortCauseCodes = chunk.errorCauses().stream()
                .map(ErrorCause::codeOf)
                .toList();
        association.internalClose(ErrorKind.PEER_REPORTED, reason);
    }

    /**
     * Returns the association core, for the tests of this package that inspect its state.
     *
     * @return the association core
     */
    Association association() {
        return association;
    }

    /**
     * Returns the error cause codes of the ABORT chunk received from the peer that closed the
     * association, in the order the chunk carried them; empty when no such chunk was received.
     *
     * @return the unmodifiable list of cause codes
     */
    public List<Integer> abortCauseCodes() {
        return association.abortCauseCodes;
    }

    /**
     * Handles a received ERROR chunk: reports the joined error causes as a
     * {@link SocketEvent.Error} with {@link ErrorKind#PEER_REPORTED}. Without an association, the
     * chunk is silently discarded.
     *
     * @param chunk the received ERROR chunk
     */
    private void handleError(ErrorChunk chunk) {
        if (association.tcb() == null) {
            return;
        }
        var message = chunk.errorCauses().stream()
                .map(Object::toString)
                .collect(Collectors.joining(","));
        association.events.add(new SocketEvent.Error(ErrorKind.PEER_REPORTED, message));
    }

    /**
     * Returns the verification tag expected on packets received from the peer: the handshake tag
     * chosen by the local endpoint in the cookie-wait and cookie-echoed states, the tag of the
     * transmission control block in every other state with an association, and zero when the
     * socket is closed.
     *
     * @return the local verification tag, as raw u32 bits
     */
    int verificationTag() {
        return switch (association.state()) {
            case State.Closed _ -> 0;
            case State.CookieWait(_, _, var verificationTag) -> verificationTag;
            case State.CookieEchoed(_, _, _, var verificationTag, _) -> verificationTag;
            case State.Active active -> active.tcb().myVerificationTag();
        };
    }

    /**
     * Validates the verification tag of a received packet, following the rules and exceptions of
     * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-8.5.1">RFC 9260, section
     * 8.5.1</a>: a packet carrying an ABORT or SHUTDOWN COMPLETE chunk may reflect the peer's tag
     * when its T-bit is set (exceptions B and C), a packet carrying a SHUTDOWN ACK chunk is
     * accepted with any tag while no association is established (exception E), a packet whose
     * first chunk is a COOKIE ECHO bypasses the standard checks (exception D), and a zero tag is
     * only valid on a packet carrying a single INIT chunk (exception A). Every other packet must
     * carry {@link #verificationTag()}.
     *
     * @param packet the parsed packet
     * @return true if the packet should be processed, false if it must be dropped
     */
    private boolean validatePacket(SctpPacket packet) {
        var header = packet.commonHeader();
        var myVerificationTag = verificationTag();

        var chunks = packet.chunks();
        if (!chunks.isEmpty()) {
            // ABORT (RFC 9260, Section 8.5.1, exception B).
            for (var chunk : chunks) {
                if (chunk instanceof AbortChunk abort) {
                    // If the T-bit is set, the tag must match the peer's tag, which requires an
                    // active TCB.
                    Integer expectedTag;
                    if (abort.tagReflected()) {
                        var tcb = association.tcb();
                        expectedTag = tcb == null ? null : tcb.peerVerificationTag();
                    } else {
                        expectedTag = myVerificationTag;
                    }
                    if (expectedTag != null && header.verificationTag() == expectedTag) {
                        return true;
                    }
                    association.events.add(new SocketEvent.Error(
                            ErrorKind.PARSE_FAILED,
                            "ABORT chunk verification tag was wrong"));
                    return false;
                }
            }

            // SHUTDOWN COMPLETE (RFC 9260, Section 8.5.1, exception C).
            for (var chunk : chunks) {
                if (chunk instanceof ShutdownCompleteChunk complete) {
                    // See above for explanation for this pattern.
                    Integer expectedTag;
                    if (complete.tagReflected()) {
                        var tcb = association.tcb();
                        expectedTag = tcb == null ? null : tcb.peerVerificationTag();
                    } else {
                        expectedTag = myVerificationTag;
                    }
                    if (expectedTag != null && header.verificationTag() == expectedTag) {
                        return true;
                    }
                    association.events.add(new SocketEvent.Error(
                            ErrorKind.PARSE_FAILED,
                            "SHUTDOWN_COMPLETE chunk verification tag was wrong"));
                    return false;
                }
            }

            // SHUTDOWN ACK (RFC 9260, Section 8.5.1, exception E).
            for (var chunk : chunks) {
                if (chunk instanceof ShutdownAckChunk) {
                    switch (association.state()) {
                        case State.Closed _, State.CookieWait _, State.CookieEchoed _ -> {
                            return true;
                        }
                        default -> {
                        }
                    }
                    if (header.verificationTag() == myVerificationTag) {
                        return true;
                    }
                    association.events.add(new SocketEvent.Error(
                            ErrorKind.PARSE_FAILED,
                            "SHUTDOWN_ACK chunk verification tag was wrong"));
                    return false;
                }
            }

            // COOKIE ECHO Exception (RFC 9260, Section 8.5.1, Exception D):
            // If the packet contains a COOKIE ECHO, it is guaranteed to be the first chunk.
            // Bypass standard verification tag checks to the chunk handler.
            if (chunks.getFirst() instanceof CookieEchoChunk) {
                return true;
            }
        }

        // INIT (RFC 9260, Section 8.5.1, exception A).
        if (header.verificationTag() == 0) {
            if (chunks.size() == 1 && chunks.getFirst() instanceof InitChunk) {
                return true;
            }
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PARSE_FAILED,
                    "Only a single INIT chunk can be present in packets sent on verification_tag = 0"));
            return false;
        }

        // Standard tag validation rule
        if (header.verificationTag() == myVerificationTag) {
            return true;
        }

        association.events.add(new SocketEvent.Error(
                ErrorKind.PARSE_FAILED,
                String.format(
                        Locale.ROOT,
                        "Packet has invalid verification tag: %08x, expected %08x",
                        header.verificationTag(),
                        myVerificationTag)));
        return false;
    }

    /**
     * Handles a chunk of an unrecognized type,
     * honoring the two high bits of the chunk type: bit {@code 0x40} reports the chunk in an ERROR
     * chunk with an 'Unrecognized Chunk Type' error cause, bit {@code 0x80} continues processing
     * the remaining chunks of the packet.
     *
     * @param chunk the unrecognized chunk
     * @return true if the remaining chunks of the packet should be processed
     */
    private boolean handleUnrecognizedChunk(UnknownChunk chunk) {
        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-3.2-3.2.5>:
        //
        //   Chunk Types are encoded such that the highest-order 2 bits specify the action that is
        //   taken if the processing endpoint does not recognize the Chunk Type.
        var typ = chunk.type();
        var reportAsError = (typ & 0x40) != 0;
        var continueProcessing = (typ & 0x80) != 0;
        if (reportAsError) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PARSE_FAILED,
                    "Received " + chunk + ", "));
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-3.2-3.2.6.1.2.2.1>:
            //
            //   [...] report the unrecognized chunk in an ERROR chunk using the 'Unrecognized Chunk
            //   Type' error cause.
            //
            // Only the first such chunk of a packet is reported, and only as much of it as fits
            // one packet: the report must not cost the peer's packet more packets or bytes than
            // it carried. The cause keeps the chunk's header, so the type that was not recognized
            // is still named.
            var tcb = association.tcb();
            if (tcb != null && association.claimReply(Association.Reply.UNRECOGNIZED_CHUNK_ERROR)) {
                var packet = tcb.newPacket();
                // The ERROR chunk header and the cause header take four bytes each
                var room = SctpMath.roundDownTo4(Math.max(0, packet.bytesRemaining() - 8));
                var serialized = new byte[Math.min(chunk.serializedSize(), room)];
                if (serialized.length == chunk.serializedSize()) {
                    chunk.serializeTo(serialized, 0);
                } else {
                    var whole = new byte[chunk.serializedSize()];
                    chunk.serializeTo(whole, 0);
                    System.arraycopy(whole, 0, serialized, 0, serialized.length);
                }
                association.events.add(new SocketEvent.SendPacket(
                        packet.add(new ErrorChunk(List.of(
                                        new UnrecognizedChunkErrorCause(serialized))))
                                .build()));
                association.counters.packetSent();
            }
        }
        return continueProcessing;
    }

    /**
     * Returns the next generated event, if any.
     *
     * @return the next generated event, or an empty optional if none are queued
     */
    public Optional<SocketEvent> pollEvent() {
        return Optional.ofNullable(association.events.nextEvent());
    }

    /**
     * Retrieves the next received message from the incoming message queue.
     *
     * <p>When the socket receives data from the peer, it reassembles it into messages. Once a
     * message is fully reassembled, it's placed in a queue. This method retrieves the first
     * message from that queue.
     *
     * <p>It's recommended to check {@link #messagesReadyCount()} before calling this.
     *
     * @return the next fully reassembled message, or an empty optional if there is none
     */
    public Optional<Message> nextMessage() {
        return Optional.ofNullable(pollMessage());
    }

    /**
     * Retrieves the next received message as {@link #nextMessage()} does, without wrapping it:
     * the form the blocking socket takes every message through, so receiving allocates no
     * optional per message.
     *
     * @return the next fully reassembled message, or {@code null} if there is none
     */
    public Message pollMessage() {
        var tcb = association.tcb();
        return tcb == null ? null : tcb.reassemblyQueue().nextMessage();
    }

    /**
     * Connects the socket. This is an asynchronous operation, and {@link SocketEvent.Connected}
     * will be generated when the connection is established.
     */
    public void connect() {
        if (!(association.state() instanceof State.Closed)) {
            LOGGER.log(System.Logger.Level.WARNING,
                    "Called connect on a socket that is not closed");
            return;
        }
        association.connectHandler.connect(association.now());
    }

    /**
     * To be called when an incoming SCTP packet is to be processed.
     *
     * @param packet the received SCTP packet, which the caller may reuse once the call returns
     */
    public void handleInput(byte[] packet) {
        handleInput(packet, false);
    }

    /**
     * To be called when an incoming SCTP packet is to be processed.
     *
     * @param packet the received SCTP packet
     * @param owned  whether the packet is handed over: the caller never writes to or reuses it
     *               afterwards, so the received user data may reference it without a copy
     */
    public void handleInput(byte[] packet, boolean owned) {
        handleInput(packet, packet.length, owned);
    }

    /**
     * To be called when an incoming SCTP packet is to be processed, from the first {@code length}
     * bytes of {@code packet}; the bytes after them are not part of the packet.
     *
     * @param packet the buffer whose first {@code length} bytes are the received SCTP packet
     * @param length the packet length, at most {@code packet.length}
     * @param owned  whether the buffer is handed over: the caller never writes to or reuses it
     *               afterwards, so the received user data may reference it without a copy
     */
    public void handleInput(byte[] packet, int length, boolean owned) {
        association.counters.packetReceived();
        var now = association.now();
        if (packetLogging) {
            PacketLogging.logPacket(name, now, false, length == packet.length ? packet
                    : java.util.Arrays.copyOf(packet, length));
        }

        SctpPacket parsed;
        try {
            parsed = SctpPacket.fromBytes(packet, length, association.options, owned);
        } catch (PacketParseException exception) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PARSE_FAILED,
                    "Failed to parse SCTP packet"));
            return;
        }

        if (!validatePacket(parsed)) {
            return;
        }

        if (PacketReceivedEvent.enabled()) {
            var event = new PacketReceivedEvent();
            event.size = length;
            event.chunkCount = parsed.chunks().size();
            if (event.shouldCommit()) {
                event.commit();
            }
        }

        association.beginInboundPacket();
        try {
            handleChunks(now, parsed);
        } finally {
            association.endInboundPacket();
        }
    }

    /**
     * Handles the chunks of a received and validated packet, in order, then sends a SACK if one
     * is due. Each kind of reply a chunk asks for is sent at most once for the packet, see
     * {@link Association.Reply}.
     *
     * @param now    the current time on the socket's timeline
     * @param parsed the received packet
     */
    private void handleChunks(SocketTime now, SctpPacket parsed) {
        association.shutdownHandler.maybeSendShutdownOnPacketReceived(now, parsed.chunks());
        // By index: an iterator per received packet is one more object on the receive path
        var received = parsed.chunks();
        chunks:
        for (int index = 0, count = received.size(); index < count; index++) {
            var chunk = received.get(index);
            if (!validateChunk(chunk)) {
                break;
            }
            switch (chunk) {
                case DataChunk(TransmissionSequenceNumber tsn, DataFragment data, boolean immediateAck) ->
                        association.dataHandler.handleData(now, tsn, data, immediateAck);
                case IDataChunk(TransmissionSequenceNumber tsn, DataFragment data, boolean immediateAck) ->
                        association.dataHandler.handleData(now, tsn, data, immediateAck);
                case InitChunk c -> association.connectHandler.handleInit(c);
                case InitAckChunk c -> association.connectHandler.handleInitAck(now, c);
                case SackChunk c -> association.dataHandler.handleSack(now, c);
                case AbortChunk c -> handleAbort(c);
                case ShutdownChunk _ -> association.shutdownHandler.handleShutdown(now);
                case ShutdownAckChunk _ ->
                        association.shutdownHandler.handleShutdownAck(parsed.commonHeader());
                case ErrorChunk c -> handleError(c);
                case CookieEchoChunk c ->
                        association.connectHandler.handleCookieEcho(now, parsed.commonHeader(), c);
                case CookieAckChunk _ -> association.connectHandler.handleCookieAck(now);
                case HeartbeatRequestChunk c ->
                        association.heartbeatHandler.handleHeartbeatReq(c);
                case HeartbeatAckChunk c ->
                        association.heartbeatHandler.handleHeartbeatAck(now, c);
                case ShutdownCompleteChunk c ->
                        association.shutdownHandler.handleShutdownComplete(c);
                case ReConfigChunk c -> association.streamResetHandler.handleReconfig(now, c);
                case ForwardTsnChunk(TransmissionSequenceNumber newCumulativeTsn, List<SkippedStream.ForwardTsn> skippedStreams) ->
                        association.dataHandler.handleForwardTsn(now, newCumulativeTsn, skippedStreams);
                case IForwardTsnChunk(TransmissionSequenceNumber newCumulativeTsn, List<SkippedStream.IForwardTsn> skippedStreams) ->
                        association.dataHandler.handleForwardTsn(now, newCumulativeTsn, skippedStreams);
                case UnknownChunk c -> {
                    if (!handleUnrecognizedChunk(c)) {
                        break chunks;
                    }
                }
            }
        }
        association.dataHandler.maybeSendSack(now);
    }

    /**
     * Checks that a received chunk is one the negotiated capabilities allow, aborting the
     * association with a Protocol Violation error cause and {@link ErrorKind#PROTOCOL_VIOLATION}
     * if it is not: DATA and FORWARD-TSN chunks are not allowed once message interleaving is
     * negotiated, and I-DATA and I-FORWARD-TSN chunks are allowed only then (RFC 8260 sections 2
     * and 2.3.1); FORWARD-TSN and I-FORWARD-TSN chunks are allowed only when partial reliability
     * is negotiated (RFC 3758 section 3.3.1). Without an association every chunk passes.
     *
     * @param chunk the received chunk
     * @return true if the chunk may be handled, false if the association was aborted
     */
    private boolean validateChunk(Chunk chunk) {
        var tcb = association.tcb();
        if (tcb == null) {
            return true;
        }
        var interleaving = tcb.capabilities().messageInterleaving();
        var partialReliability = tcb.capabilities().partialReliability();
        var reason = switch (chunk) {
            case DataChunk _, ForwardTsnChunk _ when interleaving ->
                    "DATA/FORWARD-TSN chunk received when message interleaving is negotiated";
            case IDataChunk _, IForwardTsnChunk _ when !interleaving ->
                    "I-DATA/I-FORWARD-TSN chunk received when message interleaving is not negotiated";
            case ForwardTsnChunk _, IForwardTsnChunk _ when !partialReliability ->
                    "FORWARD-TSN/I-FORWARD-TSN chunk received when partial reliability is not negotiated";
            default -> null;
        };
        if (reason == null) {
            return true;
        }
        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new AbortChunk(false, List.of(new ProtocolViolationErrorCause(reason))))
                        .build()));
        association.counters.packetSent();
        association.internalClose(ErrorKind.PROTOCOL_VIOLATION, reason);
        return false;
    }

    /**
     * Advances the internal clock to a specific point in the socket's lifetime.
     *
     * <p>The {@code now} parameter represents the absolute time on the socket's internal timeline
     * and must be derived from the time elapsed since the socket was created.
     *
     * <p>Time should always move forward. If you provide a {@code now} value that is older than a
     * previous call (meaning time went backwards), the operation is safe but ignored, and the
     * internal clock remains unchanged.
     *
     * <p>This method triggers any timers scheduled to expire at or before {@code now}. Even if no
     * timers expire, calling this method updates the socket's internal current time. This updated
     * time is used as the start time for any new timers created during subsequent API calls, such
     * as sending data.
     *
     * <p>You should call this method whenever the external system clock advances. Specifically,
     * it must be called when the system clock reaches the time returned by {@link #pollTimeout()}.
     * It is also recommended to call it before invoking other methods, like
     * {@link #handleInput(byte[])} or {@link #send(Message, SendOptions)}, if significant time
     * has passed, ensuring that internal timestamps remain accurate.
     *
     * @param now the absolute time on the socket's internal timeline to advance to
     */
    public void advanceTime(SocketTime now) {
        if (now.compareTo(association.now()) < 0) {
            // Time is not allowed to go backwards.
            return;
        }
        association.now(now);
        var expiredTimers = switch (association.state()) {
            case State.Closed _ -> false;
            case State.CookieWait(var t1Init, _, _) -> {
                assert t1Init.isRunning();
                yield association.connectHandler.handleT1initTimeout(now);
            }
            case State.CookieEchoed(var t1Cookie, _, _, _, var tcb) -> {
                // NOTE: Only let the t1-cookie timer drive retransmissions.
                assert t1Cookie.isRunning();
                var ackTimerExpired = tcb.dataTracker().handleTimeout(now);
                var t1TimerExpired = association.connectHandler.handleT1cookieTimeout(now);
                yield ackTimerExpired || t1TimerExpired;
            }
            case State.Active active -> handleTcbTimeouts(active.tcb(), now);
        };
        if (!expiredTimers) {
            return;
        }
        var tcb = association.tcb();
        if (tcb != null) {
            if (association.transmissionErrorCounter.isExhausted()) {
                association.events.add(new SocketEvent.SendPacket(
                        tcb.newPacket()
                                .add(new AbortChunk(false, List.of(new UserInitiatedAbortErrorCause(
                                        "Too many retransmissions"))))
                                .build()));
                association.counters.packetSent();
                association.internalClose(ErrorKind.TOO_MANY_RETRIES, "Too many retransmissions");
                return;
            }

            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.1-2.3.2>:
            //
            //   [...] until the COOKIE ACK chunk is returned, the sender MUST NOT send any other
            //   packets to the peer.
            if (!(association.state() instanceof State.CookieEchoed)) {
                association.sendBufferedPackets(now);
            }
        }
    }

    /**
     * Handles the timers of a TCB-bearing state in {@link #advanceTime(SocketTime)}: the
     * delayed-ack timer, the T3-RTX timer (incrementing the transmission error counter on
     * expiry) and the heartbeat, reconfig and T2-shutdown timers, in that exact order.
     *
     * @param tcb the transmission control block of the current state
     * @param now the current time on the socket's timeline
     * @return true if any timer expired
     */
    private boolean handleTcbTimeouts(TransmissionControlBlock tcb, SocketTime now) {
        var ackTimerExpired = tcb.dataTracker().handleTimeout(now);

        var rtxTimerExpired = tcb.retransmissionQueue().handleTimeout(now);
        if (rtxTimerExpired) {
            association.transmissionErrorCounter.increment();
        }

        var heartbeatTimerExpired = association.heartbeatHandler.handleHeartbeatTimeouts(now);
        var reconfigTimerExpired = association.streamResetHandler.handleReconfigTimeout(now);
        var shutdownTimerExpired = association.shutdownHandler.handleT2ShutdownTimeout(now);

        return ackTimerExpired
                || rtxTimerExpired
                || heartbeatTimerExpired
                || reconfigTimerExpired
                || shutdownTimerExpired;
    }

    /**
     * Returns the next absolute time on the socket's timeline when a timer expires.
     *
     * <p>This value is monotonic and will never be earlier than the {@code now} parameter passed
     * to the last {@link #advanceTime(SocketTime)} call. If a timer is overdue or due
     * immediately, the current internal socket time is returned to ensure immediate processing.
     *
     * <p>The return value can change as a consequence of calling any mutating method on the
     * socket. For example, receiving a packet might stop a retransmission timer, effectively
     * removing or pushing back the timeout. Therefore, the driving loop should consider this
     * value invalidated after performing other operations on the socket.
     *
     * @return the next timer expiry, or {@link SocketTime#infiniteFuture()} if there are no
     *         active timers
     */
    public SocketTime pollTimeout() {
        var timeout = switch (association.state()) {
            case State.Closed _ -> null; // None
            case State.CookieWait(var t1Init, _, _) -> {
                assert t1Init.isRunning();
                yield t1Init.nextExpiry();
            }
            case State.CookieEchoed(var t1Cookie, _, _, _, _) -> {
                assert t1Cookie.isRunning();
                yield t1Cookie.nextExpiry();
            }
            case State.Active active -> nextTcbTimeout(active.tcb());
        };

        // Ensure that already expired timers don't return a socket time in the past.
        if (timeout == null) {
            return SocketTime.infiniteFuture();
        }
        var currentTime = association.now();
        return timeout.compareTo(currentTime) >= 0 ? timeout : currentTime;
    }

    /**
     * Folds the active timers of a TCB-bearing state into the earliest expiry.
     *
     * @param tcb the transmission control block of the current state
     * @return the earliest expiry, or {@code null} if no timer is active ({@code None})
     */
    private SocketTime nextTcbTimeout(TransmissionControlBlock tcb) {
        var timeout = tcb.retransmissionQueue().nextTimeout();
        timeout = closestTimeout(timeout, tcb.reconfigTimer().nextExpiry());
        timeout = closestTimeout(timeout, tcb.dataTracker().nextTimeout());
        timeout = closestTimeout(timeout, association.heartbeat.interval.nextExpiry());
        timeout = closestTimeout(timeout, association.heartbeat.timeout.nextExpiry());
        if (association.state() instanceof State.ShutdownSent(var t2Shutdown, _)) {
            timeout = closestTimeout(timeout, t2Shutdown.nextExpiry());
        } else if (association.state() instanceof State.ShutdownAckSent(var t2Shutdown, _)) {
            timeout = closestTimeout(timeout, t2Shutdown.nextExpiry());
        }
        return timeout;
    }

    /**
     * Returns the earlier of two nullable timeouts ({@code null} means no timeout).
     *
     * @param a the first timeout, or {@code null}
     * @param b the second timeout, or {@code null}
     * @return the earlier timeout, or {@code null} if both are {@code null}
     */
    private static SocketTime closestTimeout(SocketTime a, SocketTime b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return a.compareTo(b) <= 0 ? a : b;
    }

    /**
     * Gracefully shutdowns the socket and sends all outstanding data. This is an asynchronous
     * operation and an event will be dispatched on success.
     */
    public void shutdown() {
        association.shutdownHandler.shutdown(association.now());
    }

    /**
     * Closes the connection non-gracefully. Will send ABORT if the connection is not already
     * closed. No events will be emitted when this method has returned.
     *
     * <p>This method never throws.
     */
    @Override
    public void close() {
        if (!(association.state() instanceof State.Closed)) {
            var tcb = association.tcb();
            if (tcb != null) {
                association.events.add(new SocketEvent.SendPacket(
                        tcb.newPacket()
                                .add(new AbortChunk(false, List.of(new UserInitiatedAbortErrorCause(
                                        "Close called"))))
                                .build()));
                association.counters.packetSent();
            }
            association.internalClose();
        }
    }

    /**
     * Returns the socket state.
     *
     * @return the socket state
     */
    public SocketState state() {
        return switch (association.state()) {
            case State.Closed _ -> SocketState.CLOSED;
            case State.CookieWait _, State.CookieEchoed _ -> SocketState.CONNECTING;
            case State.Established _ -> SocketState.CONNECTED;
            case State.ShutdownPending _, State.ShutdownSent _,
                 State.ShutdownReceived _, State.ShutdownAckSent _ -> SocketState.SHUTTING_DOWN;
        };
    }

    /**
     * Returns the number of fully reassembled messages waiting in the incoming message queue.
     * These messages can be retrieved by calling {@link #nextMessage()}.
     *
     * @return the number of messages ready to be retrieved
     */
    public int messagesReadyCount() {
        var tcb = association.tcb();
        if (tcb == null) {
            return 0;
        }
        return tcb.reassemblyQueue().messagesReadyCount();
    }

    /**
     * Returns the user configurable options of this socket.
     *
     * @return the options of this socket
     */
    public SctpOptions options() {
        return association.options;
    }

    /**
     * Updates the {@link SctpOptions#maxMessageSize()} option.
     *
     * @param maxMessageSize the new largest allowed message payload to be sent, in bytes
     */
    public void setMaxMessageSize(int maxMessageSize) {
        // The options record is immutable: replace it with an updated copy.
        association.options = association.options.toBuilder().maxMessageSize(maxMessageSize).build();
    }

    /**
     * Sets the priority of an outgoing stream. The initial value, when not set, is
     * {@link SctpOptions#defaultStreamPriority()}.
     *
     * @param streamId the outgoing stream
     * @param priority the new priority, an unsigned 16-bit value
     * @throws IllegalArgumentException if {@code priority} is outside the unsigned 16-bit range
     */
    public void setStreamPriority(StreamId streamId, int priority) {
        association.sendQueue.setPriority(streamId, priority);
    }

    /**
     * Returns the currently set priority for an outgoing stream. The initial value, when not
     * set, is {@link SctpOptions#defaultStreamPriority()}.
     *
     * @param streamId the outgoing stream
     * @return the priority of the stream, an unsigned 16-bit value
     */
    public int streamPriority(StreamId streamId) {
        return association.sendQueue.priority(streamId);
    }

    /**
     * Sends the message {@code message} using the provided send options.
     *
     * <p>This will perform synchronous validation (size, queue limits). Asynchronous transmission
     * errors (timeouts etc) are reported via {@link SocketEvent.Error}.
     *
     * <p>The association does not have to be established before calling this method. If it's
     * called before there is an established association, the message will be queued.
     *
     * @param message the message to send
     * @param options the send options
     * @throws SendException if the message fails synchronous validation and cannot be enqueued
     */
    public void send(Message message, SendOptions options) throws SendException {
        association.dataHandler.validateSend(message, options);

        var now = association.now();
        association.counters.messageSent();
        association.sendQueue.add(now, message, options);
        association.sendBufferedPackets(now);
    }

    /**
     * Sends the messages {@code messages} using the provided send options.
     *
     * <p>Sending messages is an asynchronous operation, and the {@link SocketEvent.Error} event
     * may be generated to indicate any errors in sending the message.
     *
     * <p>This has identical semantics to {@link #send(Message, SendOptions)}, except that it may
     * coalesce many messages into a single SCTP packet if they would fit.
     *
     * <p>The method returns normally only if ALL messages were successfully enqueued; the thrown
     * {@link BatchSendException} contains the indices and errors of failed messages. Note that
     * this does not stop at the first error; it attempts to enqueue all messages.
     *
     * @param messages the messages to send
     * @param options  the send options, applied to every message
     * @throws BatchSendException if one or more messages could not be enqueued
     */
    public void sendMany(List<Message> messages, SendOptions options) throws BatchSendException {
        var now = association.now();
        var errors = new ArrayList<BatchSendException.Failure>();
        for (var idx = 0; idx < messages.size(); idx++) {
            var message = messages.get(idx);
            try {
                association.dataHandler.validateSend(message, options);
                association.counters.messageSent();
                association.sendQueue.add(now, message, options);
            } catch (SendException exception) {
                errors.add(new BatchSendException.Failure(idx, message, exception));
            }
        }

        association.sendBufferedPackets(now);
        if (!errors.isEmpty()) {
            throw new BatchSendException(errors);
        }
    }

    /**
     * Starts a streaming send: an outgoing message whose payload is not known upfront but is
     * pushed incrementally with {@link #pushStreamingSend(SendQueue.StreamingMessage, byte[])}
     * and completed with {@link #finishStreamingSend(SendQueue.StreamingMessage, byte[])}.
     * Fragments are produced and sent as bytes become available, so the memory held by the
     * socket stays bounded by the push rate instead of the message size.
     *
     * <p>Unlike {@link #send(Message, SendOptions)}, a streaming send requires an established
     * association: a producer failure mid-message can only be recovered from by abandoning the
     * message through the partial-reliability machinery (RFC 3758), so the peer's support for it
     * must already be negotiated. If the producer fails, call
     * {@link #abandonStreamingSend(SendQueue.StreamingMessage)}.
     *
     * @param streamId        the stream to send the message on
     * @param payloadProtocol the payload protocol identifier of the message
     * @param options         the send options; the lifetime and retransmission limits apply as
     *                        usual
     * @return the handle used to push the message's payload
     * @throws SendException                 if the socket is shutting down
     * @throws IllegalStateException         if the association is not established
     * @throws UnsupportedOperationException if the peer does not support the RFC 3758 Partial
     *                                       Reliability Extension
     */
    public SendQueue.StreamingMessage startStreamingSend(StreamId streamId,
                                                         PayloadProtocolId payloadProtocol,
                                                         SendOptions options) throws SendException {
        switch (association.state()) {
            case State.ShutdownPending _, State.ShutdownSent _,
                 State.ShutdownReceived _, State.ShutdownAckSent _ ->
                    throw new SendException.ShuttingDown();
            case State.Established established -> {
                if (!established.tcb().capabilities().partialReliability()) {
                    throw new UnsupportedOperationException(
                            "peer does not support the RFC 3758 Partial Reliability Extension, "
                                    + "which streaming sends require to abandon failed messages");
                }
            }
            default -> throw new IllegalStateException(
                    "streaming sends require an established association");
        }
        association.counters.messageSent();
        return association.sendQueue.addStreaming(
                association.now(), streamId, payloadProtocol, options);
    }

    /**
     * Pushes payload bytes into a streaming send and transmits as much of them as the congestion
     * and receiver windows allow. The bytes are taken over by the socket and must not be modified
     * by the caller afterwards.
     *
     * <p>If the message is no longer enqueued (it expired, or its stream was reset or the
     * connection restarted), the bytes are silently dropped; observe
     * {@link SendQueue.StreamingMessage#isActive()} to stop producing early.
     *
     * @param message the handle returned by
     *                {@link #startStreamingSend(StreamId, PayloadProtocolId, SendOptions)}
     * @param chunk   the bytes to append; taken over by the socket
     * @throws SendException if the socket started shutting down
     *                       ({@link SendException.ShuttingDown}) or accepting the bytes would
     *                       grow the message beyond the configured {@code maxMessageSize}
     *                       ({@link SendException.MessageTooLarge}); either way the message is
     *                       abandoned before throwing
     */
    public void pushStreamingSend(SendQueue.StreamingMessage message, byte[] chunk)
            throws SendException {
        checkStreamingSendState(message);
        checkStreamingSendSize(message, chunk.length);
        if (association.sendQueue.pushStreaming(message, chunk)) {
            association.sendBufferedPackets(association.now());
        }
    }

    /**
     * Completes a streaming send with its final payload bytes and transmits as much of the
     * remaining message as the congestion and receiver windows allow. The final fragment carries
     * the "ending" flag that lets the receiver assemble and deliver the message.
     *
     * @param message    the handle returned by
     *                   {@link #startStreamingSend(StreamId, PayloadProtocolId, SendOptions)}
     * @param finalChunk the final bytes of the message; taken over by the socket. Must not be
     *                   empty unless nothing was pushed at all, as a DATA chunk must carry at
     *                   least one payload byte
     * @throws SendException            if the socket started shutting down
     *                                  ({@link SendException.ShuttingDown}), nothing was pushed
     *                                  and {@code finalChunk} is empty
     *                                  ({@link SendException.EmptyPayload}), or the final
     *                                  bytes would grow the message beyond the configured
     *                                  {@code maxMessageSize}; the message is abandoned before
     *                                  throwing
     * @throws IllegalArgumentException if {@code finalChunk} is empty but bytes were pushed
     *                                  before, as the ending fragment cannot be empty
     */
    public void finishStreamingSend(SendQueue.StreamingMessage message, byte[] finalChunk)
            throws SendException {
        checkStreamingSendState(message);
        if (finalChunk.length == 0 && message.totalPushedBytes() == 0) {
            association.sendQueue.abandonStreaming(message);
            throw new SendException.EmptyPayload();
        }
        checkStreamingSendSize(message, finalChunk.length);
        if (association.sendQueue.finishStreaming(message, finalChunk)) {
            association.sendBufferedPackets(association.now());
        }
    }

    /**
     * Rejects a streaming push once the socket has started shutting down, abandoning the
     * message: <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-9.2">RFC 9260,
     * section 9.2</a> forbids accepting new user data after shutdown is initiated, and without
     * this check a push racing a shutdown could put a fresh DATA chunk on the wire after the
     * SHUTDOWN chunk. Mirrors the {@code validateSend} check of the regular send path.
     *
     * @param message the streaming message
     * @throws SendException if the socket is shutting down
     */
    private void checkStreamingSendState(SendQueue.StreamingMessage message)
            throws SendException {
        switch (association.state()) {
            case State.ShutdownPending _, State.ShutdownSent _,
                 State.ShutdownReceived _, State.ShutdownAckSent _ -> {
                abandonStreamingSend(message);
                throw new SendException.ShuttingDown();
            }
            default -> {
            }
        }
    }

    /**
     * Rejects a push that would grow a streaming message beyond {@code maxMessageSize},
     * abandoning the message, exactly as {@link #send(Message, SendOptions)} rejects an
     * oversized message upfront.
     *
     * @param message the streaming message
     * @param length  the size of the incoming chunk, in bytes
     * @throws SendException if the size limit would be exceeded
     */
    private void checkStreamingSendSize(SendQueue.StreamingMessage message, int length)
            throws SendException {
        var maxMessageSize = association.options.maxMessageSize();
        if (message.totalPushedBytes() + length > maxMessageSize) {
            abandonStreamingSend(message);
            var total = Math.min(Integer.MAX_VALUE, message.totalPushedBytes() + length);
            throw new SendException.MessageTooLarge((int) total, maxMessageSize);
        }
    }

    /**
     * Abandons a streaming send, for example because its producer failed mid-message. The
     * message is removed from the send queue, and, reusing the machinery that abandons expired
     * messages, every fragment already handed to the retransmission queue is abandoned so that
     * a FORWARD-TSN tells the receiver to skip the unfinished message. Does nothing if the
     * message already completed or was already removed.
     *
     * @param message the handle returned by
     *                {@link #startStreamingSend(StreamId, PayloadProtocolId, SendOptions)}
     */
    public void abandonStreamingSend(SendQueue.StreamingMessage message) {
        if (!message.isActive()) {
            return;
        }
        association.sendQueue.abandonStreaming(message);
        if (message.hasProducedFragments()) {
            var tcb = association.tcb();
            if (tcb != null) {
                tcb.retransmissionQueue().abandonMessage(
                        message.messageId(),
                        message.streamKey(),
                        message.streamSequenceNumber(),
                        message.wireMessageId());
                association.sendBufferedPackets(association.now());
            }
        }
    }

    /**
     * Returns the total number of bytes of data currently queued to be sent, across all streams.
     *
     * @return the total number of queued bytes
     */
    public int totalBufferedAmount() {
        return association.sendQueue.totalBufferedAmount();
    }

    /**
     * Resets outgoing streams.
     *
     * <p>This is an asynchronous operation, and the results will be notified using
     * {@link SocketEvent.StreamsResetPerformed} on success and
     * {@link SocketEvent.StreamsResetFailed} on failure. Note that only outgoing streams can be
     * reset.
     *
     * <p>When it's known that the peer has reset its own outgoing streams,
     * {@link SocketEvent.IncomingStreamsReset} is generated.
     *
     * <p>Note that resetting a stream will also remove all queued messages on those streams, but
     * will ensure that the currently transmitted message (if any) is fully sent before closing
     * the stream.
     *
     * <p>Resetting streams can only be done on an established association that supports stream
     * resetting.
     *
     * @param outgoingStreams the outgoing streams to reset
     * @throws ResetStreamsException if the socket is not connected or the peer does not support
     *                               stream resetting
     */
    public void resetStreams(List<StreamId> outgoingStreams) throws ResetStreamsException {
        association.streamResetHandler.resetStreams(association.now(), outgoingStreams);
    }

    /**
     * Returns the number of bytes of data currently queued to be sent on a given stream.
     *
     * @param streamId the stream to query
     * @return the number of queued bytes
     */
    public int bufferedAmount(StreamId streamId) {
        return association.sendQueue.bufferedAmount(streamId);
    }

    /**
     * Returns the number of bytes of data currently queued to be sent on a given stream, as
     * {@link #bufferedAmount(StreamId)} does, from any thread and without the serialization every
     * other call needs: the amount the thread driving the socket last stored.
     *
     * @param streamId the stream to query
     * @return the number of queued bytes
     */
    public int publishedBufferedAmount(StreamId streamId) {
        return association.sendQueue.publishedBufferedAmount(streamId);
    }

    /**
     * Returns the total number of bytes of data currently queued to be sent, as
     * {@link #totalBufferedAmount()} does, from any thread and without the serialization every
     * other call needs: the amount the thread driving the socket last stored.
     *
     * @return the total number of queued bytes
     */
    public int publishedTotalBufferedAmount() {
        return association.sendQueue.publishedTotalBufferedAmount();
    }

    /**
     * Returns the number of buffered outgoing bytes that is considered "low" for a given stream.
     * Also see {@link #setBufferedAmountLowThreshold(StreamId, int)}.
     *
     * @param streamId the stream to query
     * @return the threshold, in bytes
     */
    public int bufferedAmountLowThreshold(StreamId streamId) {
        return association.sendQueue.bufferedAmountLowThreshold(streamId);
    }

    /**
     * Specifies the number of bytes of buffered outgoing data that is considered "low" for a
     * given stream, which will trigger a {@link SocketEvent.BufferedAmountLow} event. The default
     * value is {@link SctpOptions#defaultStreamBufferedAmountLowThreshold()} (zero by default).
     *
     * @param streamId the stream to configure
     * @param bytes    the new threshold, in bytes
     */
    public void setBufferedAmountLowThreshold(StreamId streamId, int bytes) {
        association.sendQueue.setBufferedAmountLowThreshold(streamId, bytes);
    }

    /**
     * Retrieves the latest metrics.
     *
     * <p>Returns an empty optional if the socket is not fully connected. Note that metrics are
     * not guaranteed to be carried over if this socket is handed over by calling
     * {@link #handoverStateAndClose()}.
     *
     * @return the latest metrics, or an empty optional if the socket is not fully connected
     */
    public Optional<Metrics> metrics() {
        var tcb = association.tcb();
        if (tcb == null) {
            return Optional.empty();
        }

        var packetPayloadSize =
                association.options.mtu() - SctpPacket.COMMON_HEADER_SIZE - DataChunk.HEADER_SIZE;
        return Optional.of(new Metrics(
                association.counters.sentPackets(),
                association.counters.sentMessages(),
                tcb.retransmissionQueue().rtxPacketsCount(),
                tcb.retransmissionQueue().rtxBytesCount(),
                (int) tcb.retransmissionQueue().cwnd(),
                tcb.rto().srtt(),
                tcb.retransmissionQueue().unackedItems()
                        + Math.ceilDiv(association.sendQueue.totalBufferedAmount(), packetPayloadSize),
                association.counters.receivedPackets(),
                tcb.reassemblyQueue().rxMessagesCount(),
                // Truncate rwnd to its low 32 bits, kept unsigned
                Integer.toUnsignedLong((int) tcb.retransmissionQueue().rwnd())));
    }

    /**
     * Retrieves the capabilities negotiated with the peer during connection establishment.
     *
     * <p>Returns an empty optional if the socket is not fully connected.
     *
     * @return the negotiated capabilities, or an empty optional if the socket is not fully
     *         connected
     */
    public Optional<NegotiatedCapabilities> capabilities() {
        var tcb = association.tcb();
        if (tcb == null) {
            return Optional.empty();
        }

        var capabilities = tcb.capabilities();
        return Optional.of(new NegotiatedCapabilities(
                capabilities.negotiatedMaximumIncomingStreams(),
                capabilities.negotiatedMaximumOutgoingStreams(),
                capabilities.messageInterleaving(),
                capabilities.zeroChecksum(),
                tcb.peerImplementation()));
    }

    /**
     * Indicates if the socket can be snapshotted by calling {@link #handoverStateAndClose()}.
     * The return value is invalidated by a call to any method that mutates the socket.
     *
     * @return the socket's handover readiness
     */
    public HandoverReadiness handoverReadiness() {
        return switch (association.state()) {
            case State.Closed _ -> HandoverReadiness.READY;
            case State.Established(TransmissionControlBlock tcb) ->
                    association.sendQueue.handoverReadiness().or(tcb.handoverReadiness());
            default -> HandoverReadiness.WRONG_CONNECTION_STATE;
        };
    }

    /**
     * Puts this socket to the state in which the original socket was when its
     * {@link SuspendedAssociation} was captured by {@link #handoverStateAndClose()}.
     *
     * <p>Restoring is allowed only on a closed socket. {@link SocketEvent.Connected} will be
     * generated if a connected socket state is restored.
     *
     * @param state the snapshot to restore from
     * @throws IllegalStateException if this socket is not closed
     */
    public void restoreFromState(SuspendedAssociation state) {
        if (!(association.state() instanceof State.Closed)) {
            throw new IllegalStateException("cannot restore state: socket is not closed");
        }
        if (state.socketState() == SuspendedAssociation.State.CLOSED) {
            // Nothing to do.
            return;
        }

        association.sendQueue.restoreFromState(state);

        var capabilities = new Capabilities(
                state.capabilities().partialReliability(),
                state.capabilities().messageInterleaving(),
                state.capabilities().reconfig(),
                state.capabilities().zeroChecksum(),
                state.capabilities().negotiatedMaximumIncomingStreams(),
                state.capabilities().negotiatedMaximumOutgoingStreams());
        var tcb = new TransmissionControlBlock(
                association.options,
                (int) state.myVerificationTag(),
                new TransmissionSequenceNumber((int) state.myInitialTsn()),
                (int) state.peerVerificationTag(),
                new TransmissionSequenceNumber((int) state.peerInitialTsn()),
                state.tieTag(),
                /* aRwnd */ 0,
                capabilities,
                association.events);
        tcb.restoreFromState(state);

        association.state(new State.Established(tcb));
        association.events.add(new SocketEvent.Connected());
    }

    /**
     * Collects a snapshot of the socket state that can be used to reconstruct this socket in
     * another process.
     *
     * <p>On success, this socket object is closed synchronously, and no more events will be
     * emitted after this method has returned. {@link SocketEvent.Closed} will be generated on
     * success.
     *
     * @return the snapshot of the socket state
     * @throws SuspendException if the socket is not in a ready state for handover, see
     *                          {@link #handoverReadiness()}; the sealed subtype identifies the
     *                          highest-priority blocking category and the message lists every
     *                          precise blocking reason
     */
    public SuspendedAssociation handoverStateAndClose() throws SuspendException {
        var readiness = handoverReadiness();
        if (!readiness.isReady()) {
            throw suspendException(readiness);
        }

        var handoverState = emptyHandoverState(SuspendedAssociation.State.CLOSED);

        if (association.state() instanceof State.Established(TransmissionControlBlock tcb)) {
            handoverState = emptyHandoverState(SuspendedAssociation.State.CONNECTED);
            handoverState = association.sendQueue.addToHandoverState(handoverState);
            handoverState = tcb.addToHandoverState(handoverState);
            association.events.add(new SocketEvent.Closed());
            association.state(new State.Closed());
        }
        return handoverState;
    }

    /**
     * Maps a not-ready handover readiness to the {@link SuspendException} subtype of its
     * highest-priority blocking category, checked in the fixed order
     * {@link SuspendException.NotConnected}, {@link SuspendException.SendQueueNotEmpty},
     * {@link SuspendException.DataInFlight}, {@link SuspendException.ReceiveIncomplete},
     * {@link SuspendException.StreamResetPending}. The exception message lists every precise
     * reason set in the readiness mask.
     *
     * @param readiness the not-ready readiness mask
     * @return the exception for the caller to throw
     */
    private static SuspendException suspendException(HandoverReadiness readiness) {
        return suspendException(readiness, null);
    }

    /**
     * Maps the blocking conditions of a suspend attempt to the {@link SuspendException} subtype
     * of the highest-priority blocking category, checked in the fixed order
     * {@link SuspendException.NotConnected}, {@link SuspendException.SendQueueNotEmpty},
     * {@link SuspendException.DataInFlight}, {@link SuspendException.ReceiveIncomplete},
     * {@link SuspendException.StreamResetPending}. Alongside the engine's readiness mask, the
     * transport-owning wrappers pass their own receive-incomplete condition (reassembled
     * messages the application has not retrieved yet), which slots into the
     * {@link SuspendException.ReceiveIncomplete} category so the documented fixed order holds
     * across both layers. The exception message lists every precise reason.
     *
     * @param readiness                 the engine's readiness mask
     * @param unretrievedMessagesReason the wrapper's receive-incomplete reason, or {@code null}
     *                                  when every received message was retrieved
     * @return the exception for the caller to throw
     */
    public static SuspendException suspendException(HandoverReadiness readiness,
                                                    String unretrievedMessagesReason) {
        var reasons = readiness.toString();
        if (unretrievedMessagesReason != null) {
            reasons = reasons.isEmpty()
                    ? unretrievedMessagesReason
                    : reasons + "," + unretrievedMessagesReason;
        }
        var message = "socket is not in a ready state for handover: " + reasons;
        if (readiness.contains(HandoverReadiness.WRONG_CONNECTION_STATE)) {
            return new SuspendException.NotConnected(message);
        }
        if (readiness.contains(HandoverReadiness.SEND_QUEUE_NOT_EMPTY)) {
            return new SuspendException.SendQueueNotEmpty(message);
        }
        if (readiness.contains(HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA)
                || readiness.contains(HandoverReadiness.RETRANSMISSION_QUEUE_FAST_RECOVERY)
                || readiness.contains(HandoverReadiness.RETRANSMISSION_QUEUE_NOT_EMPTY)) {
            return new SuspendException.DataInFlight(message);
        }
        if (readiness.contains(HandoverReadiness.DATA_TRACKER_TSN_BLOCKS_PENDING)
                || readiness.contains(HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS)
                || unretrievedMessagesReason != null) {
            return new SuspendException.ReceiveIncomplete(message);
        }
        if (readiness.contains(HandoverReadiness.PENDING_STREAM_RESET_REQUEST)
                || readiness.contains(HandoverReadiness.PENDING_STREAM_RESET)
                || readiness.contains(HandoverReadiness.STREAM_RESET_DEFERRED)) {
            return new SuspendException.StreamResetPending(message);
        }
        throw new AssertionError("unmapped handover readiness: " + readiness);
    }

    /**
     * Builds a handover state with every field zeroed. As the record is immutable, the socket
     * state of the snapshot is fixed up front instead of being assigned afterwards.
     *
     * @param socketState the state of the socket captured in the snapshot
     * @return the empty handover state
     */
    private static SuspendedAssociation emptyHandoverState(SuspendedAssociation.State socketState) {
        return new SuspendedAssociation(
                socketState,
                0,
                0,
                0,
                0,
                0,
                new SuspendedAssociation.Capabilities(false, false, false, false, 0, 0),
                new SuspendedAssociation.Transmission(0, 0, 0, 0, 0, 0, List.of()),
                new SuspendedAssociation.Receive(false, 0, 0, 0, 0, List.of(), List.of()));
    }
}
