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
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.timer.BackoffAlgorithm;
import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.association.EventSink;
import com.github.auties00.sctp.jfr.AssociationStateEvent;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.transmit.ChunkProducer;
import com.github.auties00.sctp.transmit.DataToSend;
import com.github.auties00.sctp.transmit.MessageRef;
import com.github.auties00.sctp.transmit.SendQueue;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.random.RandomGenerator;

/**
 * The shared, mutable core of an SCTP association: the socket-wide configuration and
 * collaborators, the current {@link State} of the association state machine and the current time
 * on the socket's timeline.
 *
 * <p>The {@link Socket} and the five handler collaborators ({@link ConnectHandler},
 * {@link DataHandler}, {@link HeartbeatHandler}, {@link ShutdownHandler},
 * {@link StreamResetHandler}) all operate on the same instance; this is a plain mutable state bag
 * whose fields are accessed directly (package-private).
 *
 * <p>State transitions reuse payloads across variants: read the old variant's fields from
 * {@link #state()}, construct the new variant reusing the <em>same</em>
 * {@link TransmissionControlBlock} and timer object references, and store it with
 * {@link #state(State)}.
 */
final class Association {
    /**
     * The user-provided options for this socket. As {@link SctpOptions} is an immutable record,
     * {@code setMaxMessageSize} replaces the field with an updated copy.
     */
    SctpOptions options;

    /**
     * The sink where all socket events are added, shared with all subsystems.
     */
    final EventSink events;

    /**
     * The queue of messages to be sent, before they are fragmented and handed over to the
     * retransmission queue.
     */
    final SendQueue sendQueue;

    /**
     * What {@link #sendBufferedPacketsWith(SocketTime, SctpPacket.Builder)} hands the
     * retransmission queue to backfill a packet from {@link #sendQueue}; one object for the
     * association, so a flush allocates no closure.
     */
    private final SendQueueProducer producer = new SendQueueProducer();

    /**
     * The heartbeat state of the association.
     */
    final Heartbeat heartbeat;

    /**
     * The packet and message counters of this socket, read by {@code Socket.metrics()}.
     */
    final Counters counters;

    /**
     * Counts consecutive transmission errors, to abort the association when there have been too
     * many retransmissions.
     */
    final TransmissionErrorCounter transmissionErrorCounter;

    /**
     * The name of the socket, used only for logging (kept here so the handler collaborators can
     * reach it).
     */
    final String name;

    /**
     * The source of the socket's random material (initial TSN, verification tags, tie tags), used
     * by the connect handler; injected through the {@code Socket} constructor so tests can pass a
     * deterministic generator.
     */
    final RandomGenerator random;

    /**
     * The current state of the association state machine, initially {@link State.Closed}.
     */
    private State state;

    /**
     * The current time on the socket's timeline, initially {@link SocketTime#zero()}, the
     * creation time of the socket.
     */
    private SocketTime now;

    /**
     * The error cause codes of the last ABORT chunk received from the peer, in the order the
     * chunk carried them; empty until one is received.
     */
    List<Integer> abortCauseCodes = List.of();

    /**
     * The replies already sent to the packet {@link Socket#handleInput(byte[])} is handling,
     * empty while it handles none.
     */
    private final EnumSet<Reply> repliesToInboundPacket = EnumSet.noneOf(Reply.class);

    /**
     * Whether {@link Socket#handleInput(byte[])} is handling a packet, so that
     * {@link #claimReply(Reply)} limits the replies to it.
     */
    private boolean handlingInboundPacket;

    /**
     * The connection establishment handler.
     */
    final ConnectHandler connectHandler;

    /**
     * The user data handler.
     */
    final DataHandler dataHandler;

    /**
     * The heartbeat handler.
     */
    final HeartbeatHandler heartbeatHandler;

    /**
     * The graceful shutdown handler.
     */
    final ShutdownHandler shutdownHandler;

    /**
     * The stream reconfiguration handler.
     */
    final StreamResetHandler streamResetHandler;

    /**
     * Creates a new association core and constructs the five handler collaborators bound to it.
     *
     * @param name    the name of the socket, used only for logging
     * @param options the user-provided options
     * @param events  the sink where all socket events are added
     * @param random  the source of the socket's random material
     */
    Association(String name, SctpOptions options, EventSink events, RandomGenerator random) {
        this.options = options;
        this.events = events;
        this.sendQueue = new SendQueue(options.mtu(), options, events);
        this.heartbeat = new Heartbeat(options);
        this.counters = new Counters();
        this.transmissionErrorCounter = new TransmissionErrorCounter(options.maxRetransmissions());
        this.name = name;
        this.random = random;
        this.state = new State.Closed();
        this.now = SocketTime.zero();
        this.connectHandler = new ConnectHandler(this);
        this.dataHandler = new DataHandler(this);
        this.heartbeatHandler = new HeartbeatHandler(this);
        this.shutdownHandler = new ShutdownHandler(this);
        this.streamResetHandler = new StreamResetHandler(this);
    }

    /**
     * Returns the current state.
     *
     * @return the current state
     */
    State state() {
        return state;
    }

    /**
     * Replaces the current state. This is the single choke point every state transition goes
     * through, so it also emits the {@code sctp.AssociationState} JFR event when a running
     * recording enables it (a single static check, and no allocation, when disabled).
     *
     * @param state the new state
     */
    void state(State state) {
        if (AssociationStateEvent.enabled()) {
            var event = new AssociationStateEvent();
            event.from = this.state.getClass().getSimpleName();
            event.to = state.getClass().getSimpleName();
            if (event.shouldCommit()) {
                event.commit();
            }
        }
        this.state = state;
    }

    /**
     * Returns the current time on the socket's timeline.
     *
     * @return the current time
     */
    SocketTime now() {
        return now;
    }

    /**
     * Replaces the current time on the socket's timeline.
     *
     * @param now the new current time
     */
    void now(SocketTime now) {
        this.now = now;
    }

    /**
     * Returns the transmission control block carried by the current state, if it is one of the
     * six {@link State.Active} variants.
     *
     * @return the transmission control block, or {@code null} in the {@link State.Closed} and
     *         {@link State.CookieWait} states
     */
    TransmissionControlBlock tcb() {
        return state instanceof State.Active active ? active.tcb() : null;
    }

    /**
     * A reply a received chunk asks for in a packet of its own. One inbound packet gets at most
     * one reply of each kind, however many chunks asking for it it carries: answering each chunk
     * separately would turn one packet of small chunks into as many outbound packets, each of
     * which the transport below seals and sends on its own.
     */
    enum Reply {
        /**
         * The HEARTBEAT ACK answering a HEARTBEAT.
         */
        HEARTBEAT_ACK,
        /**
         * The ERROR reporting a chunk of an unrecognized type whose type asks for a report.
         */
        UNRECOGNIZED_CHUNK_ERROR,
        /**
         * The ERROR reporting a DATA chunk without user data.
         */
        NO_USER_DATA_ERROR,
        /**
         * The RE-CONFIG answering the requests of a RE-CONFIG.
         */
        RECONFIG_RESPONSE,
        /**
         * The INIT ACK answering an INIT.
         */
        INIT_ACK,
        /**
         * The handling of a COOKIE ECHO, which answers it with a COOKIE ACK.
         */
        COOKIE_ECHO,
        /**
         * The SHUTDOWN ACK answering a SHUTDOWN.
         */
        SHUTDOWN_ACK,
        /**
         * The SHUTDOWN COMPLETE answering a SHUTDOWN ACK.
         */
        SHUTDOWN_COMPLETE
    }

    /**
     * Starts handling a received packet: until {@link #endInboundPacket()}, each kind of
     * {@link Reply} is granted once.
     */
    void beginInboundPacket() {
        repliesToInboundPacket.clear();
        handlingInboundPacket = true;
    }

    /**
     * Ends the handling of the received packet started by {@link #beginInboundPacket()}.
     */
    void endInboundPacket() {
        handlingInboundPacket = false;
        repliesToInboundPacket.clear();
    }

    /**
     * Claims the reply of the given kind to the packet being handled.
     *
     * @param reply the kind of reply about to be sent
     * @return true if the reply may be sent: no reply of this kind was sent to the packet being
     *         handled, or no packet is being handled (a timer or a user call sends it)
     */
    boolean claimReply(Reply reply) {
        return !handlingInboundPacket || repliesToInboundPacket.add(reply);
    }

    /**
     * Sends as many packets with buffered chunks (control and data) as allowed by the congestion
     * window, starting from an empty packet. Does nothing if there is no established connection.
     *
     * @param now the current time
     */
    void sendBufferedPackets(SocketTime now) {
        var tcb = tcb();
        if (tcb != null) {
            var packet = tcb.newPacket();
            sendBufferedPacketsWith(now, packet);
        }
    }

    /**
     * Given a builder that is either empty, or only contains control chunks, add more control
     * chunks and data chunks to it, and send it and possibly more packets, as is allowed by the
     * congestion window.
     *
     * @param now     the current time
     * @param builder the packet builder, either empty or with only control chunks
     */
    /**
     * Produces from {@link #sendQueue} at the time of the flush under way.
     */
    private final class SendQueueProducer implements ChunkProducer {
        /**
         * The time of the flush under way, set before each use.
         */
        private SocketTime now;

        @Override
        public DataToSend produce(int maxSize, List<MessageRef> messagesToDiscard) {
            for (var message : messagesToDiscard) {
                sendQueue.discard(message.streamId(), message.messageId());
            }
            return sendQueue.produce(now, maxSize);
        }
    }

    void sendBufferedPacketsWith(SocketTime now, SctpPacket.Builder builder) {
        var producer = this.producer;
        // Control chunks (SACK, FORWARD-TSN, RE-CONFIG) are added to the first packet only,
        // matching upstream; the flag is re-armed when a streaming message expires mid-flush, so
        // the FORWARD-TSN abandoning it goes out in this flush instead of waiting for the next.
        var addControlChunks = true;
        for (var packetIdx = 0; packetIdx < options.maxBurst(); packetIdx++) {
            var tcb = tcb();
            if (tcb != null) {
                if (addControlChunks) {
                    addControlChunks = false;
                    // Add SACKs if it's likely that a DATA chunk would also be added.
                    var alsoIfDelayed = sendQueue.hasDataToSend()
                            || tcb.retransmissionQueue().canSendData();
                    if (tcb.dataTracker().shouldSendAck(now, alsoIfDelayed)) {
                        builder.add(tcb.dataTracker().createSelectiveAck(
                                tcb.reassemblyQueue().remainingBytes()));
                    }
                    if (now.compareTo(tcb.limitForwardTsnUntil()) >= 0
                            && tcb.retransmissionQueue().shouldSendForwardTsn(now)) {
                        builder.add(tcb.retransmissionQueue()
                                .createForwardTsn(builder.bytesRemaining()));
                        // From <https://datatracker.ietf.org/doc/html/rfc3758#section-3.5>:
                        //
                        //   IMPLEMENTATION NOTE: An implementation may wish to limit the number of
                        //   duplicate FORWARD TSN chunks it sends by [...] waiting a full RTT
                        //   before sending a duplicate FORWARD TSN. [...] Any delay applied to the
                        //   sending of FORWARD TSN chunk SHOULD NOT exceed 200ms and MUST NOT
                        //   exceed 500ms.
                        var cap = Duration.ofMillis(200);
                        var srtt = tcb.rto().srtt();
                        tcb.setLimitForwardTsnUntil(
                                now.plus(cap.compareTo(srtt) <= 0 ? cap : srtt)); // min
                    }

                    // A request lists no more streams than fit in this packet, since it and its
                    // retransmissions must not exceed the MTU; the streams left out wait for the
                    // next request, as RFC 6525 allows only one outstanding at a time
                    var maxStreams = TransmissionControlBlock.maxStreamsPerResetRequest(
                            builder.bytesRemaining());
                    if (maxStreams > 0
                            && tcb.currentResetRequest() instanceof ResetRequest.None
                            && sendQueue.hasStreamsReadyToBeReset()) {
                        tcb.startSsnResetRequest(
                                now,
                                sendQueue.takeStreamsReadyToReset(maxStreams),
                                builder);
                    }
                }
                producer.now = now;
                var chunks = tcb.retransmissionQueue().getChunksToSend(
                        now,
                        builder.bytesRemaining(),
                        producer);

                // Streaming messages that expired after producing fragments must be abandoned
                // through the partial-reliability machinery: the receiver holds their unfinished
                // fragments and, without a FORWARD-TSN, would block the stream forever waiting
                // for the ending fragment (even when every produced fragment was already acked).
                var expiredStreaming = sendQueue.takeExpiredStreamingMessages();
                if (!expiredStreaming.isEmpty()) {
                    for (var expired : expiredStreaming) {
                        tcb.retransmissionQueue().abandonMessage(
                                expired.messageId(),
                                expired.streamKey(),
                                expired.streamSequenceNumber(),
                                expired.wireMessageId());
                    }
                    addControlChunks = true;
                }

                if (!chunks.isEmpty()) {
                    // Sending data means that the path is not idle: restart heartbeat timer.
                    heartbeat.interval.start(now);
                }

                for (int index = 0, count = chunks.size(); index < count; index++) {
                    var chunk = chunks.get(index);
                    builder.add(tcb.makeDataChunk(chunk.tsn(), chunk.data()));
                }
            }

            if (builder.isEmpty() && !addControlChunks) {
                break;
            }
            if (builder.isEmpty()) {
                // Nothing to send in this packet, but the re-armed control chunks (the
                // FORWARD-TSN for an expired streaming message) still need a packet: loop again.
                continue;
            }
            events.add(new SocketEvent.SendPacket(builder.build()));
            counters.packetSent();

            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.1-2.3.2>:
            //
            //   [...] until the COOKIE ACK chunk is returned, the sender MUST NOT send any other
            //   packets to the peer.
            //
            // Let the cookie echo timeout drive sending that chunk and any data
            if (state instanceof State.CookieEchoed) {
                return;
            }
        }
    }

    /**
     * Closes the socket gracefully, if it's not already closed: stops the heartbeat timers,
     * emits {@link SocketEvent.Closed}, and transitions to the closed state.
     */
    void internalClose() {
        if (!(state instanceof State.Closed)) {
            heartbeat.interval.stop();
            heartbeat.timeout.stop();
            events.add(new SocketEvent.Closed());
            state(new State.Closed());
        }
    }

    /**
     * Closes the socket because of an error, if it's not already closed: stops the heartbeat
     * timers, emits {@link SocketEvent.Aborted}, and transitions to the closed state.
     *
     * @param error   the reason the socket is closed
     * @param message a description of the error
     */
    void internalClose(ErrorKind error, String message) {
        if (!(state instanceof State.Closed)) {
            heartbeat.interval.stop();
            heartbeat.timeout.stop();
            events.add(new SocketEvent.Aborted(error, message));
            state(new State.Closed());
        }
    }

    /**
     * The heartbeat state of an association: the two heartbeat timers, the heartbeat counter and
     * the time the last heartbeat request was sent.
     *
     * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-8.3">RFC 9260,
     * section 8.3</a>.
     */
    static final class Heartbeat {
        /**
         * The timer that expires when the connection has been idle long enough for a heartbeat to
         * be sent (fixed backoff, unlimited restarts).
         */
        final BackoffTimer interval;

        /**
         * The timer that expires when a sent heartbeat has not been acknowledged in time
         * (exponential backoff, no restarts).
         */
        final BackoffTimer timeout;

        /**
         * The heartbeat "nonce": a wrapping unsigned 32-bit counter written into the heartbeat
         * info parameter, deliberately not random.
         */
        int counter;

        /**
         * The time at which the last heartbeat request was sent.
         */
        SocketTime sentTime;

        /**
         * Creates the heartbeat state.
         *
         * @param options the user-provided options
         */
        Heartbeat(SctpOptions options) {
            this.interval = new BackoffTimer(
                    options.heartbeatInterval(),
                    BackoffAlgorithm.FIXED,
                    OptionalInt.empty(),
                    Optional.empty());
            this.timeout = new BackoffTimer(
                    options.rtoInitial(),
                    BackoffAlgorithm.EXPONENTIAL,
                    OptionalInt.of(0),
                    Optional.empty());
            this.counter = 0;
            this.sentTime = SocketTime.zero();
        }
    }

    /**
     * The packet and message counters of a socket, read by {@code Socket.metrics()}.
     */
    static final class Counters {
        /**
         * The number of packets sent on this socket.
         */
        private long sentPackets;

        /**
         * The number of packets received on this socket.
         */
        private long receivedPackets;

        /**
         * The number of messages sent on this socket.
         */
        private long sentMessages;

        /**
         * Records a sent packet.
         */
        void packetSent() {
            sentPackets += 1;
        }

        /**
         * Records a received packet.
         */
        void packetReceived() {
            receivedPackets += 1;
        }

        /**
         * Records a sent message.
         */
        void messageSent() {
            sentMessages += 1;
        }

        /**
         * Returns the number of packets sent on this socket.
         *
         * @return the sent packet count
         */
        long sentPackets() {
            return sentPackets;
        }

        /**
         * Returns the number of packets received on this socket.
         *
         * @return the received packet count
         */
        long receivedPackets() {
            return receivedPackets;
        }

        /**
         * Returns the number of messages sent on this socket.
         *
         * @return the sent message count
         */
        long sentMessages() {
            return sentMessages;
        }
    }
}
