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
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.timer.BackoffAlgorithm;
import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownCompleteChunk;
import com.github.auties00.sctp.packet.cause.UserInitiatedAbortErrorCause;

import java.util.List;

/**
 * The graceful shutdown handling of the SCTP association: the local shutdown primitive, the
 * handling of received SHUTDOWN, SHUTDOWN ACK and SHUTDOWN COMPLETE chunks, and the T2-shutdown
 * retransmission timer.
 *
 * <p>The handler is constructed once per socket with the shared {@link Association}, on which all
 * mutable state lives; only {@code now} remains an explicit parameter.
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-9.2">RFC 9260, section
 * 9.2</a>.
 */
final class ShutdownHandler {
    private final Association association;

    /**
     * Creates the graceful shutdown handler of an association.
     *
     * @param association the shared association core
     */
    ShutdownHandler(Association association) {
        this.association = association;
    }

    /**
     * Handles the SHUTDOWN primitive from the upper layer: an
     * established (or cookie-echoed) association enters the shutdown-pending state and, if there
     * is no outstanding data, immediately proceeds to send the SHUTDOWN chunk; a connection still
     * in its initial phase is simply closed.
     *
     * @param now the current time on the socket's timeline
     */
    void shutdown(SocketTime now) {
        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-2>:
        //
        //   Upon receipt of the SHUTDOWN primitive from its upper layer, the endpoint enters the
        //   SHUTDOWN-PENDING state and remains there until all outstanding data has been
        //   acknowledged by its peer.
        switch (association.state()) {
            case State.Closed _,
                 State.ShutdownPending _,
                 State.ShutdownSent _,
                 State.ShutdownAckSent _,
                 State.ShutdownReceived _ -> {
                // Already closed or shutting down.
            }
            case State.CookieWait _ -> {
                // Connection closed during the initial connection phase. There is no outstanding
                // data, so the socket can just be closed (stopping any connection timers, if any),
                // as this is the client's intention, by calling [shutdown()].
                association.internalClose();
            }
            case State.CookieEchoed(_, _, _, _, var tcb) -> {
                association.state(new State.ShutdownPending(tcb));
                maybeSendShutdown(now);
            }
            case State.Established(TransmissionControlBlock tcb) -> {
                association.state(new State.ShutdownPending(tcb));
                maybeSendShutdown(now);
            }
        }
    }

    /**
     * Handles a received SHUTDOWN chunk: an established or
     * shutdown-pending association enters the shutdown-received state (and responds with a
     * SHUTDOWN ACK once its outstanding data is acknowledged); an association that has itself
     * sent a SHUTDOWN responds immediately with a SHUTDOWN ACK and enters the shutdown-ack-sent
     * state; an association already in the shutdown-ack-sent state re-sends the SHUTDOWN ACK.
     *
     * @param now the current time on the socket's timeline
     */
    void handleShutdown(SocketTime now) {
        switch (association.state()) {
            case State.Closed _,
                 State.ShutdownReceived _,
                 State.CookieWait _,
                 State.CookieEchoed _ -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-21>:
                //
                //   If a SHUTDOWN chunk is received in the COOKIE-WAIT or COOKIE ECHOED state, the
                //   SHUTDOWN chunk SHOULD be silently discarded.
            }
            case State.ShutdownAckSent(var t2Shutdown, var tcb) -> {
                // Retransmission of SHUTDOWN chunk: the sent SHUTDOWN ACK must have been lost.
                // Resend and restart timer, once per packet however many SHUTDOWN chunks it
                // carries.
                if (!association.claimReply(Association.Reply.SHUTDOWN_ACK)) {
                    return;
                }
                t2Shutdown.setDuration(tcb.rto().rto());
                t2Shutdown.start(now);
                sendShutdownAck(tcb);
            }
            case State.Established(TransmissionControlBlock tcb) -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-6>:
                //
                //   Upon reception of the SHUTDOWN chunk, the peer endpoint does the following:
                //   enter the SHUTDOWN-RECEIVED state, stop accepting new data from its SCTP user,
                //   and verify, by checking the Cumulative TSN Ack field of the chunk, that all
                //   its outstanding DATA chunks have been received by the SHUTDOWN chunk sender.
                association.state(new State.ShutdownReceived(tcb));
                maybeSendShutdownAck(now);
            }
            case State.ShutdownPending(TransmissionControlBlock tcb) -> {
                // (Same RFC 9260, section 9.2-6 handling as the established state above.)
                association.state(new State.ShutdownReceived(tcb));
                maybeSendShutdownAck(now);
            }
            case State.ShutdownSent(_, var tcb) -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-22>:
                //
                //   If an endpoint is in the SHUTDOWN-SENT state and receives a SHUTDOWN chunk
                //   from its peer, the endpoint SHOULD respond immediately with a SHUTDOWN ACK
                //   chunk to its peer and move into the SHUTDOWN-ACK-SENT state, restarting its
                //   T2-shutdown timer.
                var rto = tcb.rto().rto();
                var t2Shutdown = new BackoffTimer(
                        rto,
                        BackoffAlgorithm.EXPONENTIAL,
                        association.options.maxRetransmissions(),
                        association.options.maxTimerBackoffDuration());
                t2Shutdown.start(now);

                association.state(new State.ShutdownAckSent(t2Shutdown, tcb));

                switch (association.state()) {
                    case State.ShutdownAckSent(_, var newTcb) -> sendShutdownAck(newTcb);
                    default -> throw new IllegalStateException("unreachable");
                }
            }
        }
    }

    /**
     * Handles a received SHUTDOWN ACK chunk: an
     * association that has sent a SHUTDOWN or SHUTDOWN ACK responds with a SHUTDOWN COMPLETE
     * chunk and closes; in any other state the chunk is treated as an out-of-the-blue packet and
     * answered with a SHUTDOWN COMPLETE chunk carrying the reflected verification tag.
     *
     * @param header the common header of the packet carrying the chunk
     */
    void handleShutdownAck(SctpPacket.CommonHeader header) {
        switch (association.state()) {
            case State.ShutdownSent(_, var tcb) -> sendShutdownCompleteAndClose(tcb);
            case State.ShutdownAckSent(_, var tcb) -> sendShutdownCompleteAndClose(tcb);
            default -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-8.5.1-1.10.1.1>:
                //
                //   If the receiver is in COOKIE-ECHOED or COOKIE-WAIT state, the procedures in
                //   Section 8.4 SHOULD be followed; in other words, it is treated as an OOTB
                //   packet.
                //
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-8.4-3.5.1>:
                //
                //   If the packet contains a SHUTDOWN ACK chunk, the receiver SHOULD respond to
                //   the sender of the OOTB packet with a SHUTDOWN COMPLETE chunk. When sending the
                //   SHUTDOWN COMPLETE chunk, the receiver of the OOTB packet MUST fill in the
                //   Verification Tag field of the outbound packet with the Verification Tag
                //   received in the SHUTDOWN ACK chunk and set the T bit in the Chunk Flags to
                //   indicate that the Verification Tag is reflected.
                if (!association.claimReply(Association.Reply.SHUTDOWN_COMPLETE)) {
                    return;
                }
                association.events.add(new SocketEvent.SendPacket(
                        SctpPacket.builder(
                                header.verificationTag(),
                                association.options.localPort(),
                                association.options.remotePort(),
                                association.options.mtu())
                                .add(new ShutdownCompleteChunk(true))
                                .build()));
                association.counters.packetSent();
            }
        }
    }

    /**
     * Sends a SHUTDOWN COMPLETE chunk to the peer and closes the socket (the shared body of the
     * TCB-bearing arms of {@link #handleShutdownAck}, factored out because case labels cannot
     * share a binding across variants).
     */
    private void sendShutdownCompleteAndClose(TransmissionControlBlock tcb) {
        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-14>:
        //
        //   Upon the receipt of the SHUTDOWN ACK chunk, the sender of the SHUTDOWN chunk
        //   MUST stop the T2-shutdown timer, send a SHUTDOWN COMPLETE chunk to its peer,
        //   and remove all record of the association.
        //
        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-23>:
        //
        //   If an endpoint is in the SHUTDOWN-ACK-SENT state and receives a SHUTDOWN ACK,
        //   it MUST stop the T2-shutdown timer, send a SHUTDOWN COMPLETE chunk to its peer,
        //   and remove all record of the association.
        association.claimReply(Association.Reply.SHUTDOWN_COMPLETE);
        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new ShutdownCompleteChunk(false))
                        .build()));
        association.counters.packetSent();
        association.internalClose();
    }

    /**
     * Handles a received SHUTDOWN COMPLETE chunk:
     * closes the socket if it is in the shutdown-ack-sent state, and discards the chunk
     * otherwise.
     *
     * @param chunk the received SHUTDOWN COMPLETE chunk; ignored
     */
    void handleShutdownComplete(ShutdownCompleteChunk chunk) {
        if (association.state() instanceof State.ShutdownAckSent) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-15>:
            //
            //   Upon reception of the SHUTDOWN COMPLETE chunk, the endpoint verifies that it is in
            //   the SHUTDOWN-ACK-SENT state; if it is not, the chunk SHOULD be discarded. If the
            //   endpoint is in the SHUTDOWN-ACK-SENT state, the endpoint SHOULD stop the
            //   T2-shutdown timer and remove all knowledge of the association (and thus the
            //   association enters the CLOSED state).
            association.internalClose();
        }
    }

    /**
     * Handles the T2-shutdown timer: on expiry the
     * SHUTDOWN or SHUTDOWN ACK chunk is retransmitted while the timer keeps running, and once its
     * restarts are exhausted the association is aborted with "Too many retransmissions".
     *
     * @param now the current time on the socket's timeline
     * @return true if the timer expired
     */
    boolean handleT2ShutdownTimeout(SocketTime now) {
        var t2Shutdown = switch (association.state()) {
            case State.ShutdownSent(var t, _) -> t;
            case State.ShutdownAckSent(var t, _) -> t;
            default -> null;
        };
        if (t2Shutdown == null) {
            return false;
        }
        var expired = t2Shutdown.expire(now);
        var running = t2Shutdown.isRunning();

        if (!expired) {
            return false;
        }

        if (running) {
            switch (association.state()) {
                case State.ShutdownSent(_, var tcb) -> sendShutdown(tcb);
                case State.ShutdownAckSent(_, var tcb) -> sendShutdownAck(tcb);
                default -> throw new IllegalStateException("unreachable");
            }
            return true;
        }

        var tcb = switch (association.state()) {
            case State.ShutdownSent(_, var t) -> t;
            case State.ShutdownAckSent(_, var t) -> t;
            default -> throw new IllegalStateException("unreachable");
        };

        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new AbortChunk(false, List.of(new UserInitiatedAbortErrorCause(
                                "Too many retransmissions"))))
                        .build()));
        association.counters.packetSent();
        association.internalClose(ErrorKind.TOO_MANY_RETRIES, "Too many retransmissions");
        return true;
    }

    /**
     * Responds to a packet containing DATA chunks received in the shutdown-sent state by
     * re-sending the SHUTDOWN chunk and restarting the T2-shutdown timer. Does nothing in any
     * other state.
     *
     * @param now    the current time on the socket's timeline
     * @param chunks the chunks of the received packet
     */
    void maybeSendShutdownOnPacketReceived(SocketTime now, List<Chunk> chunks) {
        if (association.state() instanceof State.ShutdownSent(var t2Shutdown, var tcb)) {
            if (chunks.stream().anyMatch(c -> c instanceof DataChunk)) {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-10>:
                //
                //   While in the SHUTDOWN-SENT state, the SHUTDOWN chunk sender MUST immediately
                //   respond to each received packet containing one or more DATA chunks with a
                //   SHUTDOWN chunk and restart the T2-shutdown timer.
                t2Shutdown.setDuration(tcb.rto().rto());
                t2Shutdown.start(now);
                sendShutdown(tcb);
            }
        }
    }

    /**
     * Sends the SHUTDOWN chunk and enters the shutdown-sent state if all outstanding data has
     * been acknowledged. Must only be called in the
     * shutdown-pending state.
     *
     * @param now the current time on the socket's timeline
     */
    void maybeSendShutdown(SocketTime now) {
        if (!(association.state() instanceof State.ShutdownPending(TransmissionControlBlock tcb))) {
            throw new IllegalStateException("unreachable");
        }
        if (tcb.retransmissionQueue().unackedItems() != 0) {
            // Not ready to shutdown yet.
            return;
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260.html#section-9.2-3>:
        //
        //   Once all its outstanding data has been acknowledged, the endpoint sends a SHUTDOWN
        //   chunk to its peer, including in the Cumulative TSN Ack field the last sequential TSN
        //   it has received from the peer. It SHOULD then start the T2-shutdown timer and enter
        //   the SHUTDOWN-SENT state.
        var t2Shutdown = new BackoffTimer(
                tcb.rto().rto(),
                BackoffAlgorithm.EXPONENTIAL,
                association.options.maxRetransmissions(),
                association.options.maxTimerBackoffDuration());
        t2Shutdown.start(now);

        association.state(new State.ShutdownSent(t2Shutdown, tcb));

        switch (association.state()) {
            case State.ShutdownSent(_, var newTcb) -> sendShutdown(newTcb);
            default -> throw new IllegalStateException("unreachable");
        }
    }

    /**
     * Sends the SHUTDOWN ACK chunk and enters the shutdown-ack-sent state if all outstanding data
     * has been acknowledged. Must only be called in the
     * shutdown-received state.
     *
     * @param now the current time on the socket's timeline
     */
    void maybeSendShutdownAck(SocketTime now) {
        if (!(association.state() instanceof State.ShutdownReceived(TransmissionControlBlock tcb))) {
            throw new IllegalStateException("unreachable");
        }
        if (tcb.retransmissionQueue().unackedItems() != 0) {
            // Not ready to shutdown yet.
            return;
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-9.2-12>:
        //
        //   If the receiver of the SHUTDOWN chunk has no more outstanding DATA chunks, the
        //   SHUTDOWN chunk receiver MUST send a SHUTDOWN ACK chunk and start a T2-shutdown timer
        //   of its own, entering the SHUTDOWN-ACK-SENT state. If the timer expires, the endpoint
        //   MUST resend the SHUTDOWN ACK chunk [...]
        var t2Shutdown = new BackoffTimer(
                tcb.rto().rto(),
                BackoffAlgorithm.EXPONENTIAL,
                association.options.maxRetransmissions(),
                association.options.maxTimerBackoffDuration());
        t2Shutdown.start(now);

        association.state(new State.ShutdownAckSent(t2Shutdown, tcb));

        switch (association.state()) {
            case State.ShutdownAckSent(_, var newTcb) -> sendShutdownAck(newTcb);
            default -> throw new IllegalStateException("unreachable");
        }
    }

    /**
     * Sends a SHUTDOWN chunk carrying the last cumulative acked TSN to the peer.
     *
     * @param tcb the transmission control block of the association
     */
    void sendShutdown(TransmissionControlBlock tcb) {
        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new ShutdownChunk(tcb.dataTracker().lastCumulativeAckedTsn()))
                        .build()));
        association.counters.packetSent();
    }

    /**
     * Sends a SHUTDOWN ACK chunk to the peer.
     *
     * @param tcb the transmission control block of the association
     */
    void sendShutdownAck(TransmissionControlBlock tcb) {
        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new ShutdownAckChunk())
                        .build()));
        association.counters.packetSent();
    }
}
