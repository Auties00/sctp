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
import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.SackValidator;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.chunk.ErrorChunk;
import com.github.auties00.sctp.packet.cause.NoUserDataErrorCause;
import com.github.auties00.sctp.packet.cause.OutOfResourceErrorCause;
import com.github.auties00.sctp.packet.cause.ProtocolViolationErrorCause;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.transmit.RetransmissionQueue;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * The handling of user data on an SCTP association: the inbound DATA/I-DATA, SACK and
 * FORWARD-TSN/I-FORWARD-TSN paths, the SACK emission at the end of a received packet, and the
 * validation of messages to be sent.
 *
 * <p>The handler is constructed once per socket with the shared {@link Association}, on which all
 * mutable state lives; only {@code now} remains an explicit parameter.
 */
final class DataHandler {
    private static final System.Logger LOGGER = System.getLogger(DataHandler.class.getName());

    private final Association association;

    /**
     * Creates the user data handler of an association.
     *
     * @param association the shared association core
     */
    DataHandler(Association association) {
        this.association = association;
    }

    /**
     * Handles a received DATA or I-DATA chunk: reports a protocol
     * violation with an ERROR chunk when the chunk carries no user data, and otherwise records the
     * TSN in the data tracker and hands the data over to the reassembly queue. Above the queue's
     * watermark, only a chunk that advances the cumulative acknowledged TSN while incomplete
     * messages wait is taken, and any other is dropped with an immediate SACK; a queue full of
     * fragments, with no assembled message the reader could take to free it, aborts the
     * association with an Out of Resource error cause and {@link ErrorKind#RESOURCE_EXHAUSTION}.
     *
     * @param now          the current time
     * @param tsn          the transmission sequence number of the chunk
     * @param data         the payload of the chunk
     * @param immediateAck whether the chunk had the I (Immediate SACK) bit set, in which case the
     *                     SACK is sent without delay
     */
    void handleData(SocketTime now, TransmissionSequenceNumber tsn, DataFragment data, boolean immediateAck) {
        if (data.payloadLength() == 0) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PROTOCOL_VIOLATION,
                    "Received DATA chunk with no user data"));
            var tcb = association.tcb();
            if (tcb != null && association.claimReply(Association.Reply.NO_USER_DATA_ERROR)) {
                association.events.add(new SocketEvent.SendPacket(
                        tcb.newPacket()
                                .add(new ErrorChunk(List.of(new NoUserDataErrorCause(tsn))))
                                .build()));
                association.counters.packetSent();
            }
            return;
        }
        var tcb = association.tcb();
        if (tcb == null) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.NOT_CONNECTED,
                    "Received unexpected commands on socket that is not connected"));
            return;
        }
        var queue = tcb.reassemblyQueue();
        if (queue.isFull() && queue.messagesReadyCount() == 0) {
            // The queue is full of fragments that no assembled message will free: nothing can be
            // done, as the specification only allows dropping gap-ack-blocks, which is not likely
            // to help since the socket has been trying to fill gaps since the watermark was
            // reached. Dropping the chunk instead would leave the peer retransmitting it until
            // the association fails for another reason, so it is aborted.
            abortReassemblyQueueExhausted(tcb);
            return;
        }
        if (queue.isAboveWatermark()
                && (queue.isFull() || !queue.hasUnassembledData()
                        || !tcb.dataTracker().willIncreaseCumAckTsn(tsn))) {
            // Above the watermark only the chunk that fills the first gap is taken, so the
            // messages waiting behind it can complete; when the queue holds only messages the
            // reader has not taken yet, the window is closed and every chunk waits for the reader.
            // A dropped chunk is reported by a SACK sent at once, as RFC 9260 section 6.2 requires
            // of a receiver that drops data while its window is closed.
            tcb.dataTracker().forceImmediateSack(now);
            return;
        }
        if (!tcb.dataTracker().isTsnValid(tsn)) {
            // TODO: Implement
            return;
        }
        if (tcb.dataTracker().observe(now, tsn, immediateAck)) {
            tcb.reassemblyQueue().add(tsn, data);
            abortIfMessageTooLarge(tcb);
        }
    }

    /**
     * Aborts the association with an Out of Resource error cause, as its reassembly queue is full
     * and nothing queued will make room.
     *
     * @param tcb the control block of the association
     */
    private void abortReassemblyQueueExhausted(TransmissionControlBlock tcb) {
        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new AbortChunk(false, List.of(new OutOfResourceErrorCause())))
                        .build()));
        association.counters.packetSent();
        association.internalClose(ErrorKind.RESOURCE_EXHAUSTION, "Reassembly queue is exhausted");
    }

    /**
     * Aborts the association with a Protocol Violation error cause and
     * {@link ErrorKind#PROTOCOL_VIOLATION} if the peer sent a message larger than
     * {@link SctpOptions#maxReceivedMessageSize()}: such a message is never delivered, and the
     * peer, which ignored the limit it was told, is not trusted to stop.
     *
     * @param tcb the control block of the association
     * @return true if the association was aborted
     */
    boolean abortIfMessageTooLarge(TransmissionControlBlock tcb) {
        if (!tcb.reassemblyQueue().isMessageTooLarge()) {
            return false;
        }
        var reason = "Received a message larger than " + association.options.maxReceivedMessageSize() + " bytes";
        association.events.add(new SocketEvent.SendPacket(
                tcb.newPacket()
                        .add(new AbortChunk(false, List.of(new ProtocolViolationErrorCause(reason))))
                        .build()));
        association.counters.packetSent();
        association.internalClose(ErrorKind.PROTOCOL_VIOLATION, reason);
        return true;
    }

    /**
     * Handles a received SACK chunk: sanitizes the chunk, feeds it
     * to the retransmission queue, updates the retransmission timeout estimator with a measured
     * round-trip time and resets the transmission error counter when data was acknowledged,
     * advances a pending graceful shutdown, performs a fast retransmission if one became due, and
     * sends any packets the acknowledgement made room for.
     *
     * @param now  the current time
     * @param sack the received SACK chunk
     */
    void handleSack(SocketTime now, SackChunk sack) {
        var tcb = association.tcb();
        if (tcb == null) {
            association.events.add(new SocketEvent.Error(ErrorKind.NOT_CONNECTED, "No TCB"));
            return;
        }

        var cleanedSack = SackValidator.clean(sack);
        switch (tcb.retransmissionQueue().handleSack(now, cleanedSack)) {
            case RetransmissionQueue.SackResult.Invalid() -> {
                LOGGER.log(System.Logger.Level.DEBUG,
                        () -> "Dropping out-of-order SACK with TSN "
                                + cleanedSack.cumulativeTsnAck());
                return;
            }
            case RetransmissionQueue.SackResult.Valid(Duration rtt, boolean resetErrorCounter) -> {
                if (rtt != null) {
                    tcb.rto().observeRto(rtt);
                    tcb.retransmissionQueue().updateRto(tcb.rto().rto());
                    tcb.dataTracker().updateRto(tcb.rto().rto());
                }
                if (resetErrorCounter) {
                    association.transmissionErrorCounter.reset();
                }
            }
        }

        switch (association.state()) {
            case State.ShutdownPending _ ->
                    association.shutdownHandler.maybeSendShutdown(now);
            case State.ShutdownReceived _ ->
                    association.shutdownHandler.maybeSendShutdownAck(now);
            default -> {
            }
        }

        // Receiving an ACK may make the socket go into fast recovery mode. From
        // <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4>:
        //
        //   If not in Fast Recovery, determine how many of the earliest (i.e., lowest TSN) DATA
        //   chunks marked for retransmission will fit into a single packet, subject to constraint
        //   of the PMTU of the destination transport address to which the packet is being sent.
        //   Call this value K. Retransmit those K DATA chunks in a single packet. When a Fast
        //   Retransmit is being performed, the sender SHOULD ignore the value of cwnd and SHOULD
        //   NOT delay retransmission for this single packet.
        maybeSendFastRetransmit(now);

        // Receiving an ACK will decrease outstanding bytes (maybe now below cwnd?) or indicate
        // packet loss that may result in sending FORWARD-TSN.
        association.sendBufferedPackets(now);
    }

    /**
     * Handles a received FORWARD-TSN or I-FORWARD-TSN chunk:
     * advances the data tracker's cumulative acked TSN and, when it moved, lets the reassembly
     * queue skip over the abandoned chunks. A chunk whose new cumulative TSN lies outside the
     * window of TSNs the data tracker accepts is discarded, as a DATA chunk with such a TSN is:
     * otherwise a peer could move the cumulative ack up to 2^31 - 1 ahead, after which every
     * legitimate DATA chunk would be dropped as a duplicate.
     *
     * @param now              the current time
     * @param newCumulativeTsn the new cumulative acked TSN announced by the peer
     * @param skippedStreams   the streams whose chunks are skipped by this chunk
     */
    void handleForwardTsn(SocketTime now,
                          TransmissionSequenceNumber newCumulativeTsn,
                          List<? extends SkippedStream> skippedStreams) {
        var tcb = association.tcb();
        if (tcb != null) {
            if (!tcb.dataTracker().isTsnValid(newCumulativeTsn)) {
                LOGGER.log(System.Logger.Level.DEBUG,
                        () -> "Dropping FORWARD-TSN with invalid TSN " + newCumulativeTsn);
                return;
            }
            var queue = tcb.reassemblyQueue();
            if (newCumulativeTsn.compareTo(tcb.dataTracker().lastCumulativeAckedTsn()) > 0
                    && !queue.hasRoomForForwardTsn(newCumulativeTsn, skippedStreams)) {
                // The chunk would be deferred behind an incoming stream reset and the queue has
                // no room left for it. While the reader holds assembled messages, taking them
                // makes room, so the chunk is dropped before the cumulative ack moves and the
                // peer sends it again. Otherwise nothing will make room: the reset waits for the
                // cumulative ack this chunk would move, so the association is aborted, as it is
                // for a DATA chunk that finds the queue exhausted.
                if (queue.messagesReadyCount() == 0) {
                    abortReassemblyQueueExhausted(tcb);
                } else {
                    tcb.dataTracker().forceImmediateSack(now);
                }
                return;
            }
            if (tcb.dataTracker().handleForwardTsn(now, newCumulativeTsn)) {
                queue.handleForwardTsn(newCumulativeTsn, skippedStreams);
            }
        }
    }

    /**
     * Notifies the data tracker that a received packet has been fully handled and sends a SACK
     * chunk if one should be sent now. The SACK is bundled with
     * any other control and data chunks that are allowed to be sent.
     *
     * @param now the current time
     */
    void maybeSendSack(SocketTime now) {
        var tcb = association.tcb();
        if (tcb != null) {
            tcb.dataTracker().observePacketEnd(now);
            if (tcb.dataTracker().shouldSendAck(now, false)) {
                var b = tcb.newPacket();
                var rwnd = tcb.reassemblyQueue().remainingBytes();
                b.add(tcb.dataTracker().createSelectiveAck(rwnd));
                association.sendBufferedPacketsWith(now, b);
            }
        }
    }

    /**
     * Sends a single packet of chunks marked for fast retransmission, if there are any.
     * The packet is sent ignoring the congestion window, as
     * required by <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4">RFC 9260,
     * section 7.2.4</a>. Must only be called when there is an established association.
     *
     * @param now the current time
     */
    private void maybeSendFastRetransmit(SocketTime now) {
        var tcb = association.tcb();
        if (!tcb.retransmissionQueue().hasDataToBeFastRetransmitted()) {
            return;
        }

        var builder = tcb.newPacket();

        var chunks = tcb.retransmissionQueue()
                .getChunksForFastRetransmit(now, builder.bytesRemaining());
        if (chunks.isEmpty()) {
            // Every chunk marked for fast retransmission had expired and was abandoned instead.
            return;
        }
        for (var chunk : chunks) {
            builder.add(tcb.makeDataChunk(chunk.tsn(), chunk.data(), false));
        }

        assert !builder.isEmpty();
        association.events.add(new SocketEvent.SendPacket(builder.build()));
        association.counters.packetSent();
    }

    /**
     * Validates that a message can be sent on this socket,
     * rejecting empty payloads, payloads larger than the configured maximum message size, sends
     * while the socket is shutting down and sends while the send queue is full. On rejection, the
     * corresponding error event (preceded by a {@link SocketEvent.Lifecycle.End} when the send
     * options carry a lifecycle id) is added to the event sink before the exception is thrown.
     *
     * @param message     the message to validate
     * @param sendOptions the options of the send operation
     * @throws SendException if the message must not be sent
     */
    void validateSend(Message message, SendOptions sendOptions) throws SendException {
        var lifecycleId = sendOptions.lifecycleId();

        if (!message.payload().hasRemaining()) {
            addErrorEvents(lifecycleId,
                    ErrorKind.PROTOCOL_VIOLATION, "Unable to send empty message");
            throw new SendException.EmptyPayload();
        }
        var payloadLen = message.payload().remaining();
        if (payloadLen > association.options.maxMessageSize()) {
            addErrorEvents(lifecycleId,
                    ErrorKind.PROTOCOL_VIOLATION, "Unable to send too large message");
            throw new SendException.MessageTooLarge(payloadLen, association.options.maxMessageSize());
        }
        switch (association.state()) {
            case State.ShutdownPending _, State.ShutdownSent _,
                 State.ShutdownReceived _, State.ShutdownAckSent _ -> {
                addErrorEvents(lifecycleId,
                        ErrorKind.WRONG_SEQUENCE,
                        "Unable to send message as the socket is shutting down");
                throw new SendException.ShuttingDown();
            }
            default -> {
            }
        }
        if (association.sendQueue.totalBufferedAmount() >= association.options.maxSendBufferSize()
                || association.sendQueue.bufferedAmount(message.streamId())
                        >= association.options.perStreamSendQueueLimit()) {
            addErrorEvents(lifecycleId,
                    ErrorKind.RESOURCE_EXHAUSTION,
                    "Unable to send message as the send queue is full");
            throw new SendException.ResourceExhaustion();
        }
    }

    /**
     * Adds the events reporting a rejected send to the event sink: a
     * {@link SocketEvent.Lifecycle.End} when the send options carry a lifecycle id, followed by the
     * {@link SocketEvent.Error}.
     *
     * @param lifecycleId the lifecycle id of the send operation, if any
     * @param kind        the kind of the error
     * @param message     a description of the error
     */
    private void addErrorEvents(Optional<LifecycleId> lifecycleId,
                                ErrorKind kind, String message) {
        if (lifecycleId.isPresent()) {
            association.events.add(new SocketEvent.Lifecycle.End(lifecycleId.get()));
        }
        association.events.add(new SocketEvent.Error(kind, message));
    }
}
