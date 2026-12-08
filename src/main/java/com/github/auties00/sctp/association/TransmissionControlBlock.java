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

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.SctpImplementation;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.timer.BackoffAlgorithm;
import com.github.auties00.sctp.association.EventSink;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.parameter.OutgoingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.receive.DataTracker;
import com.github.auties00.sctp.receive.ReassemblyQueue;
import com.github.auties00.sctp.transmit.RetransmissionQueue;
import com.github.auties00.sctp.transmit.RetransmissionTimeoutCalculator;

import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;

/**
 * The Transmission Control Block of an SCTP association: the per-association state
 * (verification tags,
 * initial TSNs, the negotiated {@code Capabilities}) together with the receive-side
 * ({@link DataTracker}, {@link ReassemblyQueue}) and send-side ({@link RetransmissionQueue},
 * {@link RetransmissionTimeoutCalculator}) subsystems and the outgoing stream reset request
 * state machine of <a href="https://datatracker.ietf.org/doc/html/rfc6525">RFC 6525</a>.
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-1.3-2.28.1">RFC 9260,
 * section 1.3</a>.
 */
final class TransmissionControlBlock {
    private final int myVerificationTag;
    private final TransmissionSequenceNumber myInitialTsn;
    private final int peerVerificationTag;
    private final TransmissionSequenceNumber peerInitialTsn;
    private final long tieTag;
    private final DataTracker dataTracker;
    private final ReassemblyQueue reassemblyQueue;
    private final RetransmissionQueue retransmissionQueue;
    private final RetransmissionTimeoutCalculator rto;
    private final Capabilities capabilities;

    /**
     * The next sequence number for outgoing stream requests, as raw u32 bits.
     */
    private int nextOutgoingResetReqSeqNbr;

    private final BackoffTimer reconfigTimer;

    /**
     * The current stream request operation.
     */
    private ResetRequest currentResetRequest;

    /**
     * For incoming requests: last processed request sequence number, as raw u32 bits.
     */
    private int lastProcessedReqSeqNbr;

    private ReconfigurationResponseParameter.Result lastProcessedReqResult;

    private final int localPort;
    private final int remotePort;
    private final int maxPacketSize;

    /**
     * The detected SCTP implementation of the peer.
     */
    private SctpImplementation peerImplementation;

    /**
     * Rate limiting of duplicate FORWARD-TSN chunks (see RFC 3758, section 3.5): the new
     * cumulative TSN of the last sent FORWARD-TSN, or null when none was sent yet.
     */
    private TransmissionSequenceNumber lastForwardTsn;

    /**
     * The earliest time at which a duplicate of the last sent FORWARD-TSN chunk may be sent.
     */
    private SocketTime limitForwardTsnUntil;

    /**
     * Creates a transmission control block.
     *
     * @param options             the socket options
     * @param myVerificationTag   the verification tag chosen by the local endpoint, as raw u32
     *                            bits
     * @param myInitialTsn        the initial TSN chosen by the local endpoint
     * @param peerVerificationTag the verification tag chosen by the peer, as raw u32 bits
     * @param peerInitialTsn      the initial TSN chosen by the peer
     * @param tieTag              the tie tag of the association, as raw u64 bits
     * @param aRwnd               the peer's announced receiver window, as raw u32 bits
     * @param capabilities        the negotiated capabilities of the association
     * @param events              the sink where the subsystems publish their events
     */
    TransmissionControlBlock(SctpOptions options,
                             int myVerificationTag,
                             TransmissionSequenceNumber myInitialTsn,
                             int peerVerificationTag,
                             TransmissionSequenceNumber peerInitialTsn,
                             long tieTag,
                             int aRwnd,
                             Capabilities capabilities,
                             EventSink events) {
        this.myVerificationTag = myVerificationTag;
        this.myInitialTsn = myInitialTsn;
        this.peerVerificationTag = peerVerificationTag;
        this.peerInitialTsn = peerInitialTsn;
        this.tieTag = tieTag;
        this.dataTracker = new DataTracker(peerInitialTsn, options);
        this.reassemblyQueue = new ReassemblyQueue(
                options.maxReceiverWindowBufferSize(),
                options.maxReceivedMessageSize(),
                capabilities.messageInterleaving());
        this.retransmissionQueue = new RetransmissionQueue(
                events,
                myInitialTsn,
                aRwnd,
                options,
                capabilities.partialReliability(),
                capabilities.messageInterleaving());
        this.rto = new RetransmissionTimeoutCalculator(options);
        this.capabilities = capabilities;
        this.nextOutgoingResetReqSeqNbr = myInitialTsn.value();
        this.reconfigTimer = new BackoffTimer(
                options.rtoInitial(),
                BackoffAlgorithm.EXPONENTIAL,
                OptionalInt.empty(),
                options.maxTimerBackoffDuration());
        this.currentResetRequest = new ResetRequest.None();
        this.lastProcessedReqSeqNbr = peerInitialTsn.value() - 1; // wraps on underflow by design
        this.lastProcessedReqResult = ReconfigurationResponseParameter.Result.SUCCESS_NOTHING_TO_DO;
        this.localPort = options.localPort();
        this.remotePort = options.remotePort();
        this.maxPacketSize = SctpMath.roundDownTo4(options.mtu());
        this.peerImplementation = SctpImplementation.UNKNOWN;
        this.limitForwardTsnUntil = SocketTime.zero();
    }

    /**
     * Returns the verification tag chosen by the local endpoint.
     *
     * @return the local verification tag, as raw u32 bits
     */
    int myVerificationTag() {
        return myVerificationTag;
    }

    /**
     * Returns the initial TSN chosen by the local endpoint.
     *
     * @return the local initial TSN
     */
    TransmissionSequenceNumber myInitialTsn() {
        return myInitialTsn;
    }

    /**
     * Returns the verification tag chosen by the peer.
     *
     * @return the peer's verification tag, as raw u32 bits
     */
    int peerVerificationTag() {
        return peerVerificationTag;
    }

    /**
     * Returns the initial TSN chosen by the peer.
     *
     * @return the peer's initial TSN
     */
    TransmissionSequenceNumber peerInitialTsn() {
        return peerInitialTsn;
    }

    /**
     * Returns the tie tag of the association.
     *
     * @return the tie tag, as raw u64 bits
     */
    long tieTag() {
        return tieTag;
    }

    /**
     * Returns the receive-side tracker of received TSNs, which produces SACK chunks.
     *
     * @return the data tracker
     */
    DataTracker dataTracker() {
        return dataTracker;
    }

    /**
     * Returns the receive-side queue that reassembles received chunks into messages.
     *
     * @return the reassembly queue
     */
    ReassemblyQueue reassemblyQueue() {
        return reassemblyQueue;
    }

    /**
     * Returns the send-side queue of in-flight chunks.
     *
     * @return the retransmission queue
     */
    RetransmissionQueue retransmissionQueue() {
        return retransmissionQueue;
    }

    /**
     * Returns the retransmission timeout estimator.
     *
     * @return the retransmission timeout estimator
     */
    RetransmissionTimeoutCalculator rto() {
        return rto;
    }

    /**
     * Returns the negotiated capabilities of the association.
     *
     * @return the capabilities
     */
    Capabilities capabilities() {
        return capabilities;
    }

    /**
     * Returns the timer guarding in-flight RE-CONFIG requests.
     *
     * @return the reconfig timer
     */
    BackoffTimer reconfigTimer() {
        return reconfigTimer;
    }

    /**
     * Returns the current stream request operation.
     *
     * @return the current reset request
     */
    ResetRequest currentResetRequest() {
        return currentResetRequest;
    }

    /**
     * Replaces the current stream request operation.
     *
     * @param currentResetRequest the new reset request state
     */
    void setCurrentResetRequest(ResetRequest currentResetRequest) {
        this.currentResetRequest = currentResetRequest;
    }

    /**
     * Returns the detected SCTP implementation of the peer.
     *
     * @return the peer's implementation, or {@link SctpImplementation#UNKNOWN}
     */
    SctpImplementation peerImplementation() {
        return peerImplementation;
    }

    /**
     * Records the detected SCTP implementation of the peer.
     *
     * @param peerImplementation the peer's implementation
     */
    void setPeerImplementation(SctpImplementation peerImplementation) {
        this.peerImplementation = peerImplementation;
    }

    /**
     * Expires chunks with a limited lifetime and adds a FORWARD-TSN (or I-FORWARD-TSN) chunk to
     * {@code builder} if one should be sent. Only duplicates are rate limited: a chunk naming the
     * same new cumulative TSN as the last one sent is held back until {@code min(200 ms, SRTT)}
     * after it, while one that advances the cumulative TSN is sent immediately.
     *
     * @param now     the current time
     * @param builder the packet builder the chunk is added to
     */
    void maybeAddForwardTsn(SocketTime now, SctpPacket.Builder builder) {
        if (!retransmissionQueue.shouldSendForwardTsn(now)) {
            return;
        }
        var chunk = retransmissionQueue.createForwardTsn(builder.bytesRemaining());
        var newCumulativeTsn = switch (chunk) {
            case ForwardTsnChunk forwardTsn -> forwardTsn.newCumulativeTsn();
            case IForwardTsnChunk iForwardTsn -> iForwardTsn.newCumulativeTsn();
            default -> throw new AssertionError("Unexpected FORWARD-TSN chunk " + chunk);
        };
        // From <https://datatracker.ietf.org/doc/html/rfc3758#section-3.5>:
        //
        //   C3) If, after step C1 and C2, the "Advanced.Peer.Ack.Point" is greater than the
        //   Cumulative TSN Ack Point, the data sender MUST send the data receiver a FORWARD TSN
        //   chunk containing the latest value of the "Advanced.Peer.Ack.Point".
        //
        //   IMPLEMENTATION NOTE: An implementation may wish to limit the number of duplicate
        //   FORWARD TSN chunks it sends by [...] waiting a full RTT before sending a duplicate
        //   FORWARD TSN. [...] Any delay applied to the sending of FORWARD TSN chunk SHOULD NOT
        //   exceed 200ms and MUST NOT exceed 500ms.
        //
        // Only duplicates are rate limited. A FORWARD-TSN that advances the cumulative TSN is sent
        // immediately, as delaying it would block the receiver from delivering messages on ordered
        // streams.
        if (newCumulativeTsn.equals(lastForwardTsn) && now.compareTo(limitForwardTsnUntil) < 0) {
            return;
        }
        var cap = Duration.ofMillis(200);
        var srtt = rto.srtt();
        lastForwardTsn = newCumulativeTsn;
        limitForwardTsnUntil = now.plus(cap.compareTo(srtt) <= 0 ? cap : srtt); // min
        builder.add(chunk);
    }

    /**
     * Returns the sequence number of the last processed incoming stream reset request.
     *
     * @return the last processed request sequence number, as raw u32 bits
     */
    int lastProcessedReqSeqNbr() {
        return lastProcessedReqSeqNbr;
    }

    /**
     * Updates the sequence number of the last processed incoming stream reset request.
     *
     * @param lastProcessedReqSeqNbr the last processed request sequence number, as raw u32 bits
     */
    void setLastProcessedReqSeqNbr(int lastProcessedReqSeqNbr) {
        this.lastProcessedReqSeqNbr = lastProcessedReqSeqNbr;
    }

    /**
     * Returns the result of the last processed incoming stream reset request.
     *
     * @return the last processed request result
     */
    ReconfigurationResponseParameter.Result lastProcessedReqResult() {
        return lastProcessedReqResult;
    }

    /**
     * Updates the result of the last processed incoming stream reset request.
     *
     * @param lastProcessedReqResult the last processed request result
     */
    void setLastProcessedReqResult(ReconfigurationResponseParameter.Result lastProcessedReqResult) {
        this.lastProcessedReqResult = lastProcessedReqResult;
    }

    /**
     * Wraps data in the data chunk variant negotiated for this association: an I-DATA chunk when
     * message interleaving is used, a DATA chunk otherwise.
     *
     * @param tsn          the transmission sequence number of the chunk
     * @param data         the data to wrap
     * @param immediateAck whether to set the I (Immediate SACK) bit
     * @return the data chunk
     */
    Chunk makeDataChunk(TransmissionSequenceNumber tsn, DataFragment data, boolean immediateAck) {
        if (capabilities.messageInterleaving()) {
            return new IDataChunk(tsn, data, immediateAck);
        }
        return new DataChunk(tsn, data, immediateAck);
    }

    /**
     * Adds the current stream reset request to a packet as a RE-CONFIG chunk.
     * A {@link ResetRequest.Prepared} request is
     * first allocated the next request sequence number and moved to
     * {@link ResetRequest.Inflight}; an in-flight or deferred request is re-sent with its
     * existing sequence number. Must not be called when the current reset request is
     * {@link ResetRequest.None}.
     *
     * @param builder the packet builder to add the RE-CONFIG chunk to
     */
    void addPreparedSsnResetRequest(SctpPacket.Builder builder) {
        assert currentResetRequest instanceof ResetRequest.Prepared
                || currentResetRequest instanceof ResetRequest.Inflight
                || currentResetRequest instanceof ResetRequest.Deferred;

        if (currentResetRequest instanceof ResetRequest.Prepared(PreparedResetRequest request)) {
            currentResetRequest = new ResetRequest.Inflight(
                    new InflightResetRequest(nextOutgoingResetReqSeqNbr, request));
            nextOutgoingResetReqSeqNbr = nextOutgoingResetReqSeqNbr + 1; // wraps on overflow by design
        }

        var inflight = switch (currentResetRequest) {
            case ResetRequest.Inflight(InflightResetRequest request) -> request;
            case ResetRequest.Deferred(InflightResetRequest request) -> request;
            default -> throw new IllegalStateException("unreachable");
        };

        builder.add(new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                inflight.requestSequenceNumber(),
                inflight.requestSequenceNumber(),
                inflight.request().senderLastAssignedTsn(),
                inflight.request().streams()))));
    }

    /**
     * Returns how many streams one Outgoing SSN Reset Request can list in a RE-CONFIG chunk of at
     * most {@code bytes} bytes: the chunk header, the parameter's 16 fixed bytes and two bytes per
     * stream, padded to four bytes.
     *
     * @param bytes the room left in the packet
     * @return the streams that fit, zero when not even one does
     */
    static int maxStreamsPerResetRequest(int bytes) {
        // A 4-byte chunk header, then the parameter's 4-byte header and 12 bytes of sequence
        // numbers and TSN
        var room = bytes - 4 - 16;
        // An odd count is padded by two bytes, so only even counts use the room exactly
        return room < 4 ? 0 : (room / 4) * 2;
    }

    /**
     * Starts an outgoing stream reset request for the provided streams: pauses the streams in the
     * retransmission queue, prepares
     * the request with the sender's last assigned TSN, starts the reconfig timer with the current
     * RTO and adds the request to the provided packet.
     *
     * @param now     the current time on the socket's timeline
     * @param streams the outgoing streams to reset; must not be empty and must fit the packet
     *                (see {@link #maxStreamsPerResetRequest(int)})
     * @param builder the packet builder to add the RE-CONFIG chunk to
     */
    void startSsnResetRequest(SocketTime now, List<StreamId> streams, SctpPacket.Builder builder) {
        assert !streams.isEmpty();
        assert streams.size() <= maxStreamsPerResetRequest(builder.bytesRemaining());
        retransmissionQueue.beginResetStreams();
        currentResetRequest = new ResetRequest.Prepared(new PreparedResetRequest(
                retransmissionQueue.lastAssignedTsn(),
                streams));
        reconfigTimer.setDuration(rto.rto());
        reconfigTimer.start(now);
        addPreparedSsnResetRequest(builder);
    }

    /**
     * Creates a packet builder addressed to the peer: the peer's
     * verification tag, the association's ports and the MTU-derived maximum packet size, with the
     * checksum disabled when zero checksum was negotiated.
     *
     * @return a new packet builder
     */
    SctpPacket.Builder newPacket() {
        var b = SctpPacket.builder(
                peerVerificationTag,
                localPort,
                remotePort,
                maxPacketSize);
        b.writeChecksum(!capabilities.zeroChecksum());
        return b;
    }

    /**
     * Returns whether this block blocks the socket from being handed over, as a bitmask of
     * reasons: the readiness of the receive- and
     * send-side subsystems, plus {@link HandoverReadiness#PENDING_STREAM_RESET_REQUEST} when a
     * stream reset request is in progress.
     *
     * @return the handover readiness of this block
     */
    HandoverReadiness handoverReadiness() {
        var streamResetReadiness = currentResetRequest instanceof ResetRequest.None
                ? HandoverReadiness.READY
                : HandoverReadiness.PENDING_STREAM_RESET_REQUEST;

        return streamResetReadiness
                .or(dataTracker.handoverReadiness())
                .or(reassemblyQueue.handoverReadiness())
                .or(retransmissionQueue.handoverReadiness());
    }

    /**
     * Contributes this block's fields to a handover state snapshot.
     * As {@link SuspendedAssociation} is immutable, this
     * returns an updated copy of the provided state instead of mutating it: the tags, initial
     * TSNs, tie tag, capabilities and stream reset sequence numbers are filled in first, and the
     * receive- and send-side subsystems then contribute their own fields.
     *
     * @param state the handover state to contribute to
     * @return a copy of the provided state with this block's fields filled in
     */
    SuspendedAssociation addToHandoverState(SuspendedAssociation state) {
        var handoverCapabilities = new SuspendedAssociation.Capabilities(
                capabilities.partialReliability(),
                capabilities.messageInterleaving(),
                capabilities.reconfig(),
                capabilities.zeroChecksum(),
                capabilities.negotiatedMaximumIncomingStreams(),
                capabilities.negotiatedMaximumOutgoingStreams());

        var rx = state.receive();
        var newRx = new SuspendedAssociation.Receive(
                rx.seenPacket(),
                rx.lastCumulativeAckedTsn(),
                rx.lastAssembledTsn(),
                rx.lastCompletedDeferredResetReqSn(),
                Integer.toUnsignedLong(lastProcessedReqSeqNbr),
                rx.orderedStreams(),
                rx.unorderedStreams());
        var tx = state.transmission();
        var newTx = new SuspendedAssociation.Transmission(
                tx.nextTsn(),
                Integer.toUnsignedLong(nextOutgoingResetReqSeqNbr),
                tx.cwnd(),
                tx.advertisedReceiverWindow(),
                tx.ssthresh(),
                tx.partialBytesAcked(),
                tx.streams());
        var updated = new SuspendedAssociation(
                state.socketState(),
                Integer.toUnsignedLong(myVerificationTag),
                Integer.toUnsignedLong(myInitialTsn.value()),
                Integer.toUnsignedLong(peerVerificationTag),
                Integer.toUnsignedLong(peerInitialTsn.value()),
                tieTag,
                handoverCapabilities,
                newTx,
                newRx);
        updated = dataTracker.addToHandoverState(updated);
        updated = reassemblyQueue.addToHandoverState(updated);
        updated = retransmissionQueue.addToHandoverState(updated);
        return updated;
    }

    /**
     * Restores this block from a handover state snapshot.
     *
     * @param state the handover state to restore from
     */
    void restoreFromState(SuspendedAssociation state) {
        lastProcessedReqSeqNbr = (int) state.receive().lastCompletedResetReqSn();
        nextOutgoingResetReqSeqNbr = (int) state.transmission().nextResetReqSn();

        dataTracker.restoreFromState(state);
        reassemblyQueue.restoreFromState(state);
        retransmissionQueue.restoreFromState(state);
    }
}
