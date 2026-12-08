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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.timer.BackoffAlgorithm;
import com.github.auties00.sctp.association.EventSink;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.OutgoingMessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.jfr.CongestionWindowEvent;
import com.github.auties00.sctp.jfr.RetransmitEvent;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;

import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;
import java.util.StringJoiner;

/**
 * The retransmission queue is responsible for sent, not yet acked, DATA chunks: it hands out
 * chunks to send (both new data produced from the {@link SendQueue} and chunks scheduled for
 * retransmission), processes incoming SACKs against an {@link OutstandingData} window, drives the
 * T3-RTX retransmission timer and implements the congestion control algorithms of
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-7.2">RFC 9260, section 7.2</a>
 * (slow start, congestion avoidance and fast retransmit/fast recovery), as well as the partial
 * reliability extension (<a href="https://datatracker.ietf.org/doc/html/rfc3758">RFC 3758</a>) by
 * expiring chunks and creating FORWARD-TSN/I-FORWARD-TSN chunks.
 *
 * <p>All congestion control state ({@code cwnd}, {@code ssthresh}, {@code partialBytesAcked}) is
 * kept with pure integer arithmetic to preserve bit-for-bit parity with the reference
 * implementation.
 */
public final class RetransmissionQueue {
    private static final System.Logger LOGGER =
            System.getLogger(RetransmissionQueue.class.getName());

    private final int mtu;

    private final int cwndMtusMin;

    // Stored for parity with the reference implementation; currently unused, as upstream.
    @SuppressWarnings("unused")
    private final int avoidFragmentationCwndMtus;

    // If the peer supports RFC 3758 (SCTP Partial Reliability Extension).
    private final boolean partialReliability;

    // The size of the data chunk (DATA/I-DATA) header that is used.
    private final int dataChunkHeaderSize;

    // If RFC 8260 message interleaving is active.
    private final boolean useMessageInterleaving;

    // Congestion Window. Number of bytes that may be in-flight (sent, not acked).
    private long cwnd;

    // The peer's last "Advertised Receiver Window", as indicated in inbound SACKs.
    private long aRwnd;

    // Slow start threshold. See RFC 9260.
    private long ssthresh;

    // Partial bytes acked. See RFC 9260.
    private long partialBytesAcked;

    // See Metrics#retransmittedPackets().
    private long rtxPacketsCount;

    // See Metrics#retransmittedBytes().
    private long rtxBytesCount;

    // If set, fast recovery is enabled until this TSN has been cumulative acked.
    private TransmissionSequenceNumber fastRecoveryExitTsn; // nullable

    // All the outstanding data chunks that are in-flight and that have not been cumulative acked.
    // Note that it also contains chunks that have been acked in gap ack blocks.
    private final OutstandingData outstandingData;

    private final BackoffTimer t3Rtx;

    private final EventSink events;

    /**
     * Creates an empty retransmission queue.
     *
     * @param events                      the sink that receives generated events
     * @param myInitialTsn                the TSN of the first DATA chunk that will be sent
     * @param aRwnd                       the peer's initial advertised receiver window, as raw
     *                                    u32 bits
     * @param options                     the socket options
     * @param supportsPartialReliability  whether the peer supports RFC 3758 (SCTP Partial
     *                                    Reliability Extension)
     * @param useMessageInterleaving      whether RFC 8260 message interleaving is active
     */
    public RetransmissionQueue(EventSink events, TransmissionSequenceNumber myInitialTsn, int aRwnd, SctpOptions options,
                               boolean supportsPartialReliability,
                               boolean useMessageInterleaving) {
        var dataChunkHeaderSize =
                useMessageInterleaving ? IDataChunk.HEADER_SIZE : DataChunk.HEADER_SIZE;
        this.mtu = options.mtu();
        this.cwndMtusMin = options.cwndMtusMin();
        this.avoidFragmentationCwndMtus = options.avoidFragmentationCwndMtus();
        this.partialReliability = supportsPartialReliability;
        this.dataChunkHeaderSize = dataChunkHeaderSize;
        this.useMessageInterleaving = useMessageInterleaving;
        this.cwnd = (long) options.cwndMtusInitial() * options.mtu();
        this.aRwnd = Integer.toUnsignedLong(aRwnd);
        this.ssthresh = Integer.toUnsignedLong(aRwnd);
        this.partialBytesAcked = 0;
        this.rtxPacketsCount = 0;
        this.rtxBytesCount = 0;
        this.fastRecoveryExitTsn = null;
        this.outstandingData = new OutstandingData(dataChunkHeaderSize, myInitialTsn.minus(1));
        this.t3Rtx = new BackoffTimer(
                options.rtoInitial(),
                BackoffAlgorithm.EXPONENTIAL,
                OptionalInt.empty(),
                options.maxTimerBackoffDuration());
        this.events = events;
    }

    private void startT3RtxIfOutstandingData(SocketTime now) {
        // Note: Can't use `unackedItems` as that one doesn't count chunks to be retransmitted.
        if (outstandingData.isEmpty()) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.2-2.2.1>:
            //
            //   Whenever all outstanding data sent to an address have been acknowledged, turn off
            //   the T3-rtx timer of that address.
        } else {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.2>:
            //
            //   Whenever a SACK chunk is received that acknowledges the DATA chunk with the
            //   earliest outstanding TSN for that address, restart the T3-rtx timer for that
            //   address with its current RTO (if there is still outstanding data on that address).
            //
            //   Whenever a SACK chunk is received missing a TSN that was previously acknowledged
            //   via a Gap Ack Block, start the T3-rtx for the destination address to which the DATA
            //   chunk was originally transmitted if it is not already running.
            if (!t3Rtx.isRunning()) {
                t3Rtx.start(now);
            }
        }
    }

    /**
     * Returns the next time the retransmission timer will expire.
     *
     * @return the next expiration time, or {@code null} if the timer is not running
     */
    public SocketTime nextTimeout() {
        return t3Rtx.nextExpiry();
    }

    private boolean isSackValid(SackChunk sack) {
        // Important not to drop SACKs with identical TSN to that previously received, as the gap
        // ACK blocks or dup TSN fields may have changed.
        if (sack.cumulativeTsnAck().compareTo(outstandingData.lastCumulativeAckedTsn()) < 0) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.2.1-5.4.2.1.1>:
            //
            //   If Cumulative TSN Ack is less than the Cumulative TSN Ack Point, then drop the SACK
            //   chunk. Since Cumulative TSN Ack is monotonically increasing, a SACK chunk whose
            //   Cumulative TSN Ack is less than the Cumulative TSN Ack Point indicates an
            //   out-of-order SACK chunk.
            return false;
        }
        return sack.cumulativeTsnAck().compareTo(outstandingData.highestOutstandingTsn()) <= 0;
    }

    private void maybeExitFastRecovery(TransmissionSequenceNumber cumulativeTsnAck) {
        if (fastRecoveryExitTsn != null && cumulativeTsnAck.compareTo(fastRecoveryExitTsn) >= 0) {
            fastRecoveryExitTsn = null;
        }
    }

    private boolean isInFastRecovery() {
        return fastRecoveryExitTsn != null;
    }

    private CongestionPhase phase() {
        return cwnd <= ssthresh
                ? CongestionPhase.SLOW_START
                : CongestionPhase.CONGESTION_AVOIDANCE;
    }

    /**
     * Emits a {@link CongestionWindowEvent} carrying the current congestion control state, if the
     * event is enabled by a running JFR recording. Called right after {@code cwnd} or
     * {@code ssthresh} is adjusted; a single static check when disabled.
     */
    private void commitCongestionWindowEvent() {
        if (CongestionWindowEvent.enabled()) {
            var event = new CongestionWindowEvent();
            event.cwnd = cwnd;
            event.ssthresh = ssthresh;
            event.phase = phase().name();
            if (event.shouldCommit()) {
                event.commit();
            }
        }
    }

    /**
     * Emits a {@link RetransmitEvent}, if the event is enabled by a running JFR recording.
     * Called when chunks are handed out for retransmission; a single static check when disabled.
     *
     * @param fast       true for a fast retransmission, false for a T3-RTX-driven one
     * @param chunkCount the number of DATA chunks retransmitted
     */
    private static void commitRetransmitEvent(boolean fast, int chunkCount) {
        if (RetransmitEvent.enabled()) {
            var event = new RetransmitEvent();
            event.fast = fast;
            event.chunkCount = chunkCount;
            if (event.shouldCommit()) {
                event.commit();
            }
        }
    }

    private void handleIncreasedCumulativeTsnAck(int unackedPacketBytes,
                                                 int totalPacketBytesAcked) {
        // Allow some margin for classifying as fully utilized, due to e.g. that too small packets
        // are not sent + overhead.
        var isFullyUtilized = unackedPacketBytes + mtu >= cwnd;
        var oldCwnd = cwnd;

        // TODO: Make the implementation compliant with RFC 9260.
        switch (phase()) {
            case SLOW_START -> {
                if (isFullyUtilized && !isInFastRecovery()) {
                    // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.1>:
                    //
                    //   When cwnd is less than or equal to ssthresh, an SCTP endpoint MUST use the
                    //   slow-start algorithm to increase cwnd only if the current congestion window
                    //   is being fully utilized and the data sender is not in Fast Recovery. Only
                    //   when these two conditions are met can the cwnd be increased; otherwise, the
                    //   cwnd MUST NOT be increased. If these conditions are met, then cwnd MUST be
                    //   increased by, at most, the lesser of
                    //
                    //   1. the total size of the previously outstanding DATA chunk(s) acknowledged
                    //      and
                    //
                    //   2. L times the destination's PMDCS.
                    cwnd += Math.min(totalPacketBytesAcked, mtu);
                    LOGGER.log(System.Logger.Level.DEBUG,
                            () -> "SS increase cwnd=" + cwnd + " (" + oldCwnd + ")");
                    commitCongestionWindowEvent();
                }
            }
            case CONGESTION_AVOIDANCE -> {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.2>:
                //
                //   Whenever cwnd is greater than ssthresh, upon each SACK chunk arrival, increase
                //   partial_bytes_acked by the total number of bytes (including the chunk header
                //   and the padding) of all new DATA chunks acknowledged in that SACK chunk,
                //   including chunks acknowledged by the new Cumulative TSN Ack, by Gap Ack Blocks,
                //   and by the number of bytes of duplicated chunks reported in Duplicate TSNs.
                var oldPba = partialBytesAcked;
                partialBytesAcked += totalPacketBytesAcked;
                if (partialBytesAcked >= cwnd && isFullyUtilized) {
                    // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.2>:
                    //
                    //   When (1) partial_bytes_acked is equal to or greater than cwnd and (2)
                    //   before the arrival of the SACK chunk the sender had cwnd or more bytes of
                    //   data outstanding (i.e., before the arrival of the SACK chunk, flightsize
                    //   was greater than or equal to cwnd), partial_bytes_acked is reset to
                    //   (partial_bytes_acked - cwnd). Next, cwnd is increased by PMDCS.
                    //
                    // Errata: <https://datatracker.ietf.org/doc/html/rfc8540#section-3.12>
                    partialBytesAcked -= cwnd;
                    cwnd += mtu;
                    LOGGER.log(System.Logger.Level.DEBUG,
                            () -> "CA increase cwnd=" + cwnd + " (" + oldCwnd + "), ssthresh="
                                    + ssthresh + ", pba=" + partialBytesAcked + " (" + oldPba
                                    + ")");
                    commitCongestionWindowEvent();
                } else {
                    LOGGER.log(System.Logger.Level.DEBUG,
                            () -> "CA unchanged cwnd=" + cwnd + " (" + oldCwnd + "), ssthresh="
                                    + ssthresh + ", pba=" + partialBytesAcked + " (" + oldPba
                                    + ")");
                }
            }
        }
    }

    private void handlePacketLoss(TransmissionSequenceNumber highestTsnAcked) {
        // TODO: Why is `highestTsnAcked` not used.
        if (!isInFastRecovery()) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.2.1>:
            //
            //   If not in Fast Recovery, adjust the ssthresh and cwnd of the destination
            //   address(es) to which the missing DATA chunks were last sent, according to the
            //   formula described in Section 7.2.3.
            var oldCwnd = cwnd;
            var oldPba = partialBytesAcked;
            ssthresh = Math.max(cwnd / 2, (long) cwndMtusMin * mtu);
            cwnd = ssthresh;
            partialBytesAcked = 0;
            LOGGER.log(System.Logger.Level.DEBUG,
                    () -> "packet loss detected (not fast recovery). cwnd=" + cwnd + " (" + oldCwnd
                            + "), ssthresh=" + ssthresh + ", pba=" + partialBytesAcked + " ("
                            + oldPba + ")");
            commitCongestionWindowEvent();

            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.6.1>:
            //
            //   If not in Fast Recovery, enter Fast Recovery and mark the highest outstanding TSN
            //   as the Fast Recovery exit point.
            fastRecoveryExitTsn = outstandingData.highestOutstandingTsn();
            LOGGER.log(System.Logger.Level.DEBUG,
                    () -> "fast recovery initiated with exit_point=" + fastRecoveryExitTsn);
        } else {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.6.1>:
            //
            //   While in Fast Recovery, the ssthresh and cwnd SHOULD NOT change for any
            //   destinations due to a subsequent Fast Recovery event (i.e., one SHOULD NOT reduce
            //   the cwnd further due to a subsequent Fast Retransmit).
            LOGGER.log(System.Logger.Level.DEBUG,
                    () -> "packet loss detected (fast recovery). No changes.");
        }
    }

    /**
     * Updates the retransmission timer's duration with a newly calculated RTO.
     *
     * @param rto the new retransmission timeout
     */
    public void updateRto(Duration rto) {
        t3Rtx.setDuration(rto);
    }

    /**
     * Handles a received SACK.
     *
     * @param now  the current time
     * @param sack the received SACK chunk
     * @return {@link SackResult.Valid} if the SACK was processed, and {@link SackResult.Invalid}
     *         if it was discarded due to received out-of-order and not relevant
     */
    public SackResult handleSack(SocketTime now, SackChunk sack) {
        if (!isSackValid(sack)) {
            return new SackResult.Invalid();
        }

        var oldLastCumulativeTsnAck = outstandingData.lastCumulativeAckedTsn();
        var oldUnackedPacketBytes = outstandingData.unackedPacketBytes();
        var oldUnackedPayloadBytes = outstandingData.unackedPayloadBytes();
        var oldRwnd = rwnd();

        var rtt = sack.gapAckBlocks().isEmpty()
                ? outstandingData.measureRtt(now, sack.cumulativeTsnAck())
                : null;

        // Exit fast recovery before continuing processing, in case it needs to go into fast
        // recovery again due to new reported packet loss.
        maybeExitFastRecovery(sack.cumulativeTsnAck());

        var ackInfo = outstandingData.handleSack(
                now,
                sack.cumulativeTsnAck(),
                sack.gapAckBlocks(),
                isInFastRecovery());

        // Add lifecycle events for delivered messages.
        for (var lid : ackInfo.ackedLifecycleIds) {
            events.add(new SocketEvent.Lifecycle.Delivered(lid));
            events.add(new SocketEvent.Lifecycle.End(lid));
        }
        for (var lid : ackInfo.abandonedLifecycleIds) {
            events.add(new SocketEvent.Lifecycle.MaybeExpired(lid));
            events.add(new SocketEvent.Lifecycle.End(lid));
        }

        // Update of outstandingData is now done. Congestion control remains.
        aRwnd = Integer.toUnsignedLong(sack.aRwnd());

        LOGGER.log(System.Logger.Level.DEBUG,
                () -> "Received SACK, cum_tsn_ack=" + sack.cumulativeTsnAck() + " ("
                        + oldLastCumulativeTsnAck + "), unacked_payload_bytes="
                        + outstandingData.unackedPayloadBytes() + " (" + oldUnackedPayloadBytes
                        + "), rwnd=" + rwnd() + " (" + oldRwnd + ")");

        if (sack.cumulativeTsnAck().compareTo(oldLastCumulativeTsnAck) > 0) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.2-2.3.1>:
            //
            //   Whenever a SACK chunk is received that acknowledges the DATA chunk with the
            //   earliest outstanding TSN for that address, restart the T3-rtx timer for that
            //   address with its current RTO (if there is still outstanding data on that address).
            //
            // Note: It may be started again in a bit further down.
            t3Rtx.stop();

            handleIncreasedCumulativeTsnAck(oldUnackedPacketBytes, ackInfo.packetBytesAcked);
        }

        if (ackInfo.hasPacketLoss) {
            handlePacketLoss(ackInfo.highestTsnAcked);
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-8.2-3>:
        //
        //   When an outstanding TSN is acknowledged [...] the endpoint SHOULD clear the error
        //   counter [...].
        var resetErrorCounter = ackInfo.payloadBytesAcked > 0;

        startT3RtxIfOutstandingData(now);

        return new SackResult.Valid(rtt, resetErrorCounter);
    }

    /**
     * Handles the retransmission timer.
     *
     * @param now the current time
     * @return {@code true} if the timer expired
     */
    public boolean handleTimeout(SocketTime now) {
        // TODO: Make the implementation compliant with RFC 9260.

        if (!t3Rtx.expire(now)) {
            return false;
        }

        var oldCwnd = cwnd;
        var oldUnackedPacketBytes = unackedPacketBytes();

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.3>:
        //
        //   E1)  For the destination address for which the timer expires, adjust its ssthresh with
        //        rules defined in Section 7.2.3 and set cwnd = PMDCS.
        ssthresh = Math.max(cwnd / 2, 4L * mtu);

        cwnd = mtu;

        // Errata: <https://datatracker.ietf.org/doc/html/rfc8540#section-3.11>
        partialBytesAcked = 0;

        // The expiry ends Fast Recovery, as a retransmission timeout ends recovery in TCP (RFC
        // 6582 section 3.2, RFC 5681 section 3.1): section 7.2.3 restarts the sender in slow
        // start from one PMDCS, and section 7.2.1 forbids raising cwnd while in Fast Recovery,
        // so keeping the exit point set before the expiry would hold cwnd at one PMDCS until
        // the whole old flight, every chunk of which `nackAll` marks below, is acknowledged.
        fastRecoveryExitTsn = null;

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.3>:
        //
        //   E2)  For the destination address for which the timer expires, set RTO = RTO * 2 ("back
        //        off the timer").  The maximum value discussed in rule C7 above ('RTO.Max') MAY be
        //        used to provide an upper bound to this doubling operation.
        //
        // This is already done by the timer implementation.
        //
        //   Determine how many of the earliest (i.e., lowest TSN) outstanding DATA chunks for the
        //   address for which the T3-rtx has expired will fit into a single packet [...]
        //
        //   Note: Any DATA chunks that were sent to the address for which the T3-rtx timer expired
        //   but did not fit in one MTU (rule E3 above) should be marked for retransmission and sent
        //   as soon as cwnd allows (normally, when a SACK arrives).
        outstandingData.nackAll(now);

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.3>:
        //
        //   E4)  Start the retransmission timer T3-rtx on the destination address to which the
        //        retransmission is sent if rule R1 above indicates to do so.
        //
        // This is already done by the timer implementation.

        LOGGER.log(System.Logger.Level.DEBUG,
                () -> "t3-rtx expired. new cwnd=" + cwnd + " (" + oldCwnd + "), ssthresh="
                        + ssthresh + ", unacked_packet_bytes " + unackedPacketBytes() + " ("
                        + oldUnackedPacketBytes + ")");
        commitCongestionWindowEvent();
        return true;
    }

    /**
     * Returns whether there are chunks scheduled for fast retransmission.
     *
     * @return true if there are chunks to fast retransmit
     */
    public boolean hasDataToBeFastRetransmitted() {
        return outstandingData.hasDataToBeFastRetransmitted();
    }

    /**
     * Returns a list of chunks to "fast retransmit" that would fit in one SCTP packet with
     * {@code bytesRemainingInPacket} bytes available. The current value of {@code cwnd} is
     * ignored. Chunks that have expired are abandoned instead of being returned, so the list is
     * empty when every chunk marked for fast retransmission has expired.
     *
     * @param now                    the current time
     * @param bytesRemainingInPacket the number of bytes available in the packet
     * @return the chunks to fast retransmit
     */
    public List<SentChunk> getChunksForFastRetransmit(SocketTime now,
                                                      int bytesRemainingInPacket) {
        assert SctpMath.isDivisibleBy4(bytesRemainingInPacket);

        var oldUnackedPacketBytes = unackedPacketBytes();

        var toBeSent = outstandingData.drainChunksToFastRetransmit(now, bytesRemainingInPacket);
        if (toBeSent.isEmpty()) {
            // Every chunk marked for fast retransmission had expired and was abandoned.
            return toBeSent;
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.4.1>:
        //
        //   Restart the T3-rtx timer only if [...] the endpoint is retransmitting the first
        //   outstanding DATA chunk sent to that address.
        if (toBeSent.getFirst().tsn().equals(outstandingData.lastCumulativeAckedTsn().plus(1))) {
            t3Rtx.stop();
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.2-2.1.1>:
        //
        //   Every time a DATA chunk is sent to any address (including a retransmission), if the
        //   T3-rtx timer of that address is not running, start it running so that it will expire
        //   after the RTO of that address.
        if (!t3Rtx.isRunning()) {
            t3Rtx.start(now);
        }

        var packetBytesRetransmitted = packetBytes(toBeSent);

        rtxPacketsCount += 1;
        rtxBytesCount += packetBytesRetransmitted;
        commitRetransmitEvent(true, toBeSent.size());

        LOGGER.log(System.Logger.Level.DEBUG,
                () -> "Fast-retransmitting TSN " + joinTsns(toBeSent) + " - "
                        + packetBytesRetransmitted + " bytes. unacked_packet_bytes="
                        + unackedPacketBytes() + " (" + oldUnackedPacketBytes + ")");

        return toBeSent;
    }

    /**
     * Returns a list of chunks to send.
     *
     * <p>Note that {@link #shouldSendForwardTsn(SocketTime)} must be called prior to this method,
     * to abandon expired chunks, as this method will not expire any chunks.
     *
     * @param now                    the current time
     * @param bytesRemainingInPacket the maximum total size of chunks returned. Note that this
     *                               could be further limited by the congestion control window
     * @param produce                a function that will be called when it needs to backfill new
     *                               data. The first argument refers to how many payload bytes
     *                               that may be produced, not including any headers, and the
     *                               second argument contains a list of messages to discard before
     *                               producing any chunks, as those have expired already
     * @return the chunks to send
     */
    public List<SentChunk> getChunksToSend(SocketTime now, int bytesRemainingInPacket,
                                           ChunkProducer produce) {
        assert SctpMath.isDivisibleBy4(bytesRemainingInPacket);

        var oldUnackedPacketBytes = unackedPacketBytes();
        var oldRwnd = rwnd();

        var maxBytes = SctpMath.roundDownTo4(
                (int) Math.min(maxBytesToSend(), bytesRemainingInPacket));
        if (unackedItems() == 0 && outstandingData.hasDataToBeRetransmitted()) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.1>:
            //
            //   B)  [...] If data is available, the sender SHOULD exceed cwnd by up to (PMDCS - 1)
            //       bytes on a new data transmission if the flightsize does not currently reach
            //       cwnd. The breach of cwnd MUST constitute one packet only.
            //
            // With nothing in flight, the earliest chunk waiting for retransmission is therefore
            // sent whatever its size, as the chunks are retransmitted in TSN order and one larger
            // than cwnd would otherwise never be.
            maxBytes = SctpMath.roundDownTo4(bytesRemainingInPacket);
        }
        var toBeSent = outstandingData.drainChunksToRetransmit(now, maxBytes);
        var packetBytesRetransmitted = packetBytes(toBeSent);
        maxBytes -= packetBytesRetransmitted;

        if (!toBeSent.isEmpty()) {
            rtxPacketsCount += 1;
            rtxBytesCount += packetBytesRetransmitted;
            commitRetransmitEvent(false, toBeSent.size());
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.1>:
        //
        //   C)  When the time comes for the sender to transmit, before sending new DATA chunks,
        //       the sender MUST first transmit any outstanding DATA chunks that are marked for
        //       retransmission (limited by the current cwnd).
        //
        // So no new data fills the room a chunk waiting for retransmission did not fit in.
        while (maxBytes > dataChunkHeaderSize && !outstandingData.hasDataToBeRetransmitted()) {
            assert SctpMath.isDivisibleBy4(maxBytes);

            var chunk = produce.produce(
                    maxBytes - dataChunkHeaderSize,
                    outstandingData.takeUnsentMessagesToDiscard());
            if (chunk == null) {
                break;
            }
            var chunkSize =
                    SctpMath.roundUpTo4(dataChunkHeaderSize + chunk.data().payloadLength());
            maxBytes -= chunkSize;

            var maxRetransmissions = chunkMaxRetransmissions(chunk);
            var expiresAt = chunkExpiresAt(chunk);
            var tsn = outstandingData.insert(
                    chunk.messageId(),
                    chunk.data(),
                    now,
                    maxRetransmissions,
                    expiresAt,
                    chunk.lifecycleId());
            if (tsn != null) {
                if (chunk.lifecycleId() != null) {
                    events.add(new SocketEvent.Lifecycle.FullySent(chunk.lifecycleId()));
                }
                toBeSent.add(new SentChunk(tsn, chunk.data()));
            }
        }

        if (!toBeSent.isEmpty()) {
            if (!t3Rtx.isRunning()) {
                t3Rtx.start(now);
            }
            var sentBytes = packetBytes(toBeSent);
            LOGGER.log(System.Logger.Level.DEBUG,
                    () -> "Sending TSN " + joinTsns(toBeSent) + " - " + sentBytes
                            + " bytes. unacked_packet_bytes=" + unackedPacketBytes() + " ("
                            + oldUnackedPacketBytes + "),  cwnd=" + cwnd + ", rwnd=" + rwnd()
                            + " (" + oldRwnd + ")");
        }

        return toBeSent;
    }

    /**
     * Returns whether there are chunks scheduled for retransmission (normal or fast).
     *
     * @return true if there are chunks to retransmit
     */
    public boolean canSendData() {
        return outstandingData.hasDataToBeRetransmitted();
    }

    private int chunkMaxRetransmissions(DataToSend chunk) {
        return partialReliability ? chunk.maxRetransmissions() : 0xFFFF; // u16 max
    }

    private SocketTime chunkExpiresAt(DataToSend chunk) {
        return partialReliability ? chunk.expiresAt() : SocketTime.infiniteFuture();
    }

    // Returns the number of packet bytes (payload, DATA headers and padding) of the provided
    // chunks.
    private int packetBytes(List<SentChunk> chunks) {
        var sum = 0;
        for (var chunk : chunks) {
            sum += SctpMath.roundUpTo4(dataChunkHeaderSize + chunk.data().payloadLength());
        }
        return sum;
    }

    private static String joinTsns(List<SentChunk> chunks) {
        var joiner = new StringJoiner(",");
        for (var chunk : chunks) {
            joiner.add(chunk.tsn().toString());
        }
        return joiner.toString();
    }

    /**
     * Returns the internal state of all queued chunks. This is only used in unit-tests.
     *
     * @return the TSN and state of every queued chunk, preceded by the last cumulative TSN ack
     */
    List<OutstandingData.ChunkStateEntry> chunkStates() {
        return outstandingData.chunkStates();
    }

    /**
     * Returns the next TSN that will be allocated for sent DATA chunks.
     *
     * @return the next TSN
     */
    public TransmissionSequenceNumber nextTsn() {
        return outstandingData.nextTsn();
    }

    /**
     * Returns the highest TSN the peer acknowledged cumulatively: every DATA chunk up to it
     * reached the peer.
     *
     * @return the cumulative TSN ack point
     */
    public TransmissionSequenceNumber lastCumulativeAckedTsn() {
        return outstandingData.lastCumulativeAckedTsn();
    }

    /**
     * Returns the last TSN that was allocated for sent DATA chunks.
     *
     * @return the last assigned TSN
     */
    public TransmissionSequenceNumber lastAssignedTsn() {
        return outstandingData.nextTsn().minus(1);
    }

    /**
     * Returns the size of the congestion window, in bytes. This is the number of bytes that may
     * be in-flight.
     *
     * @return the congestion window, in bytes
     */
    public long cwnd() {
        return cwnd;
    }

    /**
     * Overrides the current congestion window size.
     *
     * @param cwnd the new congestion window, in bytes
     */
    public void setCwnd(long cwnd) {
        this.cwnd = cwnd;
    }

    /**
     * Returns the current receiver window size.
     *
     * @return the receiver window, in bytes
     */
    public long rwnd() {
        return Math.max(0, aRwnd - outstandingData.unackedPayloadBytes()); // saturating subtraction
    }

    /**
     * Returns the number of retransmitted packets (see {@code Metrics#retransmittedPackets()}).
     *
     * @return the number of retransmitted packets
     */
    public long rtxPacketsCount() {
        return rtxPacketsCount;
    }

    /**
     * Returns the number of retransmitted bytes (see {@code Metrics#retransmittedBytes()}).
     *
     * @return the number of retransmitted bytes
     */
    public long rtxBytesCount() {
        return rtxBytesCount;
    }

    /**
     * Returns the number of bytes (payload and headers) that are in-flight.
     *
     * @return the number of unacked packet bytes
     */
    public int unackedPacketBytes() {
        return outstandingData.unackedPacketBytes();
    }

    /**
     * Returns the number of DATA chunks that are in-flight.
     *
     * @return the number of unacked chunks
     */
    public int unackedItems() {
        return outstandingData.unackedItems();
    }

    // Returns the number of bytes that may be sent in a single packet according to the congestion
    // control algorithm.
    private long maxBytesToSend() {
        var left = Math.max(0, cwnd - unackedPacketBytes()); // saturating subtraction
        if (unackedItems() == 0) {
            // TODO: Make the implementation compliant with RFC 9260.
            //
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.1>:
            //
            //   A zero window probe MUST only be sent when the cwnd allows (see rule B below).  A
            //   zero window probe SHOULD only be sent when all outstanding DATA chunks have been
            //   cumulatively acknowledged and no DATA chunks are in flight.
            return left;
        }
        return Math.min(rwnd(), left);
    }

    /**
     * Given the current time, expires chunks with a limited lifetime and returns whether a
     * FORWARD-TSN chunk should be created and sent.
     *
     * @param now the current time
     * @return true if a FORWARD-TSN should be sent
     */
    public boolean shouldSendForwardTsn(SocketTime now) {
        if (!partialReliability) {
            return false;
        }

        outstandingData.expireOutstandingChunks(now);
        return outstandingData.shouldSendForwardTsn();
    }

    /**
     * Abandons a message on the sender's initiative: every outstanding chunk of the message is
     * abandoned exactly as if it had expired, so that a FORWARD-TSN eventually tells the receiver
     * to skip the message. Used to recover when the producer of a streaming message fails
     * mid-message; requires the peer to support partial reliability (RFC 3758).
     *
     * <p>When no outstanding chunk of the message remains, an abandoned placeholder "end" is
     * tracked instead, so that the receiver still skips past the unfinished message.
     *
     * @param messageId the message to abandon
     * @param streamKey the stream key the message's fragments were sent with
     * @param ssn       the stream sequence number the message's fragments were sent with
     * @param mid       the message id the message's fragments were sent with
     */
    public void abandonMessage(OutgoingMessageId messageId, StreamKey streamKey,
                               StreamSequenceNumber ssn, MessageId mid) {
        assert partialReliability;
        outstandingData.abandonMessage(messageId, streamKey, ssn, mid);
    }

    /**
     * Creates a FORWARD-TSN chunk: an {@link com.github.auties00.sctp.packet.chunk.IForwardTsnChunk}
     * when message interleaving is active, a
     * {@link com.github.auties00.sctp.packet.chunk.ForwardTsnChunk} otherwise.
     *
     * @return the created chunk
     */
    public Chunk createForwardTsn() {
        return createForwardTsn(Integer.MAX_VALUE);
    }

    /**
     * Creates a FORWARD-TSN chunk, as {@link #createForwardTsn()} does, of at most
     * {@code maxSize} bytes: when the abandoned chunks span more streams than fit, the new
     * cumulative TSN stops before the first one whose stream does not fit, and a later
     * FORWARD-TSN skips the rest.
     *
     * @param maxSize the largest serialized size of the chunk, its header included
     * @return the created chunk
     */
    public Chunk createForwardTsn(int maxSize) {
        assert partialReliability;
        // A 4-byte chunk header and the 4-byte new cumulative TSN, then 4 bytes per skipped
        // stream in a FORWARD-TSN and 8 in an I-FORWARD-TSN
        var room = Math.max(0, maxSize - 8);
        if (!useMessageInterleaving) {
            return outstandingData.createForwardTsn(room / 4);
        }
        return outstandingData.createIForwardTsn(room / 8);
    }

    /**
     * Called when an outgoing stream reset is sent, marking the last assigned TSN as a breakpoint
     * that a FORWARD-TSN shouldn't cross.
     */
    public void beginResetStreams() {
        outstandingData.beginResetStreams();
    }

    /**
     * Returns whether this queue is ready for handover.
     *
     * @return the reasons the queue is not ready for handover, or
     *         {@link HandoverReadiness#READY} if it is
     */
    public HandoverReadiness handoverReadiness() {
        return HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA
                .and(!outstandingData.isEmpty())
                .or(HandoverReadiness.RETRANSMISSION_QUEUE_FAST_RECOVERY
                        .and(fastRecoveryExitTsn != null))
                .or(HandoverReadiness.RETRANSMISSION_QUEUE_NOT_EMPTY
                        .and(outstandingData.hasDataToBeRetransmitted()));
    }

    /**
     * Contributes this queue's transmission counters to a handover state snapshot. As
     * {@link SuspendedAssociation} is immutable, this returns an updated copy of the provided state
     * instead of mutating it.
     *
     * @param state the handover state to contribute to
     * @return a copy of the provided state with the transmission counters filled in
     */
    public SuspendedAssociation addToHandoverState(SuspendedAssociation state) {
        var tx = state.transmission();
        var newTx = new SuspendedAssociation.Transmission(
                Integer.toUnsignedLong(nextTsn().value()),
                tx.nextResetReqSn(),
                cwnd & 0xFFFFFFFFL, // as u32
                aRwnd & 0xFFFFFFFFL, // as u32
                ssthresh & 0xFFFFFFFFL, // as u32
                partialBytesAcked & 0xFFFFFFFFL, // as u32
                tx.streams());
        return new SuspendedAssociation(
                state.socketState(),
                state.myVerificationTag(),
                state.myInitialTsn(),
                state.peerVerificationTag(),
                state.peerInitialTsn(),
                state.tieTag(),
                state.capabilities(),
                newTx,
                state.receive());
    }

    /**
     * Restores this queue's transmission counters from a handover state snapshot.
     *
     * @param state the handover state to restore from
     */
    public void restoreFromState(SuspendedAssociation state) {
        // The last cumulative TSN ack is the next TSN minus one, wrapping around the u32 space.
        outstandingData.resetSequenceNumbers(new TransmissionSequenceNumber((int) state.transmission().nextTsn() - 1));
        cwnd = state.transmission().cwnd();
        aRwnd = state.transmission().advertisedReceiverWindow();
        ssthresh = state.transmission().ssthresh();
        partialBytesAcked = state.transmission().partialBytesAcked();
    }

    /**
     * The result of {@link RetransmissionQueue#handleSack}.
     */
    public sealed interface SackResult {
        /**
         * The SACK was discarded as it was received out-of-order and is not relevant.
         */
        record Invalid() implements SackResult {
        }

        /**
         * The SACK was processed.
         *
         * @param rtt               the round-trip time measured from the SACK's cumulative TSN
         *                          ack, or {@code null} when it couldn't be measured: the SACK
         *                          carried gap ack blocks, the acked chunk had been retransmitted
         *                          (Karn's algorithm), or the cumulative TSN ack didn't reference
         *                          an in-flight chunk
         * @param resetErrorCounter whether an outstanding TSN was acknowledged, in which case the
         *                          endpoint should clear its transmission error counter, see
         *                          <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-8.2-3">RFC 9260,
         *                          section 8.2</a>
         */
        record Valid(Duration rtt, boolean resetErrorCounter) implements SackResult {
        }
    }

    /**
     * The phase of the congestion control algorithm the {@link RetransmissionQueue} is in. See
     * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-7.2">RFC 9260, section 7.2</a>.
     */
    private enum CongestionPhase {
        /**
         * Slow-start: the congestion window is less than or equal to the slow-start threshold.
         */
        SLOW_START,

        /**
         * Congestion avoidance: the congestion window is greater than the slow-start threshold.
         */
        CONGESTION_AVOIDANCE,
    }
}
