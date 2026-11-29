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

package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.timer.BackoffAlgorithm;
import com.github.auties00.sctp.timer.BackoffTimer;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.chunk.SackChunk;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeMap;

/**
 * Keeps track of received DATA chunks and handles all logic for <em>when</em> to create SACKs and
 * also <em>how</em> to generate them.
 *
 * <p>It only uses TSNs to track delivery and doesn't need to be aware of streams.
 *
 * <p>SACKs are optimally sent every second packet on connections with no packet loss. When packet
 * loss is detected, it's sent for every packet. When SACKs are not sent directly, a timer is used
 * to send a SACK delayed (by RTO/2, or 200 ms, whatever is smallest).
 */
public final class DataTracker {
    /**
     * The maximum number of accepted in-flight DATA chunks. This indicates the maximum difference
     * from this buffer's last cumulative ack TSN, and any received data. Data received beyond this
     * limit will be dropped, which will force the transmitter to send data that actually increases
     * the last cumulative acked TSN.
     */
    static final int MAX_ACCEPTED_OUTSTANDING_FRAGMENTS = 100000;

    /**
     * The maximum number of duplicate TSNs that will be reported in a SACK.
     */
    static final int MAX_DUPLICATE_TSN_REPORTED = 20;

    /**
     * The maximum number of gap-ack-blocks that will be reported in a SACK.
     */
    static final int MAX_GAP_ACK_BLOCKS_REPORTED = 20;

    private enum AckState {
        /**
         * Initial state. No packets have been received yet.
         */
        INITIAL,

        /**
         * No need to send an ACK.
         */
        IDLE,

        /**
         * Has received data chunks (but not yet end of packet).
         */
        BECOMING_DELAYED,

        /**
         * Has received data chunks and the end of a packet. Delayed ack timer is running and a
         * SACK will be sent on expiry, or if DATA is sent, or after next packet with data.
         */
        DELAYED,

        /**
         * Send a SACK immediately after handling this packet.
         */
        IMMEDIATE
    }

    /**
     * A half-open range of TSNs, with the {@code end} value not being included.
     *
     * @param start the first TSN of the range (inclusive)
     * @param end   the TSN just past the last TSN of the range (exclusive)
     */
    record TsnRange(TransmissionSequenceNumber start, TransmissionSequenceNumber end) {
    }

    private AckState ackState;

    /**
     * All TSNs up until (and including) this value have been seen.
     */
    private TransmissionSequenceNumber lastCumulativeAckedTsn;

    /**
     * Received TSNs that are not directly following {@code lastCumulativeAckedTsn}, as half-open
     * ranges keyed by their start TSN. A sorted map rather than a sorted list: a peer may open tens
     * of thousands of gaps within the accepted window, and inserting into or removing the head of a
     * list of that size costs a shift of the whole list per chunk. Every live start lies within
     * {@link #MAX_ACCEPTED_OUTSTANDING_FRAGMENTS} of the cumulative TSN, so the serial number order
     * of the keys is a total order.
     */
    private final TreeMap<TransmissionSequenceNumber, TsnRange> additionalTsnBlocks;

    private List<TransmissionSequenceNumber> duplicates;
    private final BackoffTimer delayedAckTimer;
    private final Duration delayedAckMaxTimeout;

    /**
     * {@link #delayedAckMaxTimeout} in nanoseconds, saturated at {@link Long#MAX_VALUE}.
     */
    private final long delayedAckMaxTimeoutNanos;

    /**
     * The retransmission timeout last passed to {@link #updateRto(Duration)}, or {@code null}
     * before the first call. The retransmission timeout calculator hands back the same instance
     * while the timeout does not move, as on every SACK of a path whose timeout stays clamped,
     * so an identical one leaves the delayed ack timer as it is.
     */
    private Duration lastRto;

    /**
     * Creates a new tracker.
     *
     * @param peerInitialTsn the peer's initial TSN
     * @param options        the socket options
     */
    public DataTracker(TransmissionSequenceNumber peerInitialTsn, SctpOptions options) {
        this.ackState = AckState.INITIAL;
        this.lastCumulativeAckedTsn = peerInitialTsn.minus(1);
        this.additionalTsnBlocks = new TreeMap<>();
        this.duplicates = new ArrayList<>();
        this.delayedAckTimer = new BackoffTimer(
                options.delayedAckMaxTimeout(),
                BackoffAlgorithm.EXPONENTIAL,
                OptionalInt.of(0),
                Optional.empty());
        this.delayedAckMaxTimeout = options.delayedAckMaxTimeout();
        this.delayedAckMaxTimeoutNanos = saturatedNanos(delayedAckMaxTimeout);
    }

    /**
     * Updates the delayed ack timer duration from the current retransmission timeout: RTO/2, or
     * the maximum delayed ack timeout, whatever is smallest. Called for every SACK that measures
     * a round-trip time, so it allocates nothing while the timeout does not move, and never goes
     * through {@link Duration#dividedBy(long)}, which divides through {@code BigDecimal}.
     *
     * @param rto the current retransmission timeout
     */
    public void updateRto(Duration rto) {
        if (rto == lastRto) {
            return;
        }
        lastRto = rto;
        // Integer division truncates toward zero, as dividedBy's RoundingMode.DOWN does
        var halfRtoNanos = saturatedNanos(rto) / 2;
        delayedAckTimer.setDuration(halfRtoNanos >= delayedAckMaxTimeoutNanos
                ? delayedAckMaxTimeout
                : Duration.ofNanos(halfRtoNanos));
    }

    /**
     * Returns the duration the delayed ack timer starts with, before any backoff.
     *
     * @return the delayed ack timeout
     */
    Duration delayedAckTimeout() {
        return delayedAckTimer.duration();
    }

    private static long saturatedNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Returns the time at which the delayed ack timer will next expire.
     *
     * @return the next expiry, or {@code null} if the timer is not running
     */
    public SocketTime nextTimeout() {
        return delayedAckTimer.nextExpiry();
    }

    /**
     * Returns the last cumulative ack TSN: the last seen data chunk's TSN value before any packet
     * loss was detected.
     *
     * @return the last cumulative acked TSN
     */
    public TransmissionSequenceNumber lastCumulativeAckedTsn() {
        return lastCumulativeAckedTsn;
    }

    /**
     * Returns whether the provided TSN is within the accepted window of in-flight data.
     *
     * @param tsn the TSN to validate
     * @return true if the TSN may be processed by {@link #observe(SocketTime, TransmissionSequenceNumber, boolean)}
     */
    public boolean isTsnValid(TransmissionSequenceNumber tsn) {
        // Note that this method doesn't return `false` for old DATA chunks, as those are actually
        // valid, and receiving those may affect the generated SACK response (by setting "duplicate
        // TSNs").

        var difference = tsn.distanceTo(lastCumulativeAckedTsn);
        return difference <= MAX_ACCEPTED_OUTSTANDING_FRAGMENTS;
    }

    private void maybeAddDuplicateTsn(TransmissionSequenceNumber tsn) {
        if (duplicates.size() < MAX_DUPLICATE_TSN_REPORTED) {
            duplicates.add(tsn);
        }
    }

    private boolean addAdditionalTsn(TransmissionSequenceNumber tsn) {
        // The block starting at or before the TSN, and the one starting after it.
        var prev = additionalTsnBlocks.floorEntry(tsn);
        if (prev != null && tsn.compareTo(prev.getValue().end()) < 0) {
            // Duplicate: already inside the previous block.
            return false;
        }

        var nextTsn = tsn.plus(1);
        var next = additionalTsnBlocks.get(nextTsn);
        var extendPrev = prev != null && prev.getValue().end().equals(tsn);

        if (extendPrev && next != null) {
            // Merge with previous and next block.
            additionalTsnBlocks.remove(nextTsn);
            additionalTsnBlocks.put(prev.getKey(), new TsnRange(prev.getKey(), next.end()));
        } else if (extendPrev) {
            // Extend previous block.
            additionalTsnBlocks.put(prev.getKey(), new TsnRange(prev.getKey(), nextTsn));
        } else if (next != null) {
            // Extend next block.
            additionalTsnBlocks.remove(nextTsn);
            additionalTsnBlocks.put(tsn, new TsnRange(tsn, next.end()));
        } else {
            // Insert new block.
            additionalTsnBlocks.put(tsn, new TsnRange(tsn, nextTsn));
        }
        return true;
    }

    /**
     * Moves the cumulative TSN over the first gap block if that block starts right after it.
     */
    private void absorbFirstBlock() {
        var first = additionalTsnBlocks.firstEntry();
        if (first != null && first.getKey().equals(lastCumulativeAckedTsn.plus(1))) {
            lastCumulativeAckedTsn = first.getValue().end().minus(1);
            additionalTsnBlocks.pollFirstEntry();
        }
    }

    /**
     * Returns the gap blocks in TSN order. Package-private so that tests can inspect them.
     *
     * @return a snapshot of the received TSN ranges not following the cumulative TSN
     */
    List<TsnRange> additionalTsnBlocks() {
        return List.copyOf(additionalTsnBlocks.values());
    }

    /**
     * Call for every incoming data chunk. Returns {@code true} if {@code tsn} was seen for the
     * first time, and {@code false} if it has been seen before (a duplicate {@code tsn}).
     *
     * @param now          the current time on the socket's timeline
     * @param tsn          the TSN of the received data chunk; {@link #isTsnValid(TransmissionSequenceNumber)} must have
     *                     been called prior to calling this method
     * @param immediateAck whether the data chunk had the I bit set
     * @return true if the TSN was seen for the first time
     */
    public boolean observe(SocketTime now, TransmissionSequenceNumber tsn, boolean immediateAck) {
        var isDuplicate = false;

        // isTsnValid must be called prior to calling this method.
        assert isTsnValid(tsn);

        // The TSN directly following the last cumulative acked one, computed once per call.
        var nextTsn = lastCumulativeAckedTsn.plus(1);

        // Old chunk already seen before?
        if (tsn.compareTo(lastCumulativeAckedTsn) <= 0) {
            maybeAddDuplicateTsn(tsn);
            isDuplicate = true;
        } else if (tsn.equals(nextTsn)) {
            lastCumulativeAckedTsn = tsn;
            // The cumulative acked tsn may be moved even further, if a gap was filled.
            absorbFirstBlock();
        } else {
            var inserted = addAdditionalTsn(tsn);
            if (!inserted) {
                // Already seen before.
                maybeAddDuplicateTsn(tsn);
                isDuplicate = true;
            }
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.2>:
        //
        //   When a packet arrives with duplicate DATA chunk(s) and with no new DATA chunk(s), the
        //   endpoint MUST immediately send a SACK with no delay. If a packet arrives with duplicate
        //   DATA chunk(s) bundled with new DATA chunks, the endpoint MAY immediately send a SACK.
        if (isDuplicate) {
            updateAckState(now, AckState.IMMEDIATE);
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.7>:
        //
        //   Upon the reception of a new DATA chunk, an endpoint shall examine the continuity of the
        //   TSNs received. If the endpoint detects a gap in the received DATA chunk sequence, it
        //   SHOULD send a SACK with Gap Ack Blocks immediately. The data receiver continues sending
        //   a SACK after receipt of each SCTP packet that doesn't fill the gap.
        if (!additionalTsnBlocks.isEmpty()) {
            updateAckState(now, AckState.IMMEDIATE);
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.2-9>:
        //
        //   Upon receipt of an SCTP packet containing a DATA chunk with the I bit set, the receiver
        //   SHOULD NOT delay the sending of the corresponding SACK chunk, i.e., the receiver SHOULD
        //   immediately respond with the corresponding SACK chunk.
        if (immediateAck) {
            updateAckState(now, AckState.IMMEDIATE);
        }

        if (ackState == AckState.INITIAL) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-5.1-8>:
            //
            //   After the reception of the first DATA chunk in an association, the endpoint MUST
            //   immediately respond with a SACK chunk to acknowledge the DATA chunk.
            updateAckState(now, AckState.IMMEDIATE);
        }

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-6.2-3>:
        //
        //   Specifically, an acknowledgement SHOULD be generated for at least every second packet
        //   (not every second DATA chunk) received and SHOULD be generated within 200 ms of the
        //   arrival of any unacknowledged DATA chunk."
        switch (ackState) {
            case IDLE -> updateAckState(now, AckState.BECOMING_DELAYED);
            case DELAYED -> updateAckState(now, AckState.IMMEDIATE);
            default -> {
            }
        }
        return !isDuplicate;
    }

    /**
     * Called for incoming FORWARD-TSN/I-FORWARD-TSN chunks. Indicates if the chunk had any effect.
     *
     * @param now              the current time on the socket's timeline
     * @param newCumulativeTsn the New Cumulative TSN carried in the chunk
     * @return true if the chunk had any effect
     */
    public boolean handleForwardTsn(SocketTime now, TransmissionSequenceNumber newCumulativeTsn) {
        // ForwardTSN is sent to make the receiver (this socket) "forget" about partly received (or
        // not received at all) data, up until `new_cumulative_ack`.

        // Old chunk already seen before?
        if (newCumulativeTsn.compareTo(lastCumulativeAckedTsn) <= 0) {
            // From <https://datatracker.ietf.org/doc/html/rfc3758#section-3.6>:
            //
            //   Note, if the "New Cumulative TSN" value carried in the arrived FORWARD TSN chunk is
            //   found to be behind or at the current cumulative TSN point, the data receiver MUST
            //   treat this FORWARD TSN as out-of-date and MUST NOT update its Cumulative TSN. The
            //   receiver SHOULD send a SACK to its peer (the sender of the FORWARD TSN) since such
            //   a duplicate may indicate the previous SACK was lost in the network."
            updateAckState(now, AckState.IMMEDIATE);
            return false;
        }

        // From <https://datatracker.ietf.org/doc/html/rfc3758#section-3.6>:
        //
        //   When a FORWARD TSN chunk arrives, the data receiver MUST first update its cumulative
        //   TSN point to the value carried in the FORWARD TSN chunk, and then MUST further advance
        //   its cumulative TSN point locally if possible, as shown by the following example [...]
        //
        // If there have been prior gaps that are now overlapping with the new value, remove them.
        lastCumulativeAckedTsn = newCumulativeTsn;
        while (!additionalTsnBlocks.isEmpty()) {
            var block = additionalTsnBlocks.firstEntry().getValue();
            if (block.start().compareTo(newCumulativeTsn) > 0) {
                break;
            }
            additionalTsnBlocks.pollFirstEntry();
            if (block.end().compareTo(newCumulativeTsn) > 0) {
                var trimmedStart = newCumulativeTsn.plus(1);
                additionalTsnBlocks.put(trimmedStart, new TsnRange(trimmedStart, block.end()));
                break;
            }
        }

        // See if the `last_cumulative_acked_tsn` can be moved even further.
        absorbFirstBlock();

        // From <https://datatracker.ietf.org/doc/html/rfc3758#section-3.6>:
        //
        //   Any time a FORWARD TSN chunk arrives, for the purposes of sending a SACK, the receiver
        //   MUST follow the same rules as if a DATA chunk had been received (i.e., follow the
        //   delayed sack rules specified in [...]
        if (ackState == AckState.IDLE || ackState == AckState.INITIAL) {
            updateAckState(now, AckState.BECOMING_DELAYED);
        } else if (ackState == AckState.DELAYED) {
            updateAckState(now, AckState.IMMEDIATE);
        }
        return true;
    }

    /**
     * Creates a selective ack and returns it. Note that this will modify state, so the chunk must
     * be sent.
     *
     * @param aRwnd the Advertised Receiver Window Credit, as raw u32 bits
     * @return the created SACK chunk
     */
    public SackChunk createSelectiveAck(int aRwnd) {
        // Note that in SCTP, the receiver side is allowed to discard received data and signal that
        // to the sender, but only chunks that have previously been reported in the gap-ack-blocks.
        // However, this implementation will never do that. So this SACK produced is more like a
        // NR-SACK, as explained in <https://ieeexplore.ieee.org/document/4697037>, for which there
        // is an RFC draft at
        // <https://datatracker.ietf.org/doc/html/draft-tuexen-tsvwg-sctp-multipath>.
        var cumulativeTsnAck = lastCumulativeAckedTsn;

        var gapAckBlocks = new ArrayList<GapAckBlock>();
        var count = 0;
        for (var block : additionalTsnBlocks.values()) {
            if (count++ == MAX_GAP_ACK_BLOCKS_REPORTED) {
                break;
            }
            var start = block.start().distanceTo(cumulativeTsnAck);
            var end = block.end().distanceTo(cumulativeTsnAck) - 1;
            if (start > 0xFFFFL || end > 0xFFFFL) {
                // Silently skip blocks whose offset would overflow the 16-bit wire field.
                continue;
            }
            gapAckBlocks.add(new GapAckBlock((int) start, (int) end));
        }

        var duplicateTsns = duplicates;
        duplicates = new ArrayList<>();

        return new SackChunk(cumulativeTsnAck, aRwnd, gapAckBlocks, duplicateTsns);
    }

    /**
     * Indicates if a SACK should be sent. There may be many reasons to send a SACK, and if this
     * function indicates so, it should be sent as soon as possible. Calling this function will
     * make it clear a flag so that if it's called again, it will probably return false.
     *
     * <p>If the delayed ack timer is running, this method will return false <em>unless</em>
     * {@code alsoIfDelayed} is set to true. Then it will return true as well.
     *
     * @param now           the current time on the socket's timeline
     * @param alsoIfDelayed whether to also indicate a SACK while the delayed ack timer is running
     * @return true if a SACK should be sent
     */
    public boolean shouldSendAck(SocketTime now, boolean alsoIfDelayed) {
        if (ackState == AckState.IMMEDIATE
                || (alsoIfDelayed
                        && (ackState == AckState.BECOMING_DELAYED
                                || ackState == AckState.DELAYED))) {
            updateAckState(now, AckState.IDLE);
            return true;
        }

        return false;
    }

    /**
     * Returns whether observing the provided TSN would move the cumulative acked TSN forward.
     *
     * @param tsn the TSN to check
     * @return true if the TSN directly follows the last cumulative acked TSN
     */
    public boolean willIncreaseCumAckTsn(TransmissionSequenceNumber tsn) {
        return tsn.equals(lastCumulativeAckedTsn.plus(1));
    }

    /**
     * Forces a SACK to be sent immediately.
     *
     * @param now the current time on the socket's timeline
     */
    public void forceImmediateSack(SocketTime now) {
        updateAckState(now, AckState.IMMEDIATE);
    }

    /**
     * Handles the delayed acknowledgement timer.
     *
     * @param now the current time on the socket's timeline
     * @return {@code true} if the timer expired
     */
    public boolean handleTimeout(SocketTime now) {
        if (!delayedAckTimer.expire(now)) {
            return false;
        }
        updateAckState(now, AckState.IMMEDIATE);
        return true;
    }

    /**
     * Called at the end of processing an SCTP packet.
     *
     * @param now the current time on the socket's timeline
     */
    public void observePacketEnd(SocketTime now) {
        if (ackState == AckState.BECOMING_DELAYED) {
            updateAckState(now, AckState.DELAYED);
        }
    }

    private void updateAckState(SocketTime now, AckState newState) {
        if (ackState != newState) {
            if (ackState == AckState.DELAYED) {
                delayedAckTimer.stop();
            } else if (newState == AckState.DELAYED) {
                delayedAckTimer.start(now);
            }
            ackState = newState;
        }
    }

    /**
     * Returns the handover readiness of this tracker.
     *
     * @return {@link HandoverReadiness#DATA_TRACKER_TSN_BLOCKS_PENDING} if there are additional
     *         TSN blocks pending, {@link HandoverReadiness#READY} otherwise
     */
    public HandoverReadiness handoverReadiness() {
        return HandoverReadiness.DATA_TRACKER_TSN_BLOCKS_PENDING.and(!additionalTsnBlocks.isEmpty());
    }

    /**
     * Contributes this tracker's fields to a handover state snapshot. As
     * {@link SuspendedAssociation} is immutable, this returns an updated copy of the provided state
     * instead of mutating it.
     *
     * @param state the handover state to contribute to
     * @return a copy of the provided state with this tracker's receive fields filled in
     */
    public SuspendedAssociation addToHandoverState(SuspendedAssociation state) {
        var rx = state.receive();
        var newRx = new SuspendedAssociation.Receive(
                ackState != AckState.INITIAL,
                Integer.toUnsignedLong(lastCumulativeAckedTsn.value()),
                rx.lastAssembledTsn(),
                rx.lastCompletedDeferredResetReqSn(),
                rx.lastCompletedResetReqSn(),
                rx.orderedStreams(),
                rx.unorderedStreams());
        return new SuspendedAssociation(
                state.socketState(),
                state.myVerificationTag(),
                state.myInitialTsn(),
                state.peerVerificationTag(),
                state.peerInitialTsn(),
                state.tieTag(),
                state.capabilities(),
                state.transmission(),
                newRx);
    }

    /**
     * Restores this tracker from a handover state snapshot.
     *
     * @param state the handover state to restore from
     */
    public void restoreFromState(SuspendedAssociation state) {
        lastCumulativeAckedTsn = new TransmissionSequenceNumber((int) state.receive().lastCumulativeAckedTsn());
        ackState = state.receive().seenPacket() ? AckState.IDLE : AckState.INITIAL;
    }
}
