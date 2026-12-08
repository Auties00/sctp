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

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.transmit.IndexedQueue;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.OutgoingMessageId;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.SkippedStream;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * This class keeps track of outstanding data chunks (sent, not yet acked) and handles acking,
 * nacking, rescheduling and abandoning.
 *
 * <p>Items are added to this queue as they are sent and will be removed when the peer acks them
 * using the cumulative TSN ack.
 *
 * <p>The queue is a window starting right after the last cumulative TSN ack: the item sent with
 * TSN {@code t} lives at index {@code t.distanceTo(lastCumulativeTsnAck) - 1}.
 */
final class OutstandingData {
    private static final System.Logger LOGGER = System.getLogger(OutstandingData.class.getName());

    private final int dataChunkHeaderSize;
    private TransmissionSequenceNumber lastCumulativeTsnAck;
    private final IndexedQueue<Item> outstandingData = new IndexedQueue<>();
    // Only payload, no padding or DATA headers.
    private int unackedPayloadBytes;
    // Payload, padding and DATA headers.
    private int unackedPacketBytes;
    private int unackedItems;
    // These sets are ordered by serial (RFC 1982) TSN comparison. That ordering formally lacks
    // transitivity, but stays sound because live TSNs are always within half the sequence space
    // of each other.
    private TreeSet<TransmissionSequenceNumber> toBeFastRetransmitted = new TreeSet<>();
    private TreeSet<TransmissionSequenceNumber> toBeRetransmitted = new TreeSet<>();
    private final TreeSet<TransmissionSequenceNumber> streamResetBreakpointTsns = new TreeSet<>();
    private List<MessageRef> unsentMessagesToDiscard = new ArrayList<>();

    OutstandingData(int dataChunkHeaderSize, TransmissionSequenceNumber lastCumulativeTsnAck) {
        this.dataChunkHeaderSize = dataChunkHeaderSize;
        this.lastCumulativeTsnAck = lastCumulativeTsnAck;
    }

    /**
     * Processes an incoming SACK.
     *
     * <p>Note: This may discard unsent messages. Call {@link #takeUnsentMessagesToDiscard()}.
     *
     * @param now              the current time, at which a chunk reaching the NACK threshold is
     *                         abandoned instead of retransmitted if it has expired
     * @param cumulativeTsnAck the cumulative TSN ack of the SACK
     * @param gapAckBlocks     the gap ack blocks of the SACK
     * @param isInFastRecovery whether the retransmission queue is in fast recovery
     * @return what the SACK acked and nacked
     */
    AckInfo handleSack(SocketTime now, TransmissionSequenceNumber cumulativeTsnAck,
                       List<GapAckBlock> gapAckBlocks, boolean isInFastRecovery) {
        var cumulativeTsnAckAdvanced = cumulativeTsnAck.compareTo(lastCumulativeTsnAck) > 0;

        var ackInfo = new AckInfo(cumulativeTsnAck);

        // Erase all items up to cumulative_tsn_ack.
        removeAcked(cumulativeTsnAck, ackInfo);

        // ACK packets reported in the gap ack blocks
        ackGapBlocks(cumulativeTsnAck, gapAckBlocks, ackInfo);

        // NACK and possibly mark for retransmit chunks that weren't acked.
        nackBetweenAckBlocks(now, cumulativeTsnAck, gapAckBlocks, isInFastRecovery,
                cumulativeTsnAckAdvanced, ackInfo);
        return ackInfo;
    }

    private void removeAcked(TransmissionSequenceNumber cumulativeTsnAck, AckInfo ackInfo) {
        while (!outstandingData.isEmpty() && lastCumulativeTsnAck.compareTo(cumulativeTsnAck) < 0) {
            var tsn = lastCumulativeTsnAck.plus(1);
            ackChunk(tsn, ackInfo);

            var index = (int) (tsn.distanceTo(lastCumulativeTsnAck) - 1);
            var item = outstandingData.get(index);
            if (item.lifecycleId != null) {
                assert item.data.isEnd();
                if (item.isAbandoned()) {
                    ackInfo.abandonedLifecycleIds.add(item.lifecycleId);
                } else {
                    ackInfo.ackedLifecycleIds.add(item.lifecycleId);
                }
            }

            outstandingData.pollFirst();
            lastCumulativeTsnAck = tsn;
        }
        // Only keep breakpoints past the cumulative TSN ack.
        streamResetBreakpointTsns.removeIf(b -> b.compareTo(cumulativeTsnAck.plus(1)) <= 0);
    }

    private void ackGapBlocks(TransmissionSequenceNumber cumulativeTsnAck, List<GapAckBlock> gapAckBlocks,
                              AckInfo ackInfo) {
        // Mark all non-gaps as ACKED (but they can't be removed), from
        // <https://datatracker.ietf.org/doc/html/rfc9260#section-7.1>:
        //
        //   SCTP considers the information carried in the Gap Ack Blocks in the SACK chunk as
        //   advisory.
        //
        // Note that when NR-SACK is supported, this can be handled differently.
        // Acking a chunk leaves it in the queue, so its size holds for every block
        var size = outstandingData.size();
        // The blocks are walked by their offset from the last cumulative TSN ack, the item at index
        // offset - 1, and a TSN is built only for a chunk the block newly acks: every SACK repeats
        // the chunks its predecessors gap-acked until the cumulative ack passes them.
        long base = cumulativeTsnAck.value() - lastCumulativeTsnAck.value();
        for (var block : gapAckBlocks) {
            var first = Math.max(base + block.start(), 1); // start.max(last_cumulative_tsn_ack + 1)
            var last = Math.min(base + block.end(), size);
            for (var offset = first; offset <= last; offset++) {
                if (!outstandingData.get((int) offset - 1).isAcked()) {
                    ackChunk(lastCumulativeTsnAck.plus((int) offset), ackInfo);
                }
            }
        }
    }

    private void nackBetweenAckBlocks(SocketTime now, TransmissionSequenceNumber cumulativeTsnAck,
                                      List<GapAckBlock> gapAckBlocks,
                                      boolean isInFastRecovery, boolean cumulativeTsnAckAdvanced,
                                      AckInfo ackInfo) {
        // Mark everything between the blocks as NACKed or to be transmitted.
        //
        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4>:
        //
        //   For each incoming SACK chunk, miss indications are incremented only for missing TSNs
        //   prior to the HTNA in the SACK chunk. [...]
        //
        //   Mark the DATA chunk(s) with three miss indications for retransmission.
        //
        // What this means is that only when there is a increasing stream of data received and
        // there are new packets seen (since last time), packets that are in-flight and between
        // gaps should be nacked. This means that SCTP relies on the T3-RTX-timer to re-send
        // packets otherwise.
        var maxTsnToNack = ackInfo.highestTsnAcked;
        if (isInFastRecovery && cumulativeTsnAckAdvanced) {
            // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-3>:
            //
            //   If an endpoint is in Fast Recovery and a SACK chunks arrives that advances the
            //   Cumulative TSN Ack Point, the miss indications are incremented for all TSNs
            //   reported missing in the SACK chunk.
            var lastBlockEnd = gapAckBlocks.isEmpty() ? 0 : gapAckBlocks.getLast().end();
            maxTsnToNack = cumulativeTsnAck.plus(lastBlockEnd);
        }

        // The ranges are walked by their offset from the last cumulative TSN ack, the item at
        // index offset - 1, so no TSN is built for a chunk that is only counted as missing. The
        // offsets are serial (RFC 1982) differences widened to long, so they compare without
        // wrapping.
        long base = cumulativeTsnAck.value() - lastCumulativeTsnAck.value();
        long maxOffsetToNack = maxTsnToNack.value() - lastCumulativeTsnAck.value();
        var prevBlockLastAcked = base;
        for (var block : gapAckBlocks) {
            var first = Math.max(prevBlockLastAcked, 0) + 1; // prev_block_last_acked.max(last_cumulative_tsn_ack)
            // Nacking a chunk may append a placeholder item, which the following blocks may reach
            var last = Math.min(Math.min(base + block.start() - 1, maxOffsetToNack), outstandingData.size());
            for (var offset = first; offset <= last; offset++) {
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.5.1>:
                //
                //   Mark the DATA chunk(s) as being fast retransmitted and thus ineligible for a
                //   subsequent Fast Retransmit.
                //
                // A chunk that has been retransmitted may be reported as missing by SACKs that the
                // peer generated before the retransmission reached it. Those are not miss
                // indications for the retransmitted chunk.
                if (outstandingData.get((int) offset - 1).isMissIndication(ackInfo.highestTsnAcked)) {
                    // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4>:
                    //
                    //   3) Determine how many of the earliest (i.e., lowest TSN) DATA chunks marked
                    //   for retransmission will fit into a single packet [...] Retransmit those K
                    //   DATA chunks in a single packet. When a Fast Retransmit is being performed,
                    //   the sender SHOULD ignore the value of cwnd and SHOULD NOT delay
                    //   retransmission for this single packet.
                    //
                    // This applies to every chunk that reaches the miss indication threshold,
                    // whether or not the endpoint is already in fast recovery. Only the
                    // cwnd/ssthresh adjustment (step 2) is skipped while in fast recovery.
                    ackInfo.hasPacketLoss |= nackChunk(now, (int) offset - 1, null, false, true);
                }
            }
            prevBlockLastAcked = base + block.end();
        }

        // Note that packets are not NACKED which are above the highest gap-ack-block (or above
        // the cumulative ack TSN if no gap-ack-blocks) as only packets up until the
        // highest_tsn_acked (see above) should be considered when NACKing.
    }

    private boolean nackChunk(SocketTime now, TransmissionSequenceNumber tsn, boolean retransmitNow,
                              boolean doFastRetransmit) {
        return nackChunk(now, (int) (tsn.distanceTo(lastCumulativeTsnAck) - 1), tsn, retransmitNow,
                doFastRetransmit);
    }

    /**
     * Nacks the item at {@code index}, possibly marking it for retransmission or abandoning it
     * (when it reached its retransmission limit or has expired at {@code now}). If
     * {@code doFastRetransmit} is set and the item has been nacked enough times to be
     * retransmitted, it is scheduled to be fast retransmitted, without regard to cwnd: this is
     * done for losses detected by SACKs, but not for those detected by T3-rtx expiry.
     *
     * @param tsn the TSN of that item, or null to build it only when the nack keeps it
     * @return true if the chunk was marked for retransmission or abandoned, indicating packet loss
     */
    private boolean nackChunk(SocketTime now, int index, TransmissionSequenceNumber tsn,
                              boolean retransmitNow, boolean doFastRetransmit) {
        var item = outstandingData.get(index);
        var wasOutstanding = item.isOutstanding();

        var action = item.nack(now, retransmitNow);

        if (wasOutstanding && !item.isOutstanding()) {
            unackedPayloadBytes -= item.data.payloadLength();
            unackedPacketBytes -= SctpMath.roundUpTo4(dataChunkHeaderSize + item.data.payloadLength());
            unackedItems -= 1;
        }

        return switch (action) {
            case NOTHING -> false;
            case RETRANSMIT -> {
                assert item.state instanceof ItemState.QueuedForRetransmission;
                var kept = tsn != null ? tsn : lastCumulativeTsnAck.plus(index + 1);
                if (doFastRetransmit) {
                    toBeFastRetransmitted.add(kept);
                } else {
                    toBeRetransmitted.add(kept);
                }
                yield true;
            }
            case ABANDON -> {
                abandonAllFor(tsn != null ? tsn : lastCumulativeTsnAck.plus(index + 1));
                yield true;
            }
        };
    }

    private void ackChunk(TransmissionSequenceNumber tsn, AckInfo ackInfo) {
        var index = (int) (tsn.distanceTo(lastCumulativeTsnAck) - 1);
        var item = outstandingData.get(index);
        if (!item.isAcked()) {
            var serializedSize = SctpMath.roundUpTo4(dataChunkHeaderSize + item.data.payloadLength());
            ackInfo.packetBytesAcked += serializedSize;
            ackInfo.payloadBytesAcked += item.data.payloadLength();
            if (item.isOutstanding()) {
                unackedPayloadBytes -= item.data.payloadLength();
                unackedPacketBytes -= serializedSize;
                unackedItems -= 1;
            }
            if (item.shouldBeRetransmitted()) {
                toBeRetransmitted.remove(tsn);
                toBeFastRetransmitted.remove(tsn);
            }
            item.ack();
            if (tsn.compareTo(ackInfo.highestTsnAcked) > 0) { // max(highest_tsn_acked, tsn)
                ackInfo.highestTsnAcked = tsn;
            }
        }
    }

    /**
     * Returns whether there are unsent messages to discard from the send queue.
     *
     * @return true if there are unsent messages to discard
     */
    boolean hasUnsentMessagesToDiscard() {
        return !unsentMessagesToDiscard.isEmpty();
    }

    /**
     * Returns and clears the unsent messages to discard from the send queue.
     *
     * @return the unsent messages to discard, an unmodifiable empty list when there are none
     */
    List<MessageRef> takeUnsentMessagesToDiscard() {
        if (unsentMessagesToDiscard.isEmpty()) {
            // The common case, asked for every chunk a packet is filled with: nothing to hand over or replace
            return List.of();
        }
        var taken = unsentMessagesToDiscard;
        unsentMessagesToDiscard = new ArrayList<>();
        return taken;
    }

    /**
     * Removes from {@code tsns} and returns the chunks that fit within {@code maxSize} bytes, in
     * TSN order, marking them as retransmitted. Any chunk encountered that has expired at
     * {@code now} is abandoned (along with all other fragments of its message) and removed from
     * {@code tsns} instead of being returned, without consuming any of {@code maxSize}.
     */
    private List<SentChunk> extractChunksThatCanFit(SocketTime now, int maxSize,
                                                    TreeSet<TransmissionSequenceNumber> tsns) {
        var result = new ArrayList<SentChunk>();
        if (tsns.isEmpty()) {
            return result;
        }
        // The set is walked by value rather than with an iterator, as `abandonAllFor` removes the
        // fragments of an expired message from it (when it is `toBeRetransmitted`) while it is
        // walked; every chunk taken or abandoned is removed right away.
        for (var tsn = tsns.first(); tsn != null; tsn = tsns.higher(tsn)) {
            var index = (int) (tsn.distanceTo(lastCumulativeTsnAck) - 1);
            var item = outstandingData.get(index);

            if (item.isAbandoned()) {
                // Abandoned together with an earlier, expired fragment of the same message.
                tsns.remove(tsn);
                continue;
            }

            assert item.shouldBeRetransmitted();
            assert !item.isOutstanding();
            assert !item.isAcked();

            if (item.hasExpired(now)) {
                abandonAllFor(tsn);
                tsns.remove(tsn);
                continue;
            }

            var size = SctpMath.roundUpTo4(dataChunkHeaderSize + item.data.payloadLength());
            if (size > maxSize) {
                // The chunks are retransmitted in TSN order, the earliest first (RFC 9260 sections
                // 6.3.3 and 7.2.4): taking a later, smaller chunk instead would spend every room
                // smaller than the earliest one on later chunks, so the earliest, which the
                // cumulative ack and every ordered stream wait for, would never fit before
                // T3-rtx expired.
                break;
            }
            item.markAsRetransmitted(now, nextTsn());
            result.add(new SentChunk(tsn, item.data));
            tsns.remove(tsn);
            maxSize -= size;
            unackedPayloadBytes += item.data.payloadLength();
            unackedPacketBytes += size;
            unackedItems += 1;
            if (maxSize <= dataChunkHeaderSize) {
                break;
            }
        }
        return result;
    }

    /**
     * Removes and returns as many of the chunks that are eligible for fast retransmissions and
     * that would fit in a single packet of {@code maxSize}. Any chunks encountered that have
     * expired at {@code now} are abandoned instead of being returned. The eligible chunks that
     * didn't fit will be marked for (normal) retransmission and will not be returned if this
     * method is called again.
     *
     * <p>Note: This may discard unsent messages. Call {@link #takeUnsentMessagesToDiscard()}.
     *
     * @param now     the current time
     * @param maxSize the number of bytes available in the packet
     * @return the chunks to fast retransmit
     */
    List<SentChunk> drainChunksToFastRetransmit(SocketTime now, int maxSize) {
        var tsns = toBeFastRetransmitted;
        toBeFastRetransmitted = new TreeSet<>();
        var chunks = extractChunksThatCanFit(now, maxSize, tsns);

        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.5.1>:
        //
        //   Those TSNs marked for retransmission due to the Fast-Retransmit algorithm that did
        //   not fit in the sent datagram carrying K other TSNs are also marked as ineligible for
        //   a subsequent Fast Retransmit. However, as they are marked for retransmission, they
        //   will be retransmitted later on as soon as cwnd allows."
        toBeRetransmitted.addAll(tsns);
        return chunks;
    }

    /**
     * Given {@code maxSize} of space left in a packet, removes and returns the chunks that can be
     * added to it. Any chunks encountered that have expired at {@code now} are abandoned (along
     * with all other fragments of the same message) instead of being returned.
     *
     * <p>Note: This may discard unsent messages. Call {@link #takeUnsentMessagesToDiscard()}.
     *
     * @param now     the current time
     * @param maxSize the number of bytes available in the packet
     * @return the chunks to retransmit
     */
    List<SentChunk> drainChunksToRetransmit(SocketTime now, int maxSize) {
        // The chunks taken are removed from the set itself, which keeps the leftovers: called for every packet
        // filled, so it allocates nothing beyond the returned list, to which the caller appends new data
        return extractChunksThatCanFit(now, maxSize, toBeRetransmitted);
    }

    /**
     * Returns the number of payload bytes (excluding padding and DATA headers) that are in-flight.
     *
     * @return the number of unacked payload bytes
     */
    int unackedPayloadBytes() {
        return unackedPayloadBytes;
    }

    /**
     * Returns the number of packet bytes (payload, padding and DATA headers) that are in-flight.
     *
     * @return the number of unacked packet bytes
     */
    int unackedPacketBytes() {
        return unackedPacketBytes;
    }

    /**
     * Returns the number of DATA chunks that are in-flight (not acked or nacked).
     *
     * @return the number of unacked chunks
     */
    int unackedItems() {
        return unackedItems;
    }

    /**
     * Given the current time {@code now}, expire and abandon outstanding (sent at least once)
     * chunks that have a limited lifetime.
     *
     * @param now the current time
     */
    void expireOutstandingChunks(SocketTime now) {
        var tsnsToExpire = new ArrayList<TransmissionSequenceNumber>();
        var tsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var item = outstandingData.get(i);
            tsn = tsn.plus(1);
            // Chunks that are nacked can be expired. Care should be taken not to expire unacked
            // (in-flight) chunks as they might have been received, but the SACK is either delayed
            // or in-flight and may be received later.
            if (item.isAbandoned()) {
                // Already abandoned.
            } else if (item.isNacked() && item.hasExpired(now)) {
                var expiredTsn = tsn;
                LOGGER.log(System.Logger.Level.DEBUG,
                        () -> "Marking nacked chunk " + expiredTsn + " and message "
                                + item.data.mid() + " as expired");
                tsnsToExpire.add(tsn);
            } else {
                // A non-expired chunk means there's no need to continue as no FORWARD-TSN can be
                // sent past this point anyway.
                break;
            }
        }
        for (var tsnToExpire : tsnsToExpire) {
            // A TSN may already have been abandoned by `abandonAllFor`, being a fragment of the
            // same message as a previously expired chunk.
            if (!outstandingData.get((int) (tsnToExpire.distanceTo(lastCumulativeTsnAck) - 1)).isAbandoned()) {
                abandonAllFor(tsnToExpire);
            }
        }
    }

    /**
     * Returns whether the queue contains no items at all.
     *
     * @return true if the queue is empty
     */
    boolean isEmpty() {
        return outstandingData.isEmpty();
    }

    /**
     * Returns whether there are chunks scheduled for fast retransmission.
     *
     * @return true if there are chunks to fast retransmit
     */
    boolean hasDataToBeFastRetransmitted() {
        return !toBeFastRetransmitted.isEmpty();
    }

    /**
     * Returns whether there are chunks scheduled for retransmission (normal or fast).
     *
     * @return true if there are chunks to retransmit
     */
    boolean hasDataToBeRetransmitted() {
        return !toBeRetransmitted.isEmpty() || !toBeFastRetransmitted.isEmpty();
    }

    /**
     * Returns the last cumulative TSN ack.
     *
     * @return the last cumulative TSN ack
     */
    TransmissionSequenceNumber lastCumulativeAckedTsn() {
        return lastCumulativeTsnAck;
    }

    /**
     * Returns the TSN that the next inserted chunk will be sent with.
     *
     * @return the next TSN
     */
    TransmissionSequenceNumber nextTsn() {
        return lastCumulativeTsnAck.plus(outstandingData.size() + 1);
    }

    /**
     * Returns the TSN of the last chunk in the queue, or the last cumulative TSN ack if the queue
     * is empty.
     *
     * @return the highest outstanding TSN
     */
    TransmissionSequenceNumber highestOutstandingTsn() {
        return lastCumulativeTsnAck.plus(outstandingData.size());
    }

    /**
     * Schedules {@code data} to be sent, with the provided partial reliability parameters.
     * Returns the TSN if the item was actually added and scheduled to be sent, and null if it
     * shouldn't be sent.
     *
     * <p>Note: This may discard unsent messages. Call {@link #takeUnsentMessagesToDiscard()}.
     *
     * @param messageId          the ID of the message this chunk was carved from
     * @param data               the chunk payload (shared, not copied: it is immutable)
     * @param timeSent           the time the chunk is sent
     * @param maxRetransmissions the maximum number of retransmissions (u16 range)
     * @param expiresAt          when the message expires
     * @param lifecycleId        the lifecycle ID of the message, or null
     * @return the TSN the chunk is sent with, or null if it shouldn't be sent
     */
    TransmissionSequenceNumber insert(OutgoingMessageId messageId, DataFragment data, SocketTime timeSent,
               int maxRetransmissions, SocketTime expiresAt, LifecycleId lifecycleId) {
        // Verify that the client has called `takeUnsentMessagesToDiscard`, so that this message
        // isn't a fragment of an already discarded message.
        assert unsentMessagesToDiscard.isEmpty();

        unackedPayloadBytes += data.payloadLength();
        // All chunks are always padded to be even divisible by 4.
        var chunkSize = SctpMath.roundUpTo4(dataChunkHeaderSize + data.payloadLength());
        unackedPacketBytes += chunkSize;
        unackedItems += 1;
        var tsn = nextTsn();
        outstandingData.addLast(new Item(messageId, maxRetransmissions, expiresAt,
                lifecycleId, data, new ItemState.InFlight(timeSent), 0));
        var item = outstandingData.getLast();
        if (item.expiresAt.compareTo(timeSent) <= 0) {
            // No need to send it: it was expired when it was in the send queue.
            LOGGER.log(System.Logger.Level.DEBUG,
                    () -> "Marking freshly produced chunk " + tsn + " and message "
                            + item.data.mid() + " as expired");
            abandonAllFor(tsn);
            return null;
        }

        return tsn;
    }

    /**
     * Abandon all chunks in this message, and if no end is found, add a placeholder "end", that
     * will also be abandoned.
     */
    private void abandonAllFor(TransmissionSequenceNumber tsn) {
        var index = (int) (tsn.distanceTo(lastCumulativeTsnAck) - 1);
        var item = outstandingData.get(index);
        var messageId = item.messageId;
        var streamKey = item.data.streamKey();
        var ssn = item.data.ssn();
        var mid = item.data.mid();

        var endFound = false;
        var otherTsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var other = outstandingData.get(i);
            otherTsn = otherTsn.plus(1);
            if (other.messageId.equals(messageId)) {
                endFound |= other.data.isEnd();
                if (!other.isAbandoned()) {
                    var wasOutstanding = other.isOutstanding();
                    if (other.shouldBeRetransmitted()) {
                        toBeFastRetransmitted.remove(otherTsn);
                        toBeRetransmitted.remove(otherTsn);
                    }
                    other.abandon();
                    if (wasOutstanding) {
                        unackedPayloadBytes -= other.data.payloadLength();
                        unackedPacketBytes -=
                                SctpMath.roundUpTo4(dataChunkHeaderSize + other.data.payloadLength());
                        unackedItems -= 1;
                    }
                }
            }
        }
        if (endFound) {
            return;
        }

        // There were remaining chunks to be produced for this message. Since the receiver may
        // have already received all chunks (up till now) for this message, we can't just
        // FORWARD-TSN to the last fragment in this (abandoned) message and start sending a new
        // message, as the receiver will then see a new message before the end of the previous one
        // was seen (or skipped over). So create a new fragment, representing the end, that the
        // received will never see as it is abandoned immediately and used as TSN in the sent
        // FORWARD-TSN.
        var data = new DataFragment(streamKey, ssn, mid, new FragmentSequenceNumber(0), new PayloadProtocolId(0),
                new byte[0], false, true);
        outstandingData.addLast(new Item(messageId, 0, SocketTime.zero(), null, data,
                new ItemState.AbandonedAndAcked(), 0));
        unsentMessagesToDiscard.add(new MessageRef(streamKey.id(), messageId));
    }

    /**
     * Abandons a message on the sender's initiative (as opposed to expiry or exceeded
     * retransmission counts): every outstanding chunk of the message is abandoned exactly as if
     * it had expired, so that a FORWARD-TSN eventually tells the receiver to skip the message.
     * Used to recover when the producer of a streaming message fails mid-message.
     *
     * <p>When no outstanding chunk of the message remains (every produced fragment was already
     * acknowledged and dropped from this window), an abandoned placeholder "end" is appended
     * instead, exactly like the one {@code abandonAllFor} creates, so that the receiver still
     * skips past the unfinished message instead of waiting forever for its remaining fragments.
     *
     * <p>Note: This may discard unsent messages. Call {@link #takeUnsentMessagesToDiscard()}.
     *
     * @param messageId the message to abandon
     * @param streamKey the stream key the message's fragments were sent with
     * @param ssn       the stream sequence number the message's fragments were sent with
     * @param mid       the message id the message's fragments were sent with
     */
    void abandonMessage(OutgoingMessageId messageId, StreamKey streamKey,
                        StreamSequenceNumber ssn, MessageId mid) {
        var tsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var item = outstandingData.get(i);
            tsn = tsn.plus(1);
            if (item.messageId.equals(messageId)) {
                if (!item.isAbandoned()) {
                    abandonAllFor(tsn);
                }
                return;
            }
        }
        // Same placeholder "end" as abandonAllFor: an empty fragment the receiver never sees, as
        // it is abandoned immediately and only used as the TSN in the sent FORWARD-TSN.
        var data = new DataFragment(streamKey, ssn, mid, new FragmentSequenceNumber(0),
                new PayloadProtocolId(0), new byte[0], false, true);
        outstandingData.addLast(new Item(messageId, 0, SocketTime.zero(), null, data,
                new ItemState.AbandonedAndAcked(), 0));
        unsentMessagesToDiscard.add(new MessageRef(streamKey.id(), messageId));
    }

    /**
     * Nacks all outstanding data. Chunks that have expired at {@code now} are abandoned instead of
     * being marked for retransmission.
     *
     * <p>Note: This may discard unsent messages. Call {@link #takeUnsentMessagesToDiscard()}.
     *
     * @param now the current time
     */
    void nackAll(SocketTime now) {
        // A two-pass algorithm is needed, as nacking a chunk may append placeholder items,
        // invalidating a plain index iteration.
        var tsnsToNack = new ArrayList<TransmissionSequenceNumber>();
        var tsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var item = outstandingData.get(i);
            tsn = tsn.plus(1);
            if (!item.isAcked()) {
                tsnsToNack.add(tsn);
            }
        }

        for (var tsnToNack : tsnsToNack) {
            nackChunk(now, tsnToNack, true, false);
        }
    }

    /**
     * Creates a FORWARD-TSN chunk.
     *
     * @return the FORWARD-TSN chunk
     */
    ForwardTsnChunk createForwardTsn() {
        return createForwardTsn(Integer.MAX_VALUE);
    }

    /**
     * Creates a FORWARD-TSN chunk naming at most {@code maxSkippedStreams} streams: the new
     * cumulative TSN stops before the first abandoned chunk whose stream would exceed the limit,
     * so the chunk fits the packet it is sent in and the TSNs after that point are skipped by a
     * later FORWARD-TSN.
     *
     * @param maxSkippedStreams the largest number of skipped streams the chunk may carry
     * @return the FORWARD-TSN chunk
     */
    ForwardTsnChunk createForwardTsn(int maxSkippedStreams) {
        // Ordered by the plain numeric stream id.
        var skippedPerOrderedStream = new TreeMap<StreamId, StreamSequenceNumber>();
        var newCumulativeTsn = lastCumulativeTsnAck;

        var tsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var item = outstandingData.get(i);
            tsn = tsn.plus(1);
            if (streamResetBreakpointTsns.contains(tsn)
                    || !tsn.equals(newCumulativeTsn.plus(1))
                    || !item.isAbandoned()) {
                break;
            }
            if (item.data.streamKey().isOrdered()
                    && skippedPerOrderedStream.size() >= maxSkippedStreams
                    && !skippedPerOrderedStream.containsKey(item.data.streamKey().id())) {
                break;
            }
            newCumulativeTsn = tsn;

            if (item.data.streamKey().isOrdered()) {
                // Starts from the first abandoned SSN: a fixed start such as 0 is larger, in serial
                // arithmetic, than every SSN from 32769 up and would be reported instead of them.
                var entry = skippedPerOrderedStream.get(item.data.streamKey().id());
                if (entry == null || item.data.ssn().compareTo(entry) > 0) {
                    skippedPerOrderedStream.put(item.data.streamKey().id(), item.data.ssn());
                }
            }
        }

        var skippedStreams = new ArrayList<SkippedStream.ForwardTsn>(skippedPerOrderedStream.size());
        for (var entry : skippedPerOrderedStream.entrySet()) {
            skippedStreams.add(new SkippedStream.ForwardTsn(entry.getKey(), entry.getValue()));
        }

        return new ForwardTsnChunk(newCumulativeTsn, skippedStreams);
    }

    /**
     * Creates an I-FORWARD-TSN chunk.
     *
     * @return the I-FORWARD-TSN chunk
     */
    IForwardTsnChunk createIForwardTsn() {
        return createIForwardTsn(Integer.MAX_VALUE);
    }

    /**
     * Creates an I-FORWARD-TSN chunk naming at most {@code maxSkippedStreams} streams, stopping
     * the new cumulative TSN as {@link #createForwardTsn(int)} does.
     *
     * @param maxSkippedStreams the largest number of skipped streams the chunk may carry
     * @return the I-FORWARD-TSN chunk
     */
    IForwardTsnChunk createIForwardTsn(int maxSkippedStreams) {
        // Ordered by StreamKey's natural order (Ordered < Unordered, then by stream id).
        var skippedPerStream = new TreeMap<StreamKey, MessageId>();
        var newCumulativeTsn = lastCumulativeTsnAck;

        var tsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var item = outstandingData.get(i);
            tsn = tsn.plus(1);
            if (streamResetBreakpointTsns.contains(tsn)
                    || !tsn.equals(newCumulativeTsn.plus(1))
                    || !item.isAbandoned()) {
                break;
            }
            if (skippedPerStream.size() >= maxSkippedStreams
                    && !skippedPerStream.containsKey(item.data.streamKey())) {
                break;
            }
            newCumulativeTsn = tsn;

            // Starts from the first abandoned MID, as createForwardTsn does with the SSN.
            var entry = skippedPerStream.get(item.data.streamKey());
            if (entry == null || item.data.mid().compareTo(entry) > 0) {
                skippedPerStream.put(item.data.streamKey(), item.data.mid());
            }
        }

        var skippedStreams = new ArrayList<SkippedStream.IForwardTsn>(skippedPerStream.size());
        for (var entry : skippedPerStream.entrySet()) {
            skippedStreams.add(new SkippedStream.IForwardTsn(entry.getKey(), entry.getValue()));
        }

        return new IForwardTsnChunk(newCumulativeTsn, skippedStreams);
    }

    /**
     * Given the current time and a TSN, it returns the measured RTT between when the chunk was
     * sent and now. It takes into account Karn's algorithm, so if the chunk has ever been
     * retransmitted, it will return null.
     *
     * @param now the current time
     * @param tsn the TSN of the chunk to measure the RTT with
     * @return the measured RTT, or null if it cannot be measured
     */
    Duration measureRtt(SocketTime now, TransmissionSequenceNumber tsn) {
        if (tsn.compareTo(lastCumulativeTsnAck) > 0 && tsn.compareTo(nextTsn()) < 0) {
            var index = (int) (tsn.distanceTo(lastCumulativeTsnAck) - 1);
            var item = outstandingData.get(index);
            return item.getRttFrom(now);
        }
        return null;
    }

    /**
     * Returns the internal state of all queued chunks. This is only used in unit-tests.
     *
     * @return the TSN and state of every queued chunk, preceded by the last cumulative TSN ack
     */
    List<ChunkStateEntry> chunkStates() {
        var states = new ArrayList<ChunkStateEntry>();
        states.add(new ChunkStateEntry(lastCumulativeTsnAck, ChunkState.ACKED));
        var tsn = lastCumulativeTsnAck;
        for (var i = 0; i < outstandingData.size(); i++) {
            var item = outstandingData.get(i);
            tsn = tsn.plus(1);
            var state = switch (item.state) {
                case ItemState.Abandoned _, ItemState.AbandonedAndAcked _ -> ChunkState.ABANDONED;
                case ItemState.QueuedForRetransmission _ -> ChunkState.TO_BE_RETRANSMITTED;
                case ItemState.Acked _ -> ChunkState.ACKED;
                case ItemState.ReportedMissing _ -> ChunkState.NACKED;
                case ItemState.InFlight _ -> ChunkState.IN_FLIGHT;
            };
            states.add(new ChunkStateEntry(tsn, state));
        }
        return states;
    }

    /**
     * Returns true if the next chunk that is not acked by the peer has been abandoned, which
     * means that a FORWARD-TSN should be sent.
     *
     * @return true if a FORWARD-TSN should be sent
     */
    boolean shouldSendForwardTsn() {
        return !outstandingData.isEmpty() && outstandingData.getFirst().isAbandoned();
    }

    /**
     * Sets the next TSN to be used. This is used in handover.
     *
     * @param lastCumulativeTsn the new last cumulative TSN ack
     */
    void resetSequenceNumbers(TransmissionSequenceNumber lastCumulativeTsn) {
        lastCumulativeTsnAck = lastCumulativeTsn;
    }

    /**
     * Called when an outgoing stream reset is sent, marking the last assigned TSN as a breakpoint
     * that a FORWARD-TSN shouldn't cross.
     */
    void beginResetStreams() {
        streamResetBreakpointTsns.add(nextTsn());
    }

    /**
     * The state of a queued DATA chunk together with its TSN, used in tests.
     *
     * @param tsn   the transmission sequence number
     * @param state the state of the chunk sent with that TSN
     */
    record ChunkStateEntry(TransmissionSequenceNumber tsn, ChunkState state) {
    }

    /**
     * An entry of the {@link OutstandingData} queue.
     */
    private static final class Item {
        /**
         * The number of times a packet must be NACKed before it's retransmitted, see
         * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-7.2.4-5.1.1">RFC 9260,
         * section 7.2.4</a>.
         */
        static final int NUMBER_OF_NACKS_FOR_RETRANSMISSION = 3;

        final OutgoingMessageId messageId;
        final int maxRetransmissions; // u16
        final SocketTime expiresAt;
        final LifecycleId lifecycleId; // nullable
        final DataFragment data;
        // Mutable state:
        ItemState state;
        int numRetransmissions; // u16
        // The minimum TSN a SACK must newly acknowledge to count as a miss indication after this
        // chunk has been retransmitted; null until it is.
        TransmissionSequenceNumber retransmissionBoundaryTsn;

        Item(OutgoingMessageId messageId, int maxRetransmissions, SocketTime expiresAt,
             LifecycleId lifecycleId, DataFragment data, ItemState state, int numRetransmissions) {
            this.messageId = messageId;
            this.maxRetransmissions = maxRetransmissions;
            this.expiresAt = expiresAt;
            this.lifecycleId = lifecycleId;
            this.data = data;
            this.state = state;
            this.numRetransmissions = numRetransmissions;
        }

        /**
         * Indicates if this chunk is outstanding, meaning it has been sent, but not yet
         * acknowledged or lost (which means it's either abandoned, or queued for retransmission.
         *
         * @return true if this chunk is outstanding
         */
        boolean isOutstanding() {
            return state instanceof ItemState.InFlight || state instanceof ItemState.ReportedMissing;
        }

        /**
         * Indicates if this chunk has been acknowledged by the peer.
         *
         * @return true if this chunk has been acknowledged
         */
        boolean isAcked() {
            return state instanceof ItemState.Acked || state instanceof ItemState.AbandonedAndAcked;
        }

        /**
         * Indicates if this chunk has been reported missing (NACKed) by the peer.
         *
         * @return true if this chunk has been reported missing
         */
        boolean isNacked() {
            return state instanceof ItemState.ReportedMissing
                    || state instanceof ItemState.QueuedForRetransmission;
        }

        /**
         * Indicates if this chunk has been abandoned. A chunk is abandoned when it will not be
         * retransmitted anymore, due to message expiration or reaching the maximum retransmission
         * limit.
         *
         * @return true if this chunk has been abandoned
         */
        boolean isAbandoned() {
            return state instanceof ItemState.Abandoned || state instanceof ItemState.AbandonedAndAcked;
        }

        /**
         * Indicates if this chunk should be retransmitted.
         *
         * @return true if this chunk should be retransmitted
         */
        boolean shouldBeRetransmitted() {
            return state instanceof ItemState.QueuedForRetransmission;
        }

        /**
         * Indicates if this chunk has ever been retransmitted.
         *
         * @return true if this chunk has ever been retransmitted
         */
        boolean hasBeenRetransmitted() {
            return numRetransmissions > 0;
        }

        /**
         * Indicates if this chunk has expired given the current time ({@code now}).
         *
         * @param now the current time
         * @return true if this chunk has expired
         */
        boolean hasExpired(SocketTime now) {
            return expiresAt.compareTo(now) <= 0;
        }

        /**
         * Marks this chunk as acknowledged.
         */
        void ack() {
            switch (state) {
                case ItemState.InFlight _, ItemState.ReportedMissing _,
                     ItemState.QueuedForRetransmission _ -> state = new ItemState.Acked();
                case ItemState.Abandoned _ -> state = new ItemState.AbandonedAndAcked();
                case ItemState.Acked _, ItemState.AbandonedAndAcked _ -> {
                }
            }
        }

        /**
         * NACKs this chunk, returning what should be done with it. A chunk that reached its
         * retransmission limit, or that has expired at {@code now}, is abandoned instead of being
         * marked for retransmission.
         *
         * @param now           the current time
         * @param retransmitNow true to schedule a retransmission (or abandon the chunk) right
         *                      away, without waiting for the NACK threshold to be reached
         * @return the action to take
         */
        NackAction nack(SocketTime now, boolean retransmitNow) {
            SocketTime timeSent;
            int nackCount;
            switch (state) {
                case ItemState.InFlight(var sent) -> {
                    timeSent = sent;
                    nackCount = 0;
                }
                case ItemState.ReportedMissing(var sent, var count) -> {
                    timeSent = sent;
                    nackCount = count;
                }
                default -> {
                    return NackAction.NOTHING;
                }
            }

            var newNackCount = Math.min(nackCount + 1, 0xFF); // u8 saturating add

            if (retransmitNow || newNackCount >= NUMBER_OF_NACKS_FOR_RETRANSMISSION) {
                // 0xFFFF is the unlimited sentinel, not a limit: a reliable chunk is never abandoned
                if ((maxRetransmissions == 0xFFFF || numRetransmissions < maxRetransmissions)
                        && !hasExpired(now)) {
                    state = new ItemState.QueuedForRetransmission(timeSent);
                    return NackAction.RETRANSMIT;
                }
                state = new ItemState.Abandoned();
                return NackAction.ABANDON;
            }
            state = new ItemState.ReportedMissing(timeSent, newNackCount);
            return NackAction.NOTHING;
        }

        /**
         * Marks this chunk as retransmitted at {@code now}: it becomes outstanding again, with its
         * NACK count cleared.
         *
         * @param now     the current time
         * @param nextTsn the TSN that will be assigned to the next chunk sent after this
         *                retransmission
         */
        void markAsRetransmitted(SocketTime now, TransmissionSequenceNumber nextTsn) {
            state = new ItemState.InFlight(now);
            numRetransmissions = Math.min(numRetransmissions + 1, 0xFFFF); // u16 saturating add
            retransmissionBoundaryTsn = nextTsn;
        }

        /**
         * Indicates if a SACK whose highest newly acknowledged TSN is
         * {@code highestTsnNewlyAcked} is a valid miss indication for this chunk.
         *
         * <p>A SACK can only be used as evidence that a retransmitted chunk was lost if the peer
         * generated it after the retransmission could have been received, which is when it newly
         * acknowledges a chunk that was sent after the retransmission. This is only applied to
         * retransmitted chunks, as the HTNA algorithm already guarantees it for the original
         * transmission, except when in fast recovery and the cumulative TSN ack advances, where
         * all missing chunks are to be counted (RFC 9260 section 7.2.4).
         *
         * @param highestTsnNewlyAcked the highest TSN newly acknowledged by the SACK
         * @return true if the SACK counts as a miss indication for this chunk
         */
        boolean isMissIndication(TransmissionSequenceNumber highestTsnNewlyAcked) {
            return !hasBeenRetransmitted()
                    || highestTsnNewlyAcked.compareTo(retransmissionBoundaryTsn) >= 0;
        }

        /**
         * Marks this chunk as abandoned.
         */
        void abandon() {
            switch (state) {
                case ItemState.InFlight _, ItemState.ReportedMissing _,
                     ItemState.QueuedForRetransmission _ -> state = new ItemState.Abandoned();
                case ItemState.Acked _ -> state = new ItemState.AbandonedAndAcked();
                case ItemState.Abandoned _, ItemState.AbandonedAndAcked _ -> {
                }
            }
        }

        /**
         * Returns the round-trip time measured between when this chunk was sent and {@code now},
         * or null when it cannot be measured (Karn's algorithm: never for retransmitted chunks,
         * nor for chunks whose state no longer tracks the send time).
         *
         * @param now the current time
         * @return the measured round-trip time, or null
         */
        Duration getRttFrom(SocketTime now) {
            if (hasBeenRetransmitted()) {
                return null;
            }
            var timeSent = state.timeSent();
            if (timeSent == null) {
                return null;
            }
            return now.since(timeSent);
        }
    }

    /**
     * Represents the state of a sent fragment (DATA chunk).
     *
     * <p>Fragments typically begin as {@link InFlight} and ultimately resolve to either
     * {@link Acked} (successful delivery) or {@link Abandoned}.
     */
    private sealed interface ItemState {
        /**
         * Returns the time this chunk was sent, if it is currently tracked. The variants carrying
         * a {@code timeSent} component override this implicitly through their record accessor;
         * the terminal states keep this default.
         *
         * @return the time this chunk was sent, or null if it is not tracked
         */
        default SocketTime timeSent() {
            return null;
        }

        /**
         * The chunk has been sent and is awaiting a SACK.
         *
         * @param timeSent the time the chunk was sent
         */
        record InFlight(SocketTime timeSent) implements ItemState {
        }

        /**
         * A SACK reported a gap indicating that this chunk hasn't been received yet. If the chunk
         * is reported to be missing many times, it will be retransmitted.
         *
         * @param timeSent  the time the chunk was sent
         * @param nackCount the number of times the chunk has been reported missing; a u8 value
         *                  that saturates at 255
         */
        record ReportedMissing(SocketTime timeSent, int nackCount) implements ItemState {
        }

        /**
         * The chunk reached the NACK threshold (or the T3-RTX retransmission timer forced a
         * retransmit). It is waiting to be placed into a new outgoing packet, after which it will
         * return to {@link InFlight}.
         *
         * @param timeSent the time the chunk was sent
         */
        record QueuedForRetransmission(SocketTime timeSent) implements ItemState {
        }

        /**
         * The peer has acknowledged it. The chunk remains here until the cumulative TSN ack point
         * advances past it, and then it will be removed from the queue.
         */
        record Acked() implements ItemState {
        }

        /**
         * The chunk hasn't been received, and it's not eligible for any more retransmissions (due
         * to message expiration or reaching the maximum retransmission limit).
         */
        record Abandoned() implements ItemState {
        }

        /**
         * The chunk was abandoned and the peer has acknowledged it.
         */
        record AbandonedAndAcked() implements ItemState {
        }
    }

    /**
     * The action resulting from NACKing an outstanding item.
     */
    private enum NackAction {
        /**
         * No action to take.
         */
        NOTHING,

        /**
         * The item should be retransmitted.
         */
        RETRANSMIT,

        /**
         * The item (and the message it belongs to) should be abandoned.
         */
        ABANDON,
    }

    /**
     * Contains variables scoped to a processing of an incoming SACK. A mutable aggregate with
     * plain fields, filled in while the SACK is processed.
     */
    static final class AckInfo {
        /**
         * Bytes acked by increasing cumulative_tsn_ack and gap_ack_blocks, including DATA headers
         * and padding.
         */
        int packetBytesAcked;

        /**
         * Payload bytes (excluding headers) acked by increasing cumulative_tsn_ack and
         * gap_ack_blocks.
         */
        int payloadBytesAcked;

        /**
         * Indicates if this SACK indicates that packet loss has occurred. Just because a packet
         * is missing in the SACK doesn't necessarily mean that there is packet loss as that
         * packet might be in-flight and received out-of-order. But when it has been reported
         * missing consecutive times, it will eventually be considered "lost" and this will be
         * set.
         */
        boolean hasPacketLoss;

        /**
         * Highest TSN Newly Acknowledged, an SCTP variable.
         */
        TransmissionSequenceNumber highestTsnAcked;

        /**
         * The set of lifecycle IDs that were acked using cumulative_tsn_ack.
         */
        final List<LifecycleId> ackedLifecycleIds = new ArrayList<>();

        /**
         * The set of lifecycle IDs that were acked, but had been abandoned.
         */
        final List<LifecycleId> abandonedLifecycleIds = new ArrayList<>();

        AckInfo(TransmissionSequenceNumber highestTsnAcked) {
            this.highestTsnAcked = highestTsnAcked;
        }
    }
}
