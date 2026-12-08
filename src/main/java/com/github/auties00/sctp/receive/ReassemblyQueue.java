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
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.SkippedStream;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Contains the fragments of received DATA/I-DATA chunks until they have been reassembled into
 * complete messages, and the messages that have been assembled but not yet handed to the client.
 *
 * <p>Which reassembly strategy is used is decided at construction time from whether message
 * interleaving is enabled on the association: {@code TraditionalReassembly} for DATA chunks
 * (RFC 9260) or {@code InterleavedReassembly} for I-DATA chunks (RFC 8260).
 *
 * <p>The queue is byte-limited: {@link #queuedBytes()} tracks the memory used by both unassembled
 * fragments and assembled-but-not-yet-retrieved messages, and is compared against the maximum
 * size ({@link #isFull()}) and against a watermark at {@link #HIGH_WATERMARK_FRACTION} of the
 * maximum size ({@link #isAboveWatermark()}, {@link #remainingBytes()}, and through it the
 * advertised receiver window). Each fragment and each message is charged its user data, but at
 * least {@link #MIN_ENTRY_CHARGE_BYTES}, which covers the heap a queued entry costs beyond its data:
 * counting user data alone would let a peer that sends one-byte fragments hold about 190 times the
 * configured size, while a charge of at least the minimum keeps the heap of any fragment size within
 * about twice the size, and a sender whose fragments carry at least the minimum is charged exactly
 * its user data.
 *
 * <p>While an incoming stream reset is deferred (RFC 6525; the sender's outgoing stream reset
 * request refers to a TSN that hasn't been fully received yet), operations on the affected
 * streams beyond the sender's last assigned TSN are queued and replayed when the reset is
 * eventually performed. A deferred FORWARD-TSN is charged in {@link #queuedBytes()} like a fragment
 * (at least {@link #MIN_ENTRY_CHARGE_BYTES}, plus {@link #SKIPPED_STREAM_CHARGE_BYTES} per skipped
 * stream), one that would not fit in the queue is refused
 * ({@link #hasRoomForForwardTsn(TransmissionSequenceNumber, List)}), and consecutive deferred
 * FORWARD-TSNs are merged into one when replaying the merged one has the same effect as replaying
 * each, so the deferred work stays within the queue size: a peer that never completes its reset
 * request cannot grow the heap by sending FORWARD-TSNs.
 */
public final class ReassemblyQueue {
    /**
     * The fraction of the maximum queue size at which the queue is considered to be above its
     * watermark. Kept as a {@code float}, as the watermark is deliberately computed with 32-bit
     * float arithmetic.
     */
    public static final float HIGH_WATERMARK_FRACTION = 0.9f;

    /**
     * The least number of bytes a queued fragment or assembled message is charged, whatever its
     * user data: a parsed one-byte fragment and its queue entry keep about 190 bytes of heap alive
     * (the chunk, its fragment, its sequence numbers and stream key, the deque slot, the copied
     * payload array), so an entry of this many bytes of user data costs at most about twice its
     * charge, and a larger one less.
     */
    public static final int MIN_ENTRY_CHARGE_BYTES = 256;

    /**
     * The number of bytes a deferred FORWARD-TSN is charged for each stream it skips, on top of
     * {@link #MIN_ENTRY_CHARGE_BYTES}: a parsed skipped stream keeps about 80 bytes of heap alive
     * (its record, stream identifier and sequence number, and its list or map slot), so a deferred
     * FORWARD-TSN costs at most about one and a half times its charge.
     */
    public static final int SKIPPED_STREAM_CHARGE_BYTES = 64;

    /**
     * An operation deferred while a stream reset is deferred, to be replayed when the reset is
     * performed.
     */
    private sealed interface DeferredOperation {
        /**
         * A deferred {@link ReassemblyQueue#add(TransmissionSequenceNumber, DataFragment)} operation.
         *
         * @param tsn  the transmission sequence number of the chunk
         * @param data the received data chunk
         */
        record Data(TransmissionSequenceNumber tsn, DataFragment data) implements DeferredOperation {
        }

        /**
         * One or more consecutive deferred
         * {@link ReassemblyQueue#handleForwardTsn(TransmissionSequenceNumber, List)} operations,
         * merged into one. The map is owned by this operation and grows as later FORWARD-TSNs are
         * merged into it.
         *
         * @param newCumulativeAck the highest TSN up to which data should be skipped/forgotten
         * @param skippedStreams   the skipped streams, in the order they were first named, keyed
         *                         by {@link ReassemblyQueue#skippedStreamKey(SkippedStream)}
         */
        record ForwardTsn(TransmissionSequenceNumber newCumulativeAck,
                          LinkedHashMap<Object, SkippedStream> skippedStreams)
                implements DeferredOperation {
        }
    }

    /**
     * The state of a deferred stream reset: operations on the affected streams beyond the
     * sender's last assigned TSN are collected here and replayed once the reset is performed.
     *
     * @param senderLastAssignedTsn the sender's last assigned TSN from the reset request
     * @param streams               the streams to be reset
     * @param deferredOperations    the operations deferred until the reset is performed
     */
    private record DeferredResetStreams(
            TransmissionSequenceNumber senderLastAssignedTsn,
            Set<StreamId> streams,
            List<DeferredOperation> deferredOperations) {
    }

    private final int maxSizeBytes;
    private final int maxMessageSize;
    private final int watermarkBytes;

    /**
     * Whether a message larger than {@link #maxMessageSize} was received; its fragments are no
     * longer accounted for, as the association is aborted.
     */
    private boolean messageTooLarge;
    private int queuedBytes;

    /**
     * The bytes of the messages assembled but not yet retrieved, a part of {@link #queuedBytes}.
     */
    private int readyBytes;
    private final ReassemblyStrategy streams;

    /**
     * The delivery callback handed to the reassembly strategy: accounts an assembled message and
     * queues it for retrieval. Created once here instead of per {@link #add(TransmissionSequenceNumber, DataFragment)}/
     * {@link #handleForwardTsn(TransmissionSequenceNumber, List)} call, as it only captures {@code this}.
     */
    private final Consumer<Message> onReassembled;

    /**
     * The state of the deferred stream reset, or {@code null} when no reset is deferred.
     */
    private DeferredResetStreams deferredResetStreams;

    /**
     * The total number of messages that have been assembled (a cumulative counter, feeding the
     * socket metrics).
     */
    private long rxMessagesCount;

    /**
     * The messages that have been assembled but not yet retrieved with {@link #nextMessage()}.
     */
    private final ArrayDeque<Message> reassembledMessages;

    /**
     * Creates an empty reassembly queue.
     *
     * <p>The watermark is computed as {@code maxSizeBytes * HIGH_WATERMARK_FRACTION} with 32-bit
     * float arithmetic, truncated to an integer.
     *
     * @param maxSizeBytes           the maximum number of bytes this queue may hold
     * @param useMessageInterleaving whether message interleaving (RFC 8260 I-DATA) is used on the
     *                               association, selecting the reassembly strategy
     */
    public ReassemblyQueue(int maxSizeBytes, boolean useMessageInterleaving) {
        this(maxSizeBytes, Integer.MAX_VALUE, useMessageInterleaving);
    }

    /**
     * Creates an empty reassembly queue that refuses messages larger than {@code maxMessageSize}.
     *
     * <p>The watermark is computed as {@code maxSizeBytes * HIGH_WATERMARK_FRACTION} with 32-bit
     * float arithmetic, truncated to an integer.
     *
     * @param maxSizeBytes           the maximum number of bytes this queue may hold
     * @param maxMessageSize         the largest message, in bytes, this queue reassembles; see
     *                               {@link #isMessageTooLarge()}
     * @param useMessageInterleaving whether message interleaving (RFC 8260 I-DATA) is used on the
     *                               association, selecting the reassembly strategy
     */
    public ReassemblyQueue(int maxSizeBytes, int maxMessageSize, boolean useMessageInterleaving) {
        this.maxSizeBytes = maxSizeBytes;
        this.maxMessageSize = maxMessageSize;
        this.watermarkBytes = (int) (maxSizeBytes * HIGH_WATERMARK_FRACTION);
        this.queuedBytes = 0;
        this.streams = useMessageInterleaving
                ? new InterleavedReassembly(maxMessageSize)
                : new TraditionalReassembly(maxMessageSize);
        this.deferredResetStreams = null;
        this.rxMessagesCount = 0;
        this.reassembledMessages = new ArrayDeque<>();
        this.onReassembled = message -> {
            rxMessagesCount += 1;
            var charge = charge(message.payload().remaining());
            queuedBytes += charge;
            readyBytes += charge;
            reassembledMessages.addLast(message);
        };
    }

    /**
     * Returns the number of messages that have been assembled but not yet retrieved with
     * {@link #nextMessage()}.
     *
     * @return the number of assembled messages ready to be retrieved
     */
    public int messagesReadyCount() {
        return reassembledMessages.size();
    }

    /**
     * Returns the next assembled message, removing it from this queue and releasing its bytes.
     *
     * @return the next assembled message, or {@code null} if no message is ready
     */
    public Message nextMessage() {
        var message = reassembledMessages.pollFirst();
        if (message == null) {
            return null;
        }
        var charge = charge(message.payload().remaining());
        queuedBytes -= charge;
        readyBytes -= charge;
        return message;
    }

    /**
     * Returns what an entry holding {@code payloadLength} bytes of user data is charged in the
     * queue: the data, but at least {@link #MIN_ENTRY_CHARGE_BYTES}.
     *
     * @param payloadLength the user data of the fragment or message, in bytes
     * @return the charge, in bytes
     */
    static int charge(int payloadLength) {
        return Math.max(payloadLength, MIN_ENTRY_CHARGE_BYTES);
    }

    /**
     * Returns the total number of messages that have been assembled by this queue, a cumulative
     * counter that is not decreased when messages are retrieved.
     *
     * @return the total number of assembled messages
     */
    public long rxMessagesCount() {
        return rxMessagesCount;
    }

    /**
     * Adds a fragment of data to the queue. This method expects that the data is deduplicated and
     * sanity checked by the caller, e.g. by the {@link DataTracker}.
     *
     * <p>If a stream reset is deferred and the fragment belongs to one of the affected streams
     * (every stream, when the reset names none) beyond the sender's last assigned TSN, the operation is deferred (but its bytes are counted)
     * and replayed when the reset is performed.
     *
     * @param tsn  the transmission sequence number of the chunk
     * @param data the received data chunk
     */
    public void add(TransmissionSequenceNumber tsn, DataFragment data) {
        if (deferredResetStreams != null) {
            // An empty list of streams resets all streams (RFC 6525 section 4.1).
            if (tsn.compareTo(deferredResetStreams.senderLastAssignedTsn()) > 0
                    && (deferredResetStreams.streams().isEmpty()
                        || deferredResetStreams.streams().contains(data.streamKey().id()))) {
                queuedBytes += charge(data.payloadLength());
                deferredResetStreams.deferredOperations()
                        .add(new DeferredOperation.Data(tsn, data));
                return;
            }
        }

        if (data.payloadLength() > maxMessageSize) {
            // A fragment larger than the limit belongs to a message larger than the limit.
            messageTooLarge = true;
            return;
        }
        int bytesAddedToQueue;
        try {
            bytesAddedToQueue = streams.add(tsn, data, onReassembled);
        } catch (MessageTooLargeException _) {
            messageTooLarge = true;
            return;
        }

        // May be negative when messages were assembled and delivered; the int addition wraps
        // deliberately.
        queuedBytes += bytesAddedToQueue;
    }

    /**
     * Returns whether a message larger than the maximum message size this queue was created with
     * was received, as a whole or in part. Its fragments are dropped as soon as they exceed the
     * limit, so it is never delivered, and the queue stops accounting for them: once this returns
     * {@code true} the association must be aborted.
     *
     * @return true if a message exceeded the maximum message size
     */
    public boolean isMessageTooLarge() {
        return messageTooLarge;
    }

    /**
     * Returns the number of bytes this queue currently holds, counting both unassembled fragments
     * and assembled-but-not-yet-retrieved messages, each charged its user data but at
     * least {@link #MIN_ENTRY_CHARGE_BYTES}.
     *
     * @return the number of queued bytes
     */
    public int queuedBytes() {
        return queuedBytes;
    }

    /**
     * Returns whether the queue holds data that is not part of an assembled message yet: the
     * fragments of incomplete messages, complete messages waiting for an earlier one of their
     * ordered stream, and deferred operations. Only such data can turn into a deliverable
     * message, as more chunks arrive.
     *
     * @return true if some queued bytes are not ready to be retrieved
     */
    public boolean hasUnassembledData() {
        return queuedBytes - readyBytes > 0;
    }

    /**
     * Returns whether the queued bytes have reached the watermark limit.
     *
     * @return true if the queue is at or above its watermark
     */
    public boolean isAboveWatermark() {
        return queuedBytes >= watermarkBytes;
    }

    /**
     * Returns whether the queued bytes have reached the maximum queue size.
     *
     * @return true if the queue is full
     */
    public boolean isFull() {
        return queuedBytes >= maxSizeBytes;
    }

    /**
     * Returns the number of bytes charged for a deferred FORWARD-TSN operation.
     *
     * @param numStreams the number of distinct streams skipped by the operation
     * @return the charge, in bytes
     */
    private static int forwardTsnCharge(int numStreams) {
        return MIN_ENTRY_CHARGE_BYTES + numStreams * SKIPPED_STREAM_CHARGE_BYTES;
    }

    /**
     * Returns the key under which a skipped stream is merged: the stream identifier for a
     * FORWARD-TSN, the ordered/unordered stream key for an I-FORWARD-TSN.
     *
     * @param skippedStream the skipped stream
     * @return its merge key
     */
    private static Object skippedStreamKey(SkippedStream skippedStream) {
        return switch (skippedStream) {
            case SkippedStream.ForwardTsn(StreamId streamId, _) -> streamId;
            case SkippedStream.IForwardTsn(StreamKey streamKey, _) -> streamKey;
        };
    }

    /**
     * Returns whether skipping {@code later} right after {@code earlier}, on the same stream,
     * changes nothing: true when {@code later} skips no further than {@code earlier}.
     *
     * @param later   the skipped stream of a later FORWARD-TSN
     * @param earlier the skipped stream already deferred
     * @return true if {@code later} is covered by {@code earlier}
     */
    private static boolean isCoveredBy(SkippedStream later, SkippedStream earlier) {
        return switch (later) {
            case SkippedStream.ForwardTsn(_, StreamSequenceNumber ssn)
                    when earlier instanceof SkippedStream.ForwardTsn(_, StreamSequenceNumber earlierSsn) ->
                    ssn.compareTo(earlierSsn) <= 0;
            case SkippedStream.IForwardTsn(_, MessageId mid)
                    when earlier instanceof SkippedStream.IForwardTsn(_, MessageId earlierMid) ->
                    mid.compareTo(earlierMid) <= 0;
            default -> false;
        };
    }

    /**
     * Returns the deferred FORWARD-TSN a new one can be merged into, or {@code null} when it must
     * be deferred on its own.
     *
     * <p>Replaying two FORWARD-TSNs back to back has the effect of replaying one that skips up to
     * the higher TSN and names every stream of both, as long as no stream of the later one skips
     * further than the earlier one does: the unordered data is erased by TSN either way, and each
     * named stream is handled independently of the others, in the order the streams were first
     * named. A later one that skips further on a stream the earlier one names is kept apart, as
     * the complete messages between the two skip points are delivered between the two skips.
     * Only the last deferred operation is a candidate, so that a FORWARD-TSN is never replayed
     * before a DATA chunk deferred before it.
     *
     * @param skippedStreams the skipped streams of the new FORWARD-TSN
     * @return the last deferred operation, when the new FORWARD-TSN can be merged into it
     */
    private DeferredOperation.ForwardTsn mergeCandidate(List<? extends SkippedStream> skippedStreams) {
        var operations = deferredResetStreams.deferredOperations();
        if (operations.isEmpty()
                || !(operations.getLast() instanceof DeferredOperation.ForwardTsn last)) {
            return null;
        }
        for (var skippedStream : skippedStreams) {
            var earlier = last.skippedStreams().get(skippedStreamKey(skippedStream));
            if (earlier != null && !isCoveredBy(skippedStream, earlier)) {
                return null;
            }
        }
        return last;
    }

    /**
     * Returns the number of distinct streams, by merge key, of {@code skippedStreams} that the
     * provided deferred operation does not name yet.
     *
     * @param operation      the deferred operation, or {@code null} for none
     * @param skippedStreams the skipped streams of a FORWARD-TSN
     * @return the number of streams the FORWARD-TSN adds
     */
    private static int addedStreams(DeferredOperation.ForwardTsn operation,
                                    List<? extends SkippedStream> skippedStreams) {
        var keys = new LinkedHashSet<>(skippedStreams.size());
        for (var skippedStream : skippedStreams) {
            var key = skippedStreamKey(skippedStream);
            if (operation == null || !operation.skippedStreams().containsKey(key)) {
                keys.add(key);
            }
        }
        return keys.size();
    }

    /**
     * Returns whether a FORWARD-TSN for {@code newCumulativeAck} would be deferred, because a
     * stream reset is deferred and the TSN is beyond the sender's last assigned TSN.
     *
     * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
     * @return true if the FORWARD-TSN would be deferred
     */
    private boolean defersForwardTsn(TransmissionSequenceNumber newCumulativeAck) {
        return deferredResetStreams != null
                && newCumulativeAck.compareTo(deferredResetStreams.senderLastAssignedTsn()) > 0;
    }

    /**
     * Returns whether this queue can take a FORWARD-TSN/I-FORWARD-TSN chunk without growing past
     * its maximum size. A FORWARD-TSN that is not deferred only releases data, so it always fits;
     * a deferred one fits when its charge, or the charge of the streams it adds to the
     * FORWARD-TSN it is merged into, does. The caller drops a chunk that does not fit before
     * acknowledging it, so the peer sends it again, as it does a DATA chunk dropped while the
     * receiver window is closed.
     *
     * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
     * @param skippedStreams   the streams skipped by the chunk
     * @return true if {@link #handleForwardTsn(TransmissionSequenceNumber, List)} keeps the queue
     *         within its maximum size
     */
    public boolean hasRoomForForwardTsn(TransmissionSequenceNumber newCumulativeAck,
                                        List<? extends SkippedStream> skippedStreams) {
        if (!defersForwardTsn(newCumulativeAck)) {
            return true;
        }
        var candidate = mergeCandidate(skippedStreams);
        var added = addedStreams(candidate, skippedStreams);
        var charge = candidate != null
                ? (long) added * SKIPPED_STREAM_CHARGE_BYTES
                : forwardTsnCharge(added);
        return queuedBytes + charge <= maxSizeBytes;
    }

    /**
     * Handles a FORWARD-TSN/I-FORWARD-TSN chunk, asking the streams to skip/forget all data up to
     * the provided TSN.
     *
     * <p>If a stream reset is deferred and the new cumulative ack is beyond the sender's last
     * assigned TSN, the operation is deferred and replayed when the reset is performed. It is
     * charged {@link #MIN_ENTRY_CHARGE_BYTES} plus {@link #SKIPPED_STREAM_CHARGE_BYTES} per
     * skipped stream or, when merged into the FORWARD-TSN deferred just before it, the charge of
     * the streams it adds; callers check
     * {@link #hasRoomForForwardTsn(TransmissionSequenceNumber, List)} first.
     *
     * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
     * @param skippedStreams   the streams skipped by the chunk
     */
    public void handleForwardTsn(TransmissionSequenceNumber newCumulativeAck, List<? extends SkippedStream> skippedStreams) {
        if (defersForwardTsn(newCumulativeAck)) {
            deferForwardTsn(newCumulativeAck, skippedStreams);
            return;
        }

        var bytesRemovedFromQueue = streams.handleForwardTsn(newCumulativeAck, skippedStreams,
                onReassembled);
        queuedBytes -= bytesRemovedFromQueue;
    }

    /**
     * Defers a FORWARD-TSN, merging it into the FORWARD-TSN deferred just before it when replaying
     * the merged one has the same effect, and charges it.
     *
     * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
     * @param skippedStreams   the streams skipped by the chunk
     */
    private void deferForwardTsn(TransmissionSequenceNumber newCumulativeAck,
                                 List<? extends SkippedStream> skippedStreams) {
        var operations = deferredResetStreams.deferredOperations();
        var candidate = mergeCandidate(skippedStreams);
        var merged = candidate != null
                ? candidate.skippedStreams()
                : new LinkedHashMap<Object, SkippedStream>();
        var before = merged.size();
        for (var skippedStream : skippedStreams) {
            // A stream named twice keeps the further skip point.
            merged.merge(skippedStreamKey(skippedStream), skippedStream,
                    (earlier, later) -> isCoveredBy(later, earlier) ? earlier : later);
        }
        var added = merged.size() - before;
        if (candidate == null) {
            queuedBytes += forwardTsnCharge(added);
            operations.add(new DeferredOperation.ForwardTsn(newCumulativeAck, merged));
            return;
        }
        queuedBytes += added * SKIPPED_STREAM_CHARGE_BYTES;
        if (newCumulativeAck.compareTo(candidate.newCumulativeAck()) > 0) {
            operations.set(operations.size() - 1, new DeferredOperation.ForwardTsn(newCumulativeAck, merged));
        }
    }

    /**
     * The remaining bytes until the queue has reached the watermark limit, zero once the queue
     * holds the watermark or more (it can pass it by the chunk that crosses it, or by a chunk
     * that advances the cumulative TSN). The value is advertised as the SACK's unsigned a_rwnd.
     *
     * @return the number of bytes remaining until the watermark, never negative
     */
    public int remainingBytes() {
        return Math.max(0, watermarkBytes - queuedBytes);
    }

    /**
     * Enters deferred reset processing for the provided streams, unless a reset is already
     * deferred: operations on these streams beyond {@code senderLastAssignedTsn} will be
     * deferred until {@link #resetStreamsAndLeaveDeferredReset(List)} is called.
     *
     * @param senderLastAssignedTsn the sender's last assigned TSN from the reset request
     * @param streams               the streams to be reset
     */
    public void enterDeferredReset(TransmissionSequenceNumber senderLastAssignedTsn, List<StreamId> streams) {
        if (deferredResetStreams == null) {
            deferredResetStreams = new DeferredResetStreams(
                    senderLastAssignedTsn,
                    new LinkedHashSet<>(streams),
                    new ArrayList<>());
        }
    }

    /**
     * Resets the provided streams and, if a reset was deferred, leaves deferred reset processing
     * and replays all deferred operations.
     *
     * @param streams the streams to reset, or an empty list to reset all streams
     */
    public void resetStreamsAndLeaveDeferredReset(List<StreamId> streams) {
        queuedBytes -= this.streams.resetStreams(streams);
        // The field is cleared BEFORE replaying, so that the replayed operations are not deferred
        // again.
        var deferred = deferredResetStreams;
        if (deferred != null) {
            deferredResetStreams = null;
            for (var operation : deferred.deferredOperations()) {
                switch (operation) {
                    case DeferredOperation.Data(TransmissionSequenceNumber tsn, DataFragment data) -> {
                        queuedBytes -= charge(data.payloadLength());
                        add(tsn, data);
                    }
                    case DeferredOperation.ForwardTsn(TransmissionSequenceNumber tsn, LinkedHashMap<Object, SkippedStream> skipped) -> {
                        queuedBytes -= forwardTsnCharge(skipped.size());
                        handleForwardTsn(tsn, List.copyOf(skipped.values()));
                    }
                }
            }
        }
    }

    /**
     * Returns whether this queue blocks the socket from being handed over, as a bitmask of
     * reasons.
     *
     * @return the handover readiness of this queue
     */
    public HandoverReadiness handoverReadiness() {
        return HandoverReadiness.STREAM_RESET_DEFERRED
                .and(deferredResetStreams != null)
                .or(streams.handoverReadiness());
    }

    /**
     * Contributes this queue's incoming stream entries to a handover state snapshot. As
     * {@link SuspendedAssociation} is immutable, this returns an updated copy of the provided state
     * instead of mutating it, with the streams' receive entries appended.
     *
     * @param state the handover state to contribute to
     * @return a copy of the provided state with this queue's incoming stream entries appended
     */
    public SuspendedAssociation addToHandoverState(SuspendedAssociation state) {
        var rx = state.receive();
        var orderedStreams = new ArrayList<>(rx.orderedStreams());
        orderedStreams.addAll(streams.handoverOrderedStreams());
        var unorderedStreams = new ArrayList<>(rx.unorderedStreams());
        unorderedStreams.addAll(streams.handoverUnorderedStreams());
        var newRx = new SuspendedAssociation.Receive(
                rx.seenPacket(),
                rx.lastCumulativeAckedTsn(),
                rx.lastAssembledTsn(),
                rx.lastCompletedDeferredResetReqSn(),
                rx.lastCompletedResetReqSn(),
                orderedStreams,
                unorderedStreams);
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
     * Restores this queue from a handover state snapshot.
     *
     * @param state the handover state to restore from
     */
    public void restoreFromState(SuspendedAssociation state) {
        streams.restoreFromState(state);
    }
}
