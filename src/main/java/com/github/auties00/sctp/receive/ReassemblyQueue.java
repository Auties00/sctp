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
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.SkippedStream;

import java.util.ArrayDeque;
import java.util.ArrayList;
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
 * eventually performed.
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
         * A deferred {@link ReassemblyQueue#handleForwardTsn(TransmissionSequenceNumber, List)} operation.
         *
         * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
         * @param skippedStreams   the streams skipped by the chunk
         */
        record ForwardTsn(TransmissionSequenceNumber newCumulativeAck, List<? extends SkippedStream> skippedStreams)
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
     * beyond the sender's last assigned TSN, the operation is deferred (but its bytes are counted)
     * and replayed when the reset is performed.
     *
     * @param tsn  the transmission sequence number of the chunk
     * @param data the received data chunk
     */
    public void add(TransmissionSequenceNumber tsn, DataFragment data) {
        if (deferredResetStreams != null) {
            if (tsn.compareTo(deferredResetStreams.senderLastAssignedTsn()) > 0
                    && deferredResetStreams.streams().contains(data.streamKey().id())) {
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
     * Returns the number of bytes accounted for a deferred FORWARD-TSN operation.
     *
     * @param numStreams the number of skipped streams carried by the chunk
     * @return the accounted cost, in bytes
     */
    private static int forwardTsnCost(int numStreams) {
        return (1 + numStreams) * 4;
    }

    /**
     * Handles a FORWARD-TSN/I-FORWARD-TSN chunk, asking the streams to skip/forget all data up to
     * the provided TSN.
     *
     * <p>If a stream reset is deferred and the new cumulative ack is beyond the sender's last
     * assigned TSN, the operation is deferred (with a small byte cost accounted) and replayed
     * when the reset is performed.
     *
     * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
     * @param skippedStreams   the streams skipped by the chunk
     */
    public void handleForwardTsn(TransmissionSequenceNumber newCumulativeAck, List<? extends SkippedStream> skippedStreams) {
        if (deferredResetStreams != null
                && newCumulativeAck.compareTo(deferredResetStreams.senderLastAssignedTsn()) > 0) {
            queuedBytes += forwardTsnCost(skippedStreams.size());
            deferredResetStreams.deferredOperations()
                    .add(new DeferredOperation.ForwardTsn(newCumulativeAck, skippedStreams));
            return;
        }

        var bytesRemovedFromQueue = streams.handleForwardTsn(newCumulativeAck, skippedStreams,
                onReassembled);
        queuedBytes -= bytesRemovedFromQueue;
    }

    /**
     * The remaining bytes until the queue has reached the watermark limit.
     *
     * @return the number of bytes remaining until the watermark
     */
    public int remainingBytes() {
        return watermarkBytes - queuedBytes;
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
        this.streams.resetStreams(streams);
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
                    case DeferredOperation.ForwardTsn(TransmissionSequenceNumber tsn, List<? extends SkippedStream> skipped) -> {
                        queuedBytes -= forwardTsnCost(skipped.size());
                        handleForwardTsn(tsn, skipped);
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
