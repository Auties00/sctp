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

import java.util.List;
import java.util.function.Consumer;

/**
 * Implementations of this interface will be called when data is received, when data should be
 * skipped/forgotten or when sequence number should be reset.
 *
 * <p>As a result of these operations (mainly when data is received), the implementations of this
 * interface should notify when a message has been assembled, by calling the provided callback of
 * type {@code Consumer<Message>}. How it assembles messages will depend on e.g. if a message was
 * sent on an ordered or unordered stream.
 *
 * <p>Implementations will, for each operation, indicate how much additional memory that has
 * been used as a result of performing the operation. This is used to limit the maximum amount of
 * memory used, to prevent out-of-memory situations.
 *
 * <p>Because the {@link SuspendedAssociation} handover records are immutable, implementations do not
 * mutate a state object when contributing to a handover snapshot: they return the per-stream
 * receive entries via {@link #handoverOrderedStreams()} and {@link #handoverUnorderedStreams()},
 * and the caller assembles the {@link SuspendedAssociation.Receive} record from them (accumulating
 * all other fields before constructing it).
 */
interface ReassemblyStrategy {
    /**
     * Adds a data chunk to a stream as identified in {@code data}. If it was the last remaining
     * chunk in a message, reassemble one (or several, in case of ordered chunks) messages.
     *
     * <p>This method expects that the data is deduplicated and sanity checked by the caller, e.g.
     * by the DataTracker.
     *
     * @param tsn           the transmission sequence number of the chunk
     * @param data          the received data chunk
     * @param onReassembled called for every message assembled as a result of this operation
     * @return the additional number of bytes added to the queue as a result of performing this
     *         operation; if this addition resulted in messages being assembled and delivered,
     *         this may be negative
     */
    int add(TransmissionSequenceNumber tsn, DataFragment data, Consumer<Message> onReassembled);

    /**
     * Called for incoming FORWARD-TSN/I-FORWARD-TSN chunks, when the sender wishes the received
     * to skip/forget about data up until the provided TSN. This is used to implement partial
     * reliability, such as limiting the number of retransmissions or the an expiration duration.
     * As a result of skipping data, this may result in the implementation being able to assemble
     * messages in ordered streams.
     *
     * @param newCumulativeAck the TSN up to which data should be skipped/forgotten
     * @param skippedStreams   the streams skipped by the chunk
     * @param onReassembled    called for every message assembled as a result of this operation
     * @return the number of bytes removed from the queue as a result of this operation
     */
    int handleForwardTsn(TransmissionSequenceNumber newCumulativeAck, List<? extends SkippedStream> skippedStreams,
                         Consumer<Message> onReassembled);

    /**
     * Called for incoming (possibly deferred) RE_CONFIG chunks asking for either a few streams,
     * or all streams (when the list is empty) to be reset, that is, to have their next SSN or Message ID
     * to be zero.
     *
     * <p>The unassembled fragments of the reset streams are discarded, as their sequence numbers
     * no longer identify the messages the sender will send next.
     *
     * @param streams the streams to reset, or an empty list to reset all streams
     * @return the number of bytes removed from the queue as a result of this operation
     */
    int resetStreams(List<StreamId> streams);

    /**
     * Returns whether these streams block the socket from being handed over, as a bitmask of
     * reasons.
     *
     * @return the handover readiness of these streams
     */
    HandoverReadiness handoverReadiness();

    /**
     * Returns the per-stream receive state entries of the incoming ordered streams, for the
     * caller to include in the {@link SuspendedAssociation.Receive} record it assembles.
     *
     * @return the handover receive state of the incoming ordered streams
     */
    List<SuspendedAssociation.OrderedStream> handoverOrderedStreams();

    /**
     * Returns the per-stream receive state entries of the incoming unordered streams, for the
     * caller to include in the {@link SuspendedAssociation.Receive} record it assembles.
     *
     * @return the handover receive state of the incoming unordered streams
     */
    List<SuspendedAssociation.UnorderedStream> handoverUnorderedStreams();

    /**
     * Restores these streams from a socket state snapshot, recreating the incoming stream state
     * captured by {@link #handoverOrderedStreams()} and {@link #handoverUnorderedStreams()}.
     *
     * @param state the state snapshot to restore from
     */
    void restoreFromState(SuspendedAssociation state);
}
