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

import java.util.StringJoiner;

/**
 * Indicates whether a socket is ready for handover, expressed as a bitmask of possible reasons
 * for a socket to be not ready for handover. A value equal to {@link #READY} (an empty mask)
 * means that the socket is ready to be handed over.
 *
 * <p>The bit values are identical to the upstream dcsctp implementation, including the unused
 * gaps at bit values 32 and 256, as they form a cross-implementation contract.
 *
 * <p>Internal machinery: the public surface for suspend failures is the sealed
 * {@link com.github.auties00.sctp.exception.SuspendException} hierarchy, whose subtypes coalesce
 * these reasons into actionable categories.
 */
public final class HandoverReadiness {
    /**
     * The socket is ready for handover: no blocking reasons are set.
     */
    public static final HandoverReadiness READY = new HandoverReadiness(0);

    /**
     * The socket is not in a connection state that supports handover.
     */
    public static final HandoverReadiness WRONG_CONNECTION_STATE = new HandoverReadiness(1);

    /**
     * The send queue is not empty.
     */
    public static final HandoverReadiness SEND_QUEUE_NOT_EMPTY = new HandoverReadiness(2);

    /**
     * A stream reset request is pending.
     */
    public static final HandoverReadiness PENDING_STREAM_RESET_REQUEST = new HandoverReadiness(4);

    /**
     * The data tracker has TSN blocks pending.
     */
    public static final HandoverReadiness DATA_TRACKER_TSN_BLOCKS_PENDING =
            new HandoverReadiness(8);

    /**
     * A stream reset is pending.
     */
    public static final HandoverReadiness PENDING_STREAM_RESET = new HandoverReadiness(16);

    /**
     * A stream reset has been deferred.
     */
    public static final HandoverReadiness STREAM_RESET_DEFERRED = new HandoverReadiness(64);

    /**
     * A stream has unassembled chunks.
     */
    public static final HandoverReadiness STREAM_HAS_UNASSEMBLED_CHUNKS =
            new HandoverReadiness(128);

    /**
     * The retransmission queue has outstanding data.
     */
    public static final HandoverReadiness RETRANSMISSION_QUEUE_OUTSTANDING_DATA =
            new HandoverReadiness(512);

    /**
     * The retransmission queue is in fast recovery.
     */
    public static final HandoverReadiness RETRANSMISSION_QUEUE_FAST_RECOVERY =
            new HandoverReadiness(1024);

    /**
     * The retransmission queue is not empty.
     */
    public static final HandoverReadiness RETRANSMISSION_QUEUE_NOT_EMPTY =
            new HandoverReadiness(2048);

    private static final HandoverReadiness[] REASONS = {
            WRONG_CONNECTION_STATE,
            SEND_QUEUE_NOT_EMPTY,
            PENDING_STREAM_RESET_REQUEST,
            DATA_TRACKER_TSN_BLOCKS_PENDING,
            PENDING_STREAM_RESET,
            STREAM_RESET_DEFERRED,
            STREAM_HAS_UNASSEMBLED_CHUNKS,
            RETRANSMISSION_QUEUE_OUTSTANDING_DATA,
            RETRANSMISSION_QUEUE_FAST_RECOVERY,
            RETRANSMISSION_QUEUE_NOT_EMPTY
    };

    private static final String[] REASON_NAMES = {
            "wrong_connection_state",
            "send_queue_not_empty",
            "pending_stream_reset_request",
            "data_tracker_tsn_blocks_pending",
            "pending_stream_reset",
            "stream_reset_deferred",
            "stream_has_unassembled_chunks",
            "retransmission_queue_outstanding_data",
            "retransmission_queue_fast_recovery",
            "retransmission_queue_not_empty"
    };

    private final int value;

    private HandoverReadiness(int value) {
        this.value = value;
    }

    /**
     * Returns whether the socket is ready for handover, i.e. whether no blocking reasons are set.
     *
     * @return true if the socket is ready for handover
     */
    public boolean isReady() {
        return value == READY.value;
    }

    /**
     * Returns whether this readiness contains the provided reason.
     *
     * @param reason the reason to check for
     * @return true if any of the reason's bits are set in this readiness
     */
    public boolean contains(HandoverReadiness reason) {
        return (value & reason.value) != 0;
    }

    /**
     * Returns the union of this readiness and the provided one.
     *
     * @param other the readiness to combine with this one
     * @return a readiness containing the bits of both this readiness and the provided one
     */
    public HandoverReadiness or(HandoverReadiness other) {
        return new HandoverReadiness(value | other.value);
    }

    /**
     * Returns this readiness if the provided condition is true, or {@link #READY} otherwise.
     *
     * @param condition whether the reasons in this readiness apply
     * @return this readiness if the condition is true, {@link #READY} otherwise
     */
    public HandoverReadiness and(boolean condition) {
        return condition ? this : READY;
    }

    /**
     * Returns whether the provided object is a readiness with the same bits set as this one.
     *
     * @param object the object to compare this readiness to
     * @return true if the provided object is equal to this readiness
     */
    @Override
    public boolean equals(Object object) {
        return object instanceof HandoverReadiness that
                && value == that.value;
    }

    /**
     * Returns a hash code based on the bits set in this readiness.
     *
     * @return a hash code for this readiness
     */
    @Override
    public int hashCode() {
        return Integer.hashCode(value);
    }

    /**
     * Returns the snake_case names of the reasons set in this readiness, joined by commas.
     * Returns an empty string when the socket is ready for handover.
     *
     * @return a string representation of this readiness
     */
    @Override
    public String toString() {
        var joiner = new StringJoiner(",");
        for (var index = 0; index < REASONS.length; index++) {
            if ((value & REASONS[index].value) != 0) {
                joiner.add(REASON_NAMES[index]);
            }
        }
        return joiner.toString();
    }
}
