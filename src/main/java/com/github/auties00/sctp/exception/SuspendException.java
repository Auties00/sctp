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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.exception;

/**
 * Errors thrown when capturing the association state to suspend it (the Rust
 * {@code HandoverError::NotReady}): the association is not quiescent, so its state cannot be
 * captured.
 *
 * <p>The concrete subtype identifies the category of the highest-priority condition that blocks
 * the capture, chosen in the fixed order {@link NotConnected}, {@link SendQueueNotEmpty},
 * {@link DataInFlight}, {@link ReceiveIncomplete}, {@link StreamResetPending}; the exception
 * message lists every precise blocking reason. A failed suspend is non-destructive: the socket
 * is left untouched.
 */
public abstract sealed class SuspendException extends SctpException
        permits SuspendException.NotConnected, SuspendException.SendQueueNotEmpty,
                SuspendException.DataInFlight, SuspendException.ReceiveIncomplete,
                SuspendException.StreamResetPending {
    SuspendException(String message) {
        super(message);
    }

    /**
     * The association is not in a connection state that supports suspending: it is neither
     * closed nor established (for example, a connection or shutdown is in progress).
     */
    public static final class NotConnected extends SuspendException {
        /**
         * Creates the exception.
         *
         * @param message the message, listing every precise blocking reason
         */
        public NotConnected(String message) {
            super(message);
        }
    }

    /**
     * The send queue still holds messages that have not been fully transmitted.
     */
    public static final class SendQueueNotEmpty extends SuspendException {
        /**
         * Creates the exception.
         *
         * @param message the message, listing every precise blocking reason
         */
        public SendQueueNotEmpty(String message) {
            super(message);
        }
    }

    /**
     * The retransmission queue still tracks data in flight: it has outstanding (unacknowledged)
     * data, is in fast recovery, or is not empty.
     */
    public static final class DataInFlight extends SuspendException {
        /**
         * Creates the exception.
         *
         * @param message the message, listing every precise blocking reason
         */
        public DataInFlight(String message) {
            super(message);
        }
    }

    /**
     * The receive side has not fully assembled and delivered everything the peer sent: the data
     * tracker has TSN blocks pending, or a stream has unassembled chunks.
     */
    public static final class ReceiveIncomplete extends SuspendException {
        /**
         * Creates the exception.
         *
         * @param message the message, listing every precise blocking reason
         */
        public ReceiveIncomplete(String message) {
            super(message);
        }
    }

    /**
     * A stream reset operation has not completed: a stream reset request is in flight, a stream
     * reset is pending, or a stream reset has been deferred.
     */
    public static final class StreamResetPending extends SuspendException {
        /**
         * Creates the exception.
         *
         * @param message the message, listing every precise blocking reason
         */
        public StreamResetPending(String message) {
            super(message);
        }
    }
}
