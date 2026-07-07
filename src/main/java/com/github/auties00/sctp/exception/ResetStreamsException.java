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
 * Errors that can occur when requesting a reset of outgoing streams (the Rust
 * {@code ResetStreamsError}).
 */
public abstract sealed class ResetStreamsException extends SctpException
        permits ResetStreamsException.NotConnected, ResetStreamsException.NotSupported,
                ResetStreamsException.Failed {
    private ResetStreamsException(String message) {
        super(message);
    }

    /**
     * Thrown when requesting a stream reset while the socket is not connected.
     */
    public static final class NotConnected extends ResetStreamsException {
        /**
         * Creates the exception, with the message {@code "socket is not connected"}.
         */
        public NotConnected() {
            super("socket is not connected");
        }
    }

    /**
     * Thrown when the peer does not support stream resetting (RFC 6525).
     */
    public static final class NotSupported extends ResetStreamsException {
        /**
         * Creates the exception, with the message
         * {@code "peer does not support stream resetting"}.
         */
        public NotSupported() {
            super("peer does not support stream resetting");
        }
    }

    /**
     * Thrown by the blocking stream reset operation when the peer denied or failed the reset
     * request (the asynchronous {@code StreamsResetFailed} outcome of the RE-CONFIG round-trip).
     */
    public static final class Failed extends ResetStreamsException {
        /**
         * Creates the exception, with the message
         * {@code "the peer denied or failed the stream reset request"}.
         */
        public Failed() {
            super("the peer denied or failed the stream reset request");
        }
    }
}
