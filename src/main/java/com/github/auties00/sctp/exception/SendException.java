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
 * Errors that can occur when attempting to send a message, thrown by the socket's send
 * operations (the Rust {@code SendError}).
 */
public abstract sealed class SendException extends SctpException
        permits SendException.EmptyPayload, SendException.MessageTooLarge,
                SendException.ResourceExhaustion, SendException.ShuttingDown {
    private SendException(String message) {
        super(message);
    }

    /**
     * Thrown when the payload of the message to send is empty.
     */
    public static final class EmptyPayload extends SendException {
        /**
         * Creates the exception, with the message {@code "message payload cannot be empty"}.
         */
        public EmptyPayload() {
            super("message payload cannot be empty");
        }
    }

    /**
     * Thrown when the payload of the message to send is larger than the configured
     * {@code maxMessageSize}.
     */
    public static final class MessageTooLarge extends SendException {
        /**
         * The size of the rejected message's payload, in bytes.
         */
        private final int length;

        /**
         * The configured {@code maxMessageSize}, in bytes.
         */
        private final int limit;

        /**
         * Creates the exception, with the message
         * {@code "message size (<length>) exceeds configured max_message_size (<limit>)"}.
         *
         * @param length the size of the rejected message's payload, in bytes
         * @param limit  the configured {@code maxMessageSize}, in bytes
         */
        public MessageTooLarge(int length, int limit) {
            super("message size (" + length + ") exceeds configured max_message_size (" + limit + ")");
            this.length = length;
            this.limit = limit;
        }

        /**
         * Returns the size of the rejected message's payload.
         *
         * @return the payload size, in bytes
         */
        public int length() {
            return length;
        }

        /**
         * Returns the configured {@code maxMessageSize} the message exceeded.
         *
         * @return the limit, in bytes
         */
        public int limit() {
            return limit;
        }
    }

    /**
     * Thrown when the send queue is full.
     */
    public static final class ResourceExhaustion extends SendException {
        /**
         * Creates the exception, with the message {@code "send queue is full"}.
         */
        public ResourceExhaustion() {
            super("send queue is full");
        }
    }

    /**
     * Thrown when attempting to send while the socket is shutting down or closed.
     */
    public static final class ShuttingDown extends SendException {
        /**
         * Creates the exception, with the message {@code "socket is shutting down or closed"}.
         */
        public ShuttingDown() {
            super("socket is shutting down or closed");
        }
    }
}
