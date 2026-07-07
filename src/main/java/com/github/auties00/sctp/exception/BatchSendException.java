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

import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;
import com.github.auties00.sctp.Message;

/**
 * Errors occurring during batch sending, thrown by the socket's multi-message send operations
 * (the Rust {@code BatchSendError}). It carries one {@link Failure} for each message that could
 * not be enqueued; messages not listed were enqueued successfully.
 */
public final class BatchSendException extends SctpException {
    /**
     * The send errors and the indices, in the batch, of the messages that caused them; an
     * immutable list.
     */
    private final List<Failure> failures;

    /**
     * Creates the exception, with the message
     * {@code "batch send failed with errors: [(<index>, <error>), ...]"}.
     *
     * @param failures the send errors and the indices of the messages that caused them
     * @throws NullPointerException if {@code failures} or any of its elements is {@code null}
     */
    public BatchSendException(List<Failure> failures) {
        super(describe(List.copyOf(failures)));
        this.failures = List.copyOf(failures);
    }

    /**
     * Returns the send errors and the indices, in the batch, of the messages that caused them.
     *
     * @return an immutable list of failures
     */
    public List<Failure> failures() {
        return failures;
    }

    private static String describe(List<Failure> failures) {
        var joiner = new StringJoiner(", ", "[", "]");
        for (var failure : failures) {
            joiner.add("(" + failure.index() + ", " + debugString(failure.error()) + ")");
        }
        return "batch send failed with errors: " + joiner;
    }

    // Mirrors the Rust Debug representation of SendError, used by BatchSendError's error string
    private static String debugString(SendException error) {
        return switch (error) {
            case SendException.EmptyPayload ignored -> "EmptyPayload";
            case SendException.MessageTooLarge tooLarge ->
                    "MessageTooLarge { len: " + tooLarge.length() + ", limit: " + tooLarge.limit() + " }";
            case SendException.ResourceExhaustion ignored -> "ResourceExhaustion";
            case SendException.ShuttingDown ignored -> "ShuttingDown";
        };
    }

    /**
     * The failure to enqueue a single message of a batch.
     *
     * @param index   the index, in the batch passed to the send operation, of the message that
     *                could not be enqueued
     * @param message the message that could not be enqueued; never {@code null}
     * @param error   why the message could not be enqueued; never {@code null}
     */
    public record Failure(int index, Message message, SendException error) {
        /**
         * Validates the components.
         *
         * @throws NullPointerException if {@code message} or {@code error} is {@code null}
         */
        public Failure {
            Objects.requireNonNull(message, "message");
            Objects.requireNonNull(error, "error");
        }
    }
}
