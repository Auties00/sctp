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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.SocketEvent;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * Send options for sending messages.
 *
 * <p>No component may be {@code null}: a {@code null} component is rejected with a
 * {@link NullPointerException}, a negative {@code lifetime} or an out-of-range
 * {@code maxRetransmissions} with an {@link IllegalArgumentException}.
 *
 * @param unordered          if the message should be sent with unordered message delivery
 * @param lifetime           if set, will discard messages that haven't been correctly sent and
 *                           received before the lifetime has expired. This is only available if
 *                           the peer supports the Partial Reliability Extension
 *                           (<a href="https://datatracker.ietf.org/doc/html/rfc3758">RFC 3758</a>);
 *                           empty means fully reliable delivery
 * @param maxRetransmissions if set, limits the number of retransmissions (an unsigned 16-bit
 *                           value). This is only available if the peer supports the Partial
 *                           Reliability Extension
 *                           (<a href="https://datatracker.ietf.org/doc/html/rfc3758">RFC 3758</a>);
 *                           empty, like {@code 65535}, means unlimited retransmissions
 * @param lifecycleId        if set, will generate lifecycle events for this message, see e.g.
 *                           {@link SocketEvent.Lifecycle.FullySent}. This value is decided
 *                           by the client and the library will provide it to all lifecycle events
 */
public record SendOptions(
        boolean unordered,
        Optional<Duration> lifetime,
        OptionalInt maxRetransmissions,
        Optional<LifecycleId> lifecycleId) {
    private static final SendOptions DEFAULTS =
            new SendOptions(false, Optional.empty(), OptionalInt.empty(), Optional.empty());

    /**
     * Validates the components.
     *
     * @throws NullPointerException     if any component is {@code null}
     * @throws IllegalArgumentException if {@code lifetime} is negative, or if
     *                                  {@code maxRetransmissions} is not an unsigned 16-bit value
     */
    public SendOptions {
        Objects.requireNonNull(lifetime, "lifetime");
        Objects.requireNonNull(maxRetransmissions, "maxRetransmissions");
        Objects.requireNonNull(lifecycleId, "lifecycleId");
        if (lifetime.isPresent() && lifetime.get().isNegative()) {
            throw new IllegalArgumentException("lifetime must not be negative: " + lifetime.get());
        }
        if (maxRetransmissions.isPresent()
                && (maxRetransmissions.getAsInt() < 0 || maxRetransmissions.getAsInt() > 0xFFFF)) {
            throw new IllegalArgumentException(
                    "maxRetransmissions must be an unsigned 16-bit integer: " + maxRetransmissions.getAsInt());
        }
    }

    /**
     * Returns the default send options: ordered delivery, no lifetime, unlimited retransmissions
     * and no lifecycle events (the Rust {@code SendOptions::default()}).
     *
     * @return the default send options
     */
    public static SendOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Returns a new builder, pre-filled with the default send options.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * A fluent builder of {@link SendOptions}, starting from {@link SendOptions#defaults()}.
     */
    public static final class Builder {
        private boolean unordered = false;
        private Optional<Duration> lifetime = Optional.empty();
        private OptionalInt maxRetransmissions = OptionalInt.empty();
        private Optional<LifecycleId> lifecycleId = Optional.empty();

        private Builder() {

        }

        /**
         * Sets whether the message should be sent with unordered message delivery. See
         * {@link SendOptions#unordered()}.
         *
         * @param unordered whether the message should be delivered unordered
         * @return this builder
         */
        public Builder unordered(boolean unordered) {
            this.unordered = unordered;
            return this;
        }

        /**
         * Sets the lifetime after which the message is discarded if it hasn't been correctly sent
         * and received. See {@link SendOptions#lifetime()}.
         *
         * @param lifetime the message lifetime; must not be negative
         * @return this builder
         * @throws NullPointerException if {@code lifetime} is {@code null}
         */
        public Builder lifetime(Duration lifetime) {
            this.lifetime = Optional.of(lifetime);
            return this;
        }

        /**
         * Sets the maximum number of retransmissions of the message. See
         * {@link SendOptions#maxRetransmissions()}.
         *
         * @param maxRetransmissions the retransmission limit, an unsigned 16-bit value
         * @return this builder
         */
        public Builder maxRetransmissions(int maxRetransmissions) {
            this.maxRetransmissions = OptionalInt.of(maxRetransmissions);
            return this;
        }

        /**
         * Sets the lifecycle identifier used to generate lifecycle events for the message. See
         * {@link SendOptions#lifecycleId()}.
         *
         * @param lifecycleId the lifecycle identifier
         * @return this builder
         * @throws NullPointerException if {@code lifecycleId} is {@code null}
         */
        public Builder lifecycleId(LifecycleId lifecycleId) {
            this.lifecycleId = Optional.of(lifecycleId);
            return this;
        }

        /**
         * Builds the send options.
         *
         * @return the built send options
         * @throws IllegalArgumentException if {@code lifetime} is negative or
         *                                  {@code maxRetransmissions} is not in the range
         *                                  {@code [0, 65535]}
         */
        public SendOptions build() {
            return new SendOptions(unordered, lifetime, maxRetransmissions, lifecycleId);
        }
    }
}
