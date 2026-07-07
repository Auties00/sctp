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

package com.github.auties00.sctp;

/**
 * An identifier that can be set on sent messages, and picked by the sending client. If set,
 * lifecycle events will be generated, and eventually {@link SocketEvent.Lifecycle.End} will be
 * generated to indicate that the lifecycle isn't tracked any longer.
 *
 * <p>The value zero (0) is not a valid lifecycle identifier and is rejected by the constructor:
 * callers that don't want lifecycle events simply don't tag the send with an identifier
 * ({@link SctpChannel.SendRequest#lifecycleId(LifecycleId)} is never called on the request).
 *
 * @param value the identifier as raw unsigned 64-bit bits; zero is rejected with an
 *              {@link IllegalArgumentException}. Values above {@link Long#MAX_VALUE} appear as
 *              negative {@code long}s
 */
public record LifecycleId(long value) {
    /**
     * Validates the identifier.
     *
     * @throws IllegalArgumentException if {@code value} is zero
     */
    public LifecycleId {
        if (value == 0) {
            throw new IllegalArgumentException("zero is not a valid lifecycle identifier");
        }
    }

    /**
     * Creates a lifecycle identifier from its numeric value.
     *
     * @param value the identifier as raw unsigned 64-bit bits; values above
     *              {@link Long#MAX_VALUE} appear as negative {@code long}s
     * @return a {@code LifecycleId} wrapping {@code value}
     * @throws IllegalArgumentException if {@code value} is zero
     */
    public static LifecycleId of(long value) {
        return new LifecycleId(value);
    }
}
