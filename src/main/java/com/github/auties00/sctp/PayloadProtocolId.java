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
 * Payload Protocol Identifier (PPID).
 *
 * @param value the payload protocol identifier, an unsigned 32-bit value in the range
 *              {@code [0, 4294967295]}; values outside the range are rejected with an
 *              {@link IllegalArgumentException}
 */
public record PayloadProtocolId(long value) {
    /**
     * Validates the identifier.
     *
     * @throws IllegalArgumentException if {@code value} is not in {@code [0, 4294967295]}
     */
    public PayloadProtocolId {
        if (value < 0 || value > 0xFFFF_FFFFL) {
            throw new IllegalArgumentException("value must be an unsigned 32-bit integer: " + value);
        }
    }

    /**
     * Creates a payload protocol identifier from its numeric value.
     *
     * @param value the payload protocol identifier, an unsigned 32-bit value in the range
     *              {@code [0, 4294967295]}
     * @return a {@code PayloadProtocolId} wrapping {@code value}
     * @throws IllegalArgumentException if {@code value} is not in {@code [0, 4294967295]}
     */
    public static PayloadProtocolId of(long value) {
        return new PayloadProtocolId(value);
    }
}
