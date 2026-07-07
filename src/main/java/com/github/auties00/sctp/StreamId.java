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
 * Stream Identifier.
 *
 * @param value the stream identifier, an unsigned 16-bit value in the range {@code [0, 65535]};
 *              values outside the range are rejected with an {@link IllegalArgumentException}
 */
public record StreamId(int value) implements Comparable<StreamId> {
    /**
     * Validates the identifier.
     *
     * @throws IllegalArgumentException if {@code value} is not in {@code [0, 65535]}
     */
    public StreamId {
        if (value < 0 || value > 0xFFFF) {
            throw new IllegalArgumentException("value must be an unsigned 16-bit integer: " + value);
        }
    }

    /**
     * Creates a stream identifier from its numeric value.
     *
     * @param value the stream identifier, an unsigned 16-bit value in the range {@code [0, 65535]}
     * @return a {@code StreamId} wrapping {@code value}
     * @throws IllegalArgumentException if {@code value} is not in {@code [0, 65535]}
     */
    public static StreamId of(int value) {
        return new StreamId(value);
    }

    /**
     * Compares this stream identifier with another one by their numeric value.
     *
     * @param other the stream identifier to compare against
     * @return a negative integer, zero, or a positive integer as this identifier is less than,
     *         equal to, or greater than {@code other}
     */
    @Override
    public int compareTo(StreamId other) {
        return Integer.compare(value, other.value);
    }
}
