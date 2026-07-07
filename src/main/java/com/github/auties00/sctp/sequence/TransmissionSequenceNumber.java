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

package com.github.auties00.sctp.sequence;

/**
 * Transmission Sequence Number (TSN).
 *
 * <p>The value is an unsigned 32-bit integer stored as raw {@code int} bits. All arithmetic wraps
 * around the u32 space, and comparisons use serial number arithmetic.
 *
 * <p>From <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-1.6-2">RFC 9260,
 * section 1.6</a>:
 *
 * <blockquote>Comparisons and arithmetic on TSNs in this document SHOULD use Serial Number
 * Arithmetic, as defined in [RFC1982] [...]</blockquote>
 *
 * @param value the TSN value, as raw u32 bits
 */
public record TransmissionSequenceNumber(int value) implements Comparable<TransmissionSequenceNumber> {
    /**
     * Returns this TSN advanced by {@code rhs}, wrapping around the u32 space.
     *
     * @param rhs the amount to add, as raw u32 bits
     * @return the advanced TSN
     */
    public TransmissionSequenceNumber plus(int rhs) {
        return new TransmissionSequenceNumber(value + rhs);
    }

    /**
     * Returns this TSN rewound by {@code rhs}, wrapping around the u32 space.
     *
     * @param rhs the amount to subtract, as raw u32 bits
     * @return the rewound TSN
     */
    public TransmissionSequenceNumber minus(int rhs) {
        return new TransmissionSequenceNumber(value - rhs);
    }

    /**
     * Returns the symmetric wrapping distance between this TSN and {@code other}.
     * The u32 result is widened to an unsigned {@code long}.
     *
     * @param other the TSN to measure the distance to
     * @return the distance, in the range {@code [0, 0xFFFFFFFF]}
     */
    public long distanceTo(TransmissionSequenceNumber other) {
        return compareTo(other) > 0
                ? Integer.toUnsignedLong(value - other.value)
                : Integer.toUnsignedLong(other.value - value);
    }

    /**
     * Compares this TSN with {@code other} using serial number arithmetic, as defined in
     * <a href="https://datatracker.ietf.org/doc/html/rfc1982#section-3.2">RFC 1982</a>.
     *
     * @param other the TSN to compare with
     * @return a negative value, zero or a positive value if this TSN is less than, equal to or
     *         greater than {@code other}
     */
    @Override
    public int compareTo(TransmissionSequenceNumber other) {
        return SerialNumbers.compareSerial32(value, other.value);
    }

    /**
     * Returns the unsigned decimal representation of this TSN.
     *
     * @return the unsigned decimal string
     */
    @Override
    public String toString() {
        return Integer.toUnsignedString(value);
    }
}
