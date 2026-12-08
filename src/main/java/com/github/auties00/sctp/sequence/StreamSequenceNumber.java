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
 * Stream Sequence Number (SSN).
 *
 * <p>The value is an unsigned 16-bit integer. The canonical constructor masks the value with
 * {@code 0xFFFF}, so all arithmetic wraps around the
 * u16 space. Comparisons use serial number arithmetic.
 *
 * <p>From <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-1.6">RFC 9260,
 * section 1.6</a>:
 *
 * <blockquote>Any arithmetic done on Stream Sequence Numbers SHOULD use Serial Number Arithmetic,
 * as defined in [RFC1982] [...]</blockquote>
 *
 * @param value the SSN value; masked with {@code 0xFFFF} on construction
 */
public record StreamSequenceNumber(int value) implements Comparable<StreamSequenceNumber> {
    /**
     * Masks the value to the u16 range, giving all arithmetic u16 wrapping semantics.
     *
     * @param value the SSN value; only the low 16 bits are kept
     */
    public StreamSequenceNumber {
        value &= 0xFFFF;
    }

    /**
     * Returns this SSN advanced by {@code rhs}, wrapping around the u16 space.
     *
     * @param rhs the amount to add
     * @return the advanced SSN
     */
    public StreamSequenceNumber plus(int rhs) {
        return new StreamSequenceNumber(value + rhs);
    }

    /**
     * Returns this SSN rewound by {@code rhs}, wrapping around the u16 space.
     *
     * @param rhs the amount to subtract
     * @return the rewound SSN
     */
    public StreamSequenceNumber minus(int rhs) {
        return new StreamSequenceNumber(value - rhs);
    }

    /**
     * Returns whether this SSN follows {@code base} within half of the sequence space. Unlike
     * {@link #compareTo(StreamSequenceNumber)}, this is false both ways for two values exactly half of the
     * sequence space apart, whose order is undefined.
     *
     * @param base the SSN to compare with
     * @return true if this SSN is strictly greater than {@code base} and less than half of the
     *         sequence space away from it
     */
    public boolean isGreaterThan(StreamSequenceNumber base) {
        return SerialNumbers.isGreaterSerial16(value, base.value);
    }

    /**
     * Compares this SSN with {@code other} using serial number arithmetic, as defined in
     * <a href="https://datatracker.ietf.org/doc/html/rfc1982#section-3.2">RFC 1982</a>.
     *
     * @param other the SSN to compare with
     * @return a negative value, zero or a positive value if this SSN is less than, equal to or
     *         greater than {@code other}
     */
    @Override
    public int compareTo(StreamSequenceNumber other) {
        return SerialNumbers.compareSerial16(value, other.value);
    }

    /**
     * Returns the decimal representation of this SSN.
     *
     * @return the decimal string
     */
    @Override
    public String toString() {
        return Integer.toString(value);
    }
}
