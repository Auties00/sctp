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
 * Message Identifier (MID).
 *
 * <p>The value is an unsigned 32-bit integer stored as raw {@code int} bits. All arithmetic wraps
 * around the u32 space, and comparisons use serial number arithmetic.
 *
 * <p>From <a href="https://datatracker.ietf.org/doc/html/rfc8260#section-2.1">RFC 8260,
 * section 2.1</a>:
 *
 * <blockquote>Please note that the serial number arithmetic defined in [RFC1982] [...]
 * applies.</blockquote>
 *
 * @param value the MID value, as raw u32 bits
 */
public record MessageId(int value) implements Comparable<MessageId> {
    /**
     * Returns this MID advanced by {@code rhs}, wrapping around the u32 space.
     *
     * @param rhs the amount to add, as raw u32 bits
     * @return the advanced MID
     */
    public MessageId plus(int rhs) {
        return new MessageId(value + rhs);
    }

    /**
     * Returns whether this MID follows {@code base} within half of the sequence space. Unlike
     * {@link #compareTo(MessageId)}, this is false both ways for two values exactly half of the
     * sequence space apart, whose order is undefined.
     *
     * @param base the MID to compare with
     * @return true if this MID is strictly greater than {@code base} and less than half of the
     *         sequence space away from it
     */
    public boolean isGreaterThan(MessageId base) {
        return SerialNumbers.isGreaterSerial32(value, base.value);
    }

    /**
     * Compares this MID with {@code other} using serial number arithmetic, as defined in
     * <a href="https://datatracker.ietf.org/doc/html/rfc1982#section-3.2">RFC 1982</a>.
     *
     * @param other the MID to compare with
     * @return a negative value, zero or a positive value if this MID is less than, equal to or
     *         greater than {@code other}
     */
    @Override
    public int compareTo(MessageId other) {
        return SerialNumbers.compareSerial32(value, other.value);
    }

    /**
     * Returns the unsigned decimal representation of this MID.
     *
     * @return the unsigned decimal string
     */
    @Override
    public String toString() {
        return Integer.toUnsignedString(value);
    }
}
