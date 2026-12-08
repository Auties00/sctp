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
 * Serial number arithmetic comparisons.
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc1982#section-3.2">RFC 1982,
 * section 3.2</a>.
 *
 * <p>Note that this ordering is deliberately NOT the plain unsigned ordering (for example
 * {@code TransmissionSequenceNumber(0)} compares greater than {@code TransmissionSequenceNumber(0xFFFFFFFF)}) and, per RFC 1982, it is formally
 * non-transitive over the full sequence space. It is sound in practice because live keys always
 * stay within half the sequence space. Do not "simplify" these comparisons with signed subtraction
 * or {@link Integer#compareUnsigned(int, int)}: both differ from this ordering (signed subtraction
 * differs at the ambiguous 2^31 boundary, where RFC 1982 returns greater).
 */
public final class SerialNumbers {
    private SerialNumbers() {
        throw new UnsupportedOperationException("SerialNumbers is a utility class");
    }

    /**
     * Compares two unsigned 32-bit serial numbers, stored as raw {@code int} bits, per
     * <a href="https://datatracker.ietf.org/doc/html/rfc1982#section-3.2">RFC 1982,
     * section 3.2</a>.
     *
     * @param a the first serial number, as raw u32 bits
     * @param b the second serial number, as raw u32 bits
     * @return a negative value if {@code a} is less than {@code b}, zero if they are equal, and a
     *         positive value if {@code a} is greater than {@code b}
     */
    public static int compareSerial32(int a, int b) {
        if (a == b) {
            return 0;
        }
        var ua = Integer.toUnsignedLong(a);
        var ub = Integer.toUnsignedLong(b);
        return ((ua < ub && (ub - ua) < (1L << 31)) || (ua > ub && (ua - ub) > (1L << 31))) ? -1 : 1;
    }

    /**
     * Compares two unsigned 16-bit serial numbers, stored in the low 16 bits of an {@code int},
     * per <a href="https://datatracker.ietf.org/doc/html/rfc1982#section-3.2">RFC 1982,
     * section 3.2</a>.
     *
     * @param a the first serial number, in the range {@code [0, 0xFFFF]}
     * @param b the second serial number, in the range {@code [0, 0xFFFF]}
     * @return a negative value if {@code a} is less than {@code b}, zero if they are equal, and a
     *         positive value if {@code a} is greater than {@code b}
     */
    public static int compareSerial16(int a, int b) {
        assert (a & 0xFFFF) == a : "a is not a u16";
        assert (b & 0xFFFF) == b : "b is not a u16";
        if (a == b) {
            return 0;
        }
        return ((a < b && (b - a) < (1 << 15)) || (a > b && (a - b) > (1 << 15))) ? -1 : 1;
    }

    /**
     * Returns whether the unsigned 32-bit serial number {@code a} lies strictly in the forward half
     * of the sequence space from {@code b}: after it, and less than 2^31 away. Unlike
     * {@link #compareSerial32(int, int)}, this is false both ways for two numbers exactly 2^31
     * apart, where RFC 1982 leaves the order undefined.
     *
     * @param a the serial number to test, as raw u32 bits
     * @param b the base serial number, as raw u32 bits
     * @return true if {@code a} is a successor of {@code b} within half of the sequence space
     */
    public static boolean isGreaterSerial32(int a, int b) {
        var diff = Integer.toUnsignedLong(a - b);
        return diff > 0 && diff < (1L << 31);
    }

    /**
     * Returns whether the unsigned 16-bit serial number {@code a} lies strictly in the forward half
     * of the sequence space from {@code b}: after it, and less than 2^15 away. Unlike
     * {@link #compareSerial16(int, int)}, this is false both ways for two numbers exactly 2^15
     * apart, where RFC 1982 leaves the order undefined.
     *
     * @param a the serial number to test, in the range {@code [0, 0xFFFF]}
     * @param b the base serial number, in the range {@code [0, 0xFFFF]}
     * @return true if {@code a} is a successor of {@code b} within half of the sequence space
     */
    public static boolean isGreaterSerial16(int a, int b) {
        var diff = (a - b) & 0xFFFF;
        return diff > 0 && diff < (1 << 15);
    }
}
