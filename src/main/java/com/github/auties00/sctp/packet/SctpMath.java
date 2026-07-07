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

package com.github.auties00.sctp.packet;

/**
 * Integer math helpers.
 *
 * <p>Each operation is provided as an {@code int} and a {@code long} overload.
 * Two's-complement arithmetic makes the bit tricks work for negative values too.
 */
public final class SctpMath {
    private SctpMath() {
        throw new UnsupportedOperationException("SctpMath is a utility class");
    }

    /**
     * Rounds {@code a} up to the nearest multiple of four ({@code (a + 3) & !3}).
     *
     * @param a the value to round
     * @return the smallest multiple of four that is greater than or equal to {@code a}
     */
    public static int roundUpTo4(int a) {
        return (a + 3) & ~3;
    }

    /**
     * Rounds {@code a} up to the nearest multiple of four ({@code (a + 3) & !3}).
     *
     * @param a the value to round
     * @return the smallest multiple of four that is greater than or equal to {@code a}
     */
    public static long roundUpTo4(long a) {
        return (a + 3) & ~3L;
    }

    /**
     * Rounds {@code a} down to the nearest multiple of four ({@code a & !3}).
     *
     * @param a the value to round
     * @return the largest multiple of four that is less than or equal to {@code a}
     */
    public static int roundDownTo4(int a) {
        return a & ~3;
    }

    /**
     * Rounds {@code a} down to the nearest multiple of four ({@code a & !3}).
     *
     * @param a the value to round
     * @return the largest multiple of four that is less than or equal to {@code a}
     */
    public static long roundDownTo4(long a) {
        return a & ~3L;
    }

    /**
     * Returns whether {@code a} is evenly divisible by four ({@code (a % 4) == 0}).
     *
     * @param a the value to test
     * @return true if {@code a} is a multiple of four
     */
    public static boolean isDivisibleBy4(int a) {
        return (a % 4) == 0;
    }

    /**
     * Returns whether {@code a} is evenly divisible by four ({@code (a % 4) == 0}).
     *
     * @param a the value to test
     * @return true if {@code a} is a multiple of four
     */
    public static boolean isDivisibleBy4(long a) {
        return (a % 4) == 0;
    }
}
