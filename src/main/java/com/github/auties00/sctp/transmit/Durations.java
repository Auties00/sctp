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

package com.github.auties00.sctp.transmit;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.Duration;

/**
 * Conversions between {@link Duration} and {@code double} seconds, matching upstream's
 * {@code Duration::from_secs_f64} and {@code Duration::as_secs_f64} exactly. Used by the RTO
 * estimator, whose tests assert exact millisecond values, so bit-for-bit parity matters.
 */
public final class Durations {
    private static final BigDecimal NANOS_PER_SECOND = BigDecimal.valueOf(1_000_000_000L);
    private static final BigInteger NANOS_PER_SECOND_BIG = BigInteger.valueOf(1_000_000_000L);

    private Durations() {
        throw new UnsupportedOperationException("Durations is a utility class");
    }

    /**
     * Converts a number of seconds to a {@link Duration}, matching upstream's
     * {@code Duration::from_secs_f64}: the exact real value of {@code seconds} is rounded to the
     * nearest nanosecond, with ties rounding to even.
     *
     * <p>Range deviation: upstream's {@code Duration} holds {@code u64} whole seconds while
     * {@link Duration} holds {@code long} (i64) whole seconds, so finite inputs in
     * {@code [2}<sup>{@code 63}</sup>{@code , 2}<sup>{@code 64}</sup>{@code )} seconds, which
     * upstream accepts, are unrepresentable here and throw {@link IllegalArgumentException}. No
     * caller in this port can produce such a value (RTO values are bounded by
     * {@code rtoMax}/24h).
     *
     * @param seconds the number of seconds; must be finite and non-negative
     * @return the duration
     * @throws IllegalArgumentException if {@code seconds} is negative, NaN, infinite or too large
     *                                  to represent (where upstream's {@code from_secs_f64}
     *                                  panics, plus the {@code [2}<sup>{@code 63}</sup>{@code ,
     *                                  2}<sup>{@code 64}</sup>{@code )}-second range noted above)
     */
    public static Duration ofSecondsDouble(double seconds) {
        if (Double.isNaN(seconds) || Double.isInfinite(seconds)) {
            throw new IllegalArgumentException(
                    "can not convert float seconds to Duration: value is either too big or NaN");
        }
        if (seconds < 0.0) {
            throw new IllegalArgumentException(
                    "can not convert float seconds to Duration: value is negative");
        }
        // new BigDecimal(double) is exact, so this rounds the exact real value of "seconds"
        // multiplied by 1e9 to the nearest nanosecond, ties to even, just like upstream.
        var totalNanos = new BigDecimal(seconds)
                .multiply(NANOS_PER_SECOND)
                .setScale(0, RoundingMode.HALF_EVEN)
                .toBigIntegerExact();
        var secondsAndNanos = totalNanos.divideAndRemainder(NANOS_PER_SECOND_BIG);
        try {
            return Duration.ofSeconds(secondsAndNanos[0].longValueExact(), secondsAndNanos[1].longValue());
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException(
                    "can not convert float seconds to Duration: value is either too big or NaN",
                    exception);
        }
    }

    /**
     * Converts a {@link Duration} to a number of seconds, matching upstream's
     * {@code Duration::as_secs_f64}: the whole seconds converted to {@code double}, plus the
     * nanosecond fraction divided by 1e9.
     *
     * @param duration the duration to convert
     * @return the number of seconds
     */
    public static double toSecondsDouble(Duration duration) {
        return (double) duration.getSeconds() + (double) duration.getNano() / 1e9;
    }
}
