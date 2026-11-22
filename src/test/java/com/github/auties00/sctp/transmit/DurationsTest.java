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
//
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp), Copyright 2025 The dcSCTP Authors

package com.github.auties00.sctp.transmit;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DurationsTest {
    @Test
    void ofSecondsDoubleConvertsExactValues() {
        assertEquals(Duration.ZERO, Durations.ofSecondsDouble(0.0));
        assertEquals(Duration.ofSeconds(1), Durations.ofSecondsDouble(1.0));
        assertEquals(Duration.ofMillis(500), Durations.ofSecondsDouble(0.5));
        assertEquals(Duration.ofSeconds(1, 500_000_000), Durations.ofSecondsDouble(1.5));
        assertEquals(Duration.ofMillis(1), Durations.ofSecondsDouble(0.001));
        assertEquals(Duration.ofMillis(100), Durations.ofSecondsDouble(0.1));
        assertEquals(Duration.ofMillis(372), Durations.ofSecondsDouble(0.372));
        assertEquals(Duration.ofSeconds(123, 456_000_000), Durations.ofSecondsDouble(123.456));
    }

    @Test
    void ofSecondsDoubleRoundsToNearestNanosecond() {
        // The double nearest to 5e-10 is slightly ABOVE half a nanosecond, so it rounds up.
        assertEquals(Duration.ofNanos(1), Durations.ofSecondsDouble(5e-10));
        assertEquals(Duration.ofNanos(1), Durations.ofSecondsDouble(1e-9));
        // The double nearest to 1.5e-9 is slightly BELOW 1.5 nanoseconds, so it rounds DOWN
        // (no tie is hit; the exact value of the double decides).
        assertEquals(Duration.ofNanos(1), Durations.ofSecondsDouble(1.5e-9));
        // The double nearest to 2.5e-9 is slightly ABOVE 2.5 nanoseconds, so it rounds up.
        assertEquals(Duration.ofNanos(3), Durations.ofSecondsDouble(2.5e-9));
    }

    @Test
    void ofSecondsDoubleRoundsTiesToEven() {
        // 0.0009765625 == 2^-10 exactly, and 2^-10 * 1e9 == 976562.5: an exact tie, which
        // Rust's Duration::from_secs_f64 rounds to even (976562).
        assertEquals(Duration.ofNanos(976_562), Durations.ofSecondsDouble(0.0009765625));
        // 0.0029296875 == 3 * 2^-10 exactly, giving the tie 2929687.5, which rounds to the even
        // neighbor 2929688.
        assertEquals(Duration.ofNanos(2_929_688), Durations.ofSecondsDouble(0.0029296875));
    }

    /**
     * The conversion through {@link BigDecimal} the allocation-free path must match exactly.
     */
    private static Duration reference(double seconds) {
        var nanos = new BigDecimal(seconds).multiply(BigDecimal.valueOf(1_000_000_000L))
                .setScale(0, RoundingMode.HALF_EVEN).toBigIntegerExact();
        var parts = nanos.divideAndRemainder(java.math.BigInteger.valueOf(1_000_000_000L));
        return Duration.ofSeconds(parts[0].longValueExact(), parts[1].longValue());
    }

    @Test
    void ofSecondsDoubleMatchesTheExactConversionOnRandomValues() {
        var random = new SplittableRandom(0x5C7FL);
        for (var i = 0; i < 1_000_000; i++) {
            // Uniform bits over every exponent up to the fast path's bound, and uniform values
            // over the range RTOs live in
            var seconds = i % 2 == 0
                    ? Math.scalb(1.0 + random.nextDouble(), random.nextInt(-40, 22))
                    : random.nextDouble(0.0, 120.0);
            assertEquals(reference(seconds), Durations.ofSecondsDouble(seconds), () -> "seconds " + seconds);
        }
    }

    @Test
    void ofSecondsDoubleMatchesTheExactConversionAroundTies() {
        var random = new SplittableRandom(0x71E5L);
        for (var i = 0; i < 200_000; i++) {
            // k / 2^m with a fractional part of exactly half a nanosecond for some products, and
            // the doubles either side of each, whose exact products straddle the tie
            var tie = (2 * random.nextLong(0, 1L << 30) + 1) / Math.scalb(1.0, random.nextInt(10, 31));
            for (var seconds : new double[]{tie, Math.nextUp(tie), Math.nextDown(tie)}) {
                assertEquals(reference(seconds), Durations.ofSecondsDouble(seconds), () -> "seconds " + seconds);
            }
        }
        var limit = 0x1p52 / 1e9;
        for (var seconds : new double[]{Math.nextDown(limit), limit, Math.nextUp(limit), Double.MIN_VALUE,
                Double.MIN_NORMAL}) {
            assertEquals(reference(seconds), Durations.ofSecondsDouble(seconds), () -> "seconds " + seconds);
        }
    }

    @Test
    void ofSecondsDoubleHandlesValuesWhoseTotalNanosOverflowLong() {
        // 1e10 seconds == 1e19 nanoseconds, which does not fit in a long.
        assertEquals(Duration.ofSeconds(10_000_000_000L), Durations.ofSecondsDouble(1e10));
    }

    @Test
    void ofSecondsDoubleMatchesExactRounding() {
        var random = new java.util.Random(20261122);
        for (var i = 0; i < 200_000; i++) {
            var seconds = switch (i % 5) {
                case 0 -> random.nextDouble();
                case 1 -> random.nextDouble() * 60;
                case 2 -> random.nextDouble() * 1e6;
                // half-nanosecond ties and their neighbours
                case 3 -> Math.scalb((double) random.nextInt(1 << 20), -random.nextInt(31));
                default -> Math.nextAfter((random.nextInt(2_000_000) + 0.5) / 1e9,
                        random.nextBoolean() ? 1 : -1);
            };
            assertEquals(reference(seconds), Durations.ofSecondsDouble(seconds), () -> "seconds " + seconds);
        }
        for (var seconds : new double[]{0x1p62, Math.nextDown(0x1p63), 0x1p53, 0x1p53 + 2, 4503599627370495.5,
                Math.nextDown(1.0), Math.nextDown(0.5e-9), Double.MIN_VALUE, Double.MIN_NORMAL}) {
            assertEquals(reference(seconds), Durations.ofSecondsDouble(seconds), () -> "seconds " + seconds);
        }
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(0x1p63));
    }

    @Test
    void ofSecondsDoubleAcceptsNegativeZero() {
        assertEquals(Duration.ZERO, Durations.ofSecondsDouble(-0.0));
    }

    @Test
    void ofSecondsDoubleRejectsNegativeValues() {
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(-1.0));
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(-1e-9));
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(Double.NEGATIVE_INFINITY));
    }

    @Test
    void ofSecondsDoubleRejectsNanAndInfinity() {
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(Double.POSITIVE_INFINITY));
    }

    @Test
    void ofSecondsDoubleRejectsValuesTooLargeForDuration() {
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(1e30));
        assertThrows(IllegalArgumentException.class, () -> Durations.ofSecondsDouble(Double.MAX_VALUE));
    }

    @Test
    void toSecondsDoubleMatchesRustAsSecsF64() {
        assertEquals(0.0, Durations.toSecondsDouble(Duration.ZERO));
        assertEquals(13.0, Durations.toSecondsDouble(Duration.ofSeconds(13)));
        assertEquals(1.5, Durations.toSecondsDouble(Duration.ofSeconds(1, 500_000_000)));
        assertEquals(0.372, Durations.toSecondsDouble(Duration.ofMillis(372)));
        assertEquals(1e-9, Durations.toSecondsDouble(Duration.ofNanos(1)));
    }

    @Test
    void roundTripPreservesNanosecondDurations() {
        var durations = new Duration[]{
                Duration.ZERO,
                Duration.ofNanos(1),
                Duration.ofNanos(976_562),
                Duration.ofNanos(999_999_999),
                Duration.ofMillis(268),
                Duration.ofMillis(314),
                Duration.ofSeconds(3),
                Duration.ofSeconds(1_000_000, 123_456_789)
        };
        for (var duration : durations) {
            assertEquals(duration, Durations.ofSecondsDouble(Durations.toSecondsDouble(duration)));
        }
    }
}
