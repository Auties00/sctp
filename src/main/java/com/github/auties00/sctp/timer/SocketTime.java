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

package com.github.auties00.sctp.timer;

import java.time.Duration;
import java.util.Objects;

/**
 * Represents a point in time relative to the creation of the socket.
 *
 * <p>This is an absolute timestamp within the "Socket Epoch": the socket is created at
 * {@link #zero()}, and every timestamp fed to or returned by the socket measures the time elapsed
 * since that moment. The value is backed by a non-negative number of nanoseconds;
 * {@link Long#MAX_VALUE} nanoseconds is reserved as {@link #infiniteFuture()} (the Java
 * counterpart of Rust's {@code Duration::MAX}).
 *
 * @param nanos the number of nanoseconds elapsed since the socket was created; negative values
 *              are rejected with an {@link IllegalArgumentException}. {@link Long#MAX_VALUE}
 *              represents {@link #infiniteFuture()}
 */
public record SocketTime(long nanos) implements Comparable<SocketTime> {
    private static final SocketTime ZERO = new SocketTime(0);
    private static final SocketTime INFINITE_FUTURE = new SocketTime(Long.MAX_VALUE);

    /**
     * Validates the timestamp.
     *
     * @throws IllegalArgumentException if {@code nanos} is negative
     */
    public SocketTime {
        if (nanos < 0) {
            throw new IllegalArgumentException("nanos must not be negative: " + nanos);
        }
    }

    /**
     * Returns the moment the socket was created (t=0).
     *
     * @return the socket epoch
     */
    public static SocketTime zero() {
        return ZERO;
    }

    /**
     * Returns a timestamp infinitely far in the future, which no timer can ever reach.
     *
     * @return the largest representable timestamp
     */
    public static SocketTime infiniteFuture() {
        return INFINITE_FUTURE;
    }

    /**
     * Returns the timestamp at the given elapsed time since the socket was created.
     *
     * @param sinceSocketCreation the time elapsed since the socket was created; must not be
     *                            negative. Durations too large to be represented saturate at
     *                            {@link #infiniteFuture()}
     * @return the corresponding timestamp on the socket's timeline
     * @throws NullPointerException     if {@code sinceSocketCreation} is {@code null}
     * @throws IllegalArgumentException if {@code sinceSocketCreation} is negative
     */
    public static SocketTime of(Duration sinceSocketCreation) {
        Objects.requireNonNull(sinceSocketCreation, "sinceSocketCreation");
        if (sinceSocketCreation.isNegative()) {
            throw new IllegalArgumentException("sinceSocketCreation must not be negative: " + sinceSocketCreation);
        }
        return new SocketTime(toNanosSaturated(sinceSocketCreation));
    }

    /**
     * Returns this timestamp moved forward by the given duration, saturating at
     * {@link #infiniteFuture()} (the result never wraps around).
     *
     * @param duration how far to move forward; must not be negative
     * @return the later timestamp
     * @throws NullPointerException     if {@code duration} is {@code null}
     * @throws IllegalArgumentException if {@code duration} is negative
     */
    public SocketTime plus(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must not be negative: " + duration);
        }
        var result = nanos + toNanosSaturated(duration);
        if (result < 0) { // Both addends are non-negative, so a negative sum means overflow
            return INFINITE_FUTURE;
        }
        return new SocketTime(result);
    }

    /**
     * Returns this timestamp moved backward by the given duration, saturating at {@link #zero()}
     * (matching Rust's {@code Duration::saturating_sub}).
     *
     * @param duration how far to move backward; must not be negative
     * @return the earlier timestamp
     * @throws NullPointerException     if {@code duration} is {@code null}
     * @throws IllegalArgumentException if {@code duration} is negative
     */
    public SocketTime minus(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must not be negative: " + duration);
        }
        return new SocketTime(Math.max(0L, nanos - toNanosSaturated(duration)));
    }

    /**
     * Returns the time elapsed between the given earlier timestamp and this one, saturating at
     * {@link Duration#ZERO} if {@code earlier} is actually later than this timestamp (matching
     * Rust's {@code Duration::saturating_sub}).
     *
     * @param earlier the timestamp to measure from
     * @return the elapsed time, never negative
     * @throws NullPointerException if {@code earlier} is {@code null}
     */
    public Duration since(SocketTime earlier) {
        Objects.requireNonNull(earlier, "earlier");
        return Duration.ofNanos(Math.max(0L, nanos - earlier.nanos));
    }

    /**
     * Compares this timestamp with another one by plain numeric comparison of the elapsed
     * nanoseconds. This timeline never wraps around, so this is deliberately NOT serial (RFC 1982)
     * arithmetic.
     *
     * @param other the timestamp to compare against
     * @return a negative integer, zero, or a positive integer as this timestamp is earlier than,
     *         equal to, or later than {@code other}
     */
    @Override
    public int compareTo(SocketTime other) {
        return Long.compare(nanos, other.nanos);
    }

    private static long toNanosSaturated(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }
}
