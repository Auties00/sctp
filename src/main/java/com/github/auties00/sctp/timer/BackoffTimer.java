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

package com.github.auties00.sctp.timer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * A very simple timer implementation.
 *
 * <p>Timers are started and can be stopped or restarted. When a timer expires, it is automatically
 * restarted, as long as the number of restarts is below the configurable {@code maxRestarts}
 * parameter. The {@link #isRunning()} property can be queried to know if it's still running after
 * having expired.
 *
 * <p>When a timer is restarted, it will use a configurable {@link BackoffAlgorithm} to possibly
 * adjust the duration of the next expiry.
 */
public final class BackoffTimer {
    /**
     * An unreasonably long time, for SCTP purposes. Mainly used as upper bound.
     */
    public static final Duration MAX_DURATION = Duration.ofSeconds(24 * 3600);

    /**
     * Maximum number of timer restarts, when not set.
     */
    public static final long MAX_RESTARTS = 0xFFFFFFFFL;

    // The upper limit for the exponential backoff, to avoid overflow.
    private static final long MAX_BACKOFF_COUNT = 10;

    private Duration baseDuration;
    private long expirationCount; // u32 range: [0, MAX_RESTARTS]
    private final BackoffAlgorithm backoffAlgorithm;
    private final long maxRestarts; // u32 range: [0, MAX_RESTARTS]
    private final Duration maxBackoffDuration;
    private SocketTime nextExpiry; // null = not running

    /**
     * Creates a new timer with the provided base duration and other properties.
     *
     * @param duration           the timer's base duration; {@link Duration#ZERO} means the timer
     *                           never expires
     * @param backoffAlgorithm   the algorithm used to compute the duration of the next expiry
     *                           when the timer restarts after having expired
     * @param maxRestarts        the maximum number of automatic restarts after expiring; an empty
     *                           value means {@link #MAX_RESTARTS} (practically unlimited). The
     *                           value is interpreted as an unsigned 32-bit integer
     * @param maxBackoffDuration the upper bound for the backed-off duration; an empty value, or
     *                           any value larger than {@link #MAX_DURATION}, is clamped to
     *                           {@link #MAX_DURATION}
     */
    public BackoffTimer(Duration duration,
                 BackoffAlgorithm backoffAlgorithm,
                 OptionalInt maxRestarts,
                 Optional<Duration> maxBackoffDuration) {
        this.baseDuration = duration;
        this.backoffAlgorithm = backoffAlgorithm;
        this.expirationCount = 0;
        this.maxRestarts = maxRestarts.isPresent()
                ? Integer.toUnsignedLong(maxRestarts.getAsInt())
                : MAX_RESTARTS;
        var boundedBackoff = maxBackoffDuration.orElse(MAX_DURATION);
        this.maxBackoffDuration = boundedBackoff.compareTo(MAX_DURATION) < 0 ? boundedBackoff : MAX_DURATION;
        this.nextExpiry = null;
    }

    /**
     * Returns the relative backoff duration from previous iteration.
     */
    private Duration backoffDuration() {
        var duration = switch (backoffAlgorithm) {
            case FIXED -> baseDuration;
            case EXPONENTIAL -> {
                var backoffCount = Math.min(Math.max(expirationCount - 1, 0), MAX_BACKOFF_COUNT);
                yield saturatingMultiply(baseDuration, 1L << backoffCount);
            }
        };
        return duration.compareTo(maxBackoffDuration) < 0 ? duration : maxBackoffDuration;
    }

    /**
     * Multiplies a duration, saturating at the largest representable duration instead of
     * throwing. Any saturated value is
     * immediately clamped to {@code maxBackoffDuration} (at most {@link #MAX_DURATION}) by the
     * caller, so the exact saturation bound is irrelevant.
     */
    private static Duration saturatingMultiply(Duration duration, long factor) {
        try {
            return duration.multipliedBy(factor);
        } catch (ArithmeticException overflow) {
            return ChronoUnit.FOREVER.getDuration();
        }
    }

    private SocketTime computeExpiry(SocketTime fromTime) {
        if (baseDuration.isZero()) {
            return null; // a timer with a zero base duration never expires
        }
        return fromTime.plus(backoffDuration());
    }

    /**
     * Returns true if a timer has expired. This method is not idempotent: calling it changes its
     * state.
     *
     * <p>If expired, it will calculate the next expiration time and update the timer. If the
     * timer has reached its max restart limit (if any), it will be stopped, otherwise, it will
     * keep running.
     *
     * @param now the current time on the socket's timeline
     * @return true if the timer expired
     */
    public boolean expire(SocketTime now) {
        var currentExpiry = nextExpiry;
        if (currentExpiry == null) {
            return false;
        }

        if (currentExpiry.compareTo(now) > 0) {
            return false;
        }

        var restartsRemaining = expirationCount < maxRestarts;
        expirationCount = Math.min(expirationCount + 1, MAX_RESTARTS); // saturates at MAX_RESTARTS

        nextExpiry = restartsRemaining ? computeExpiry(currentExpiry) : null;

        return true;
    }

    /**
     * Returns the time at which the timer will next expire.
     *
     * @return the next expiration time, or {@code null} if the timer is not running
     */
    public SocketTime nextExpiry() {
        return nextExpiry;
    }

    /**
     * Returns whether the timer is running, i.e. whether it has a scheduled expiration time.
     *
     * @return true if the timer is running
     */
    public boolean isRunning() {
        return nextExpiry != null;
    }

    /**
     * Stops the timer, if it is running.
     */
    public void stop() {
        nextExpiry = null;
    }

    /**
     * Starts a timer. If it's already started, it will be restarted to its original expiration
     * delay and its expiration count will be reset.
     *
     * @param now the current time on the socket's timeline
     */
    public void start(SocketTime now) {
        expirationCount = 0;
        nextExpiry = computeExpiry(now);
    }

    /**
     * Updates the timer's base duration. This doesn't change the timer's current expiration time
     * in case it's running.
     *
     * @param duration the new base duration
     */
    public void setDuration(Duration duration) {
        baseDuration = duration;
    }

    /**
     * Returns the timer's base duration, which may be shorter than the timer's actual expiration
     * time in case it's running, due to the backoff algorithm.
     *
     * @return the base duration
     */
    public Duration duration() {
        return baseDuration;
    }
}
