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

package com.github.auties00.sctp.timer;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BackoffTimerTest {
    private static final SocketTime START_TIME = SocketTime.zero();

    @Test
    void newTimerIsNotRunning() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());
        assertEquals(Duration.ofMillis(1000), t.duration());
        assertFalse(t.isRunning());
        assertNull(t.nextExpiry());
    }

    @Test
    void stoppedTimerDoesNotExpire() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());
        assertEquals(Duration.ofMillis(1000), t.duration());
        var now = START_TIME;
        t.start(now);
        t.stop();
        assertFalse(t.expire(now.plus(Duration.ofMillis(1000))));
    }

    @Test
    void timerExpiresAfterDuration() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());

        var now = START_TIME;
        t.start(now);
        assertTrue(t.isRunning());
        assertFalse(t.expire(now.plus(Duration.ofMillis(999))));
        assertTrue(t.expire(now.plus(Duration.ofMillis(1000))));
        assertTrue(t.isRunning());
    }

    @Test
    void timerRestartsAfterExpired() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());

        var now = START_TIME;
        t.start(now);
        assertTrue(t.isRunning());
        assertTrue(t.expire(now.plus(Duration.ofMillis(1000))));
        assertEquals(now.plus(Duration.ofMillis(2000)), t.nextExpiry());
        assertFalse(t.expire(now.plus(Duration.ofMillis(1001))));
        assertTrue(t.expire(now.plus(Duration.ofMillis(2000))));
        assertEquals(now.plus(Duration.ofMillis(3000)), t.nextExpiry());
        assertTrue(t.isRunning());
    }

    @Test
    void timerStopsWhenExhausted() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.of(0),
                /* maxBackoffDuration */ Optional.empty());

        var now = START_TIME;
        t.start(now);
        assertTrue(t.isRunning());
        assertTrue(t.expire(now.plus(Duration.ofMillis(1000))));
        assertFalse(t.isRunning());
        assertNull(t.nextExpiry());
    }

    @Test
    void canBeRestartedLimitedNumberTimes() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.of(2),
                /* maxBackoffDuration */ Optional.empty());

        var now = START_TIME;
        t.start(now);
        assertTrue(t.isRunning());
        assertTrue(t.expire(now.plus(Duration.ofMillis(1000))));
        assertTrue(t.expire(now.plus(Duration.ofMillis(2000))));
        assertTrue(t.expire(now.plus(Duration.ofMillis(3000))));
        assertFalse(t.isRunning());
    }

    @Test
    void timerRestartDoesNotDrift() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.FIXED,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());

        var now = START_TIME;
        t.start(now);
        assertTrue(t.isRunning());
        assertTrue(t.expire(now.plus(Duration.ofMillis(1050))));
        assertEquals(now.plus(Duration.ofMillis(2000)), t.nextExpiry());
    }

    @Test
    void canDoExponentialBackoff() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.EXPONENTIAL,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());

        var now = START_TIME;
        t.start(now);
        assertTrue(t.isRunning());
        assertTrue(t.expire(now.plus(Duration.ofMillis(1050))));
        assertEquals(now.plus(Duration.ofMillis(2000)), t.nextExpiry());
        assertTrue(t.expire(now.plus(Duration.ofMillis(2100))));
        assertEquals(now.plus(Duration.ofMillis(4000)), t.nextExpiry());
        assertTrue(t.expire(now.plus(Duration.ofMillis(4400))));
        assertEquals(now.plus(Duration.ofMillis(8000)), t.nextExpiry());
    }

    @Test
    void doesNotOverflowWhenExpiredManyTimes() {
        var t = new BackoffTimer(
                Duration.ofMillis(1000),
                BackoffAlgorithm.EXPONENTIAL,
                /* maxRestarts */ OptionalInt.empty(),
                /* maxBackoffDuration */ Optional.empty());

        // Exponential backoff would make the duration extremely long, with risk of overflow.
        // Validate that the test passes without issues.
        t.start(START_TIME);
        assertTrue(t.isRunning());
        for (var i = 0; i < 1000; i++) {
            var now = t.nextExpiry();
            assertNotNull(now); // Rust: t.next_expiry().unwrap()
            t.expire(now);
        }
    }
}
