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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.association.SctpOptions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

class RetransmissionTimeoutCalculatorTest {
    private static final Duration INITIAL_RTO = Duration.ofMillis(200);
    private static final Duration MAX_RTT = Duration.ofMillis(8_000);
    private static final Duration MAX_RTO = Duration.ofMillis(800);
    private static final Duration MIN_RTO = Duration.ofMillis(120);

    private static SctpOptions makeOptions() {
        return SctpOptions.builder()
                .rttMax(MAX_RTT)
                .rtoInitial(INITIAL_RTO)
                .rtoMax(MAX_RTO)
                .rtoMin(MIN_RTO)
                .minRttVariance(Duration.ofMillis(220))
                .build();
    }

    @Test
    void hasValidInitialRto() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());
        assertEquals(INITIAL_RTO, rto.rto());
    }

    @Test
    void reusesTheSrttUntilAMeasurementChangesIt() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());
        rto.observeRto(Duration.ofMillis(124));
        var srtt = rto.srtt();
        assertSame(srtt, rto.srtt());
        rto.observeRto(Duration.ofMillis(300));
        assertNotSame(srtt, rto.srtt());
        assertEquals(rto.srtt(), rto.srtt());
    }

    @Test
    void reusesAClampedRto() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());
        rto.observeRto(Duration.ofMillis(1));
        var clamped = rto.rto();
        for (var i = 0; i < 100; i++) {
            rto.observeRto(Duration.ofMillis(1));
            assertSame(clamped, rto.rto());
        }
        rto.observeRto(Duration.ofMillis(700));
        assertNotSame(clamped, rto.rto());
    }

    @Test
    void hasValidInitialSrtt() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());
        assertEquals(INITIAL_RTO, rto.srtt());
    }

    @Test
    @Disabled("Not converted - there are no negative durations in Rust.")
    void negativeValuesDoNotAffectRto() {
    }

    @Test
    void tooLargeValuesDoNotAffectRto() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());
        // Initial too large value.
        rto.observeRto(MAX_RTT.plus(Duration.ofMillis(100)));
        assertEquals(INITIAL_RTO, rto.rto());

        rto.observeRto(Duration.ofMillis(124));
        assertEquals(372, rto.rto().toMillis());

        // Subsequent too large value,
        rto.observeRto(MAX_RTT.plus(Duration.ofMillis(100)));
        assertEquals(372, rto.rto().toMillis());
    }

    @Test
    void willNeverGoBelowMinimumRto() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());

        for (var i = 0; i < 1000; i++) {
            rto.observeRto(Duration.ofMillis(1));
        }
        assertEquals(MIN_RTO, rto.rto());
    }

    @Test
    void willNeverGoAboveMaximumRto() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());

        for (var i = 0; i < 1000; i++) {
            rto.observeRto(MAX_RTT.minus(Duration.ofMillis(100)));
        }
        assertEquals(MAX_RTO, rto.rto());
    }

    @Test
    void calculatesRtoForStableRtt() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());

        rto.observeRto(Duration.ofMillis(124));
        assertEquals(372, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(128));
        assertEquals(314, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(123));
        assertEquals(268, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(125));
        assertEquals(234, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(127));
        assertEquals(234, rto.rto().toMillis());
    }

    @Test
    void calculatesRtoForUnstableRtt() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());

        rto.observeRto(Duration.ofMillis(124));
        assertEquals(372, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(402));
        assertEquals(622, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(728));
        assertEquals(800, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(89));
        assertEquals(800, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(126));
        assertEquals(800, rto.rto().toMillis());
    }

    @Test
    void willStabilizeAfterAWhile() {
        var rto = new RetransmissionTimeoutCalculator(makeOptions());

        rto.observeRto(Duration.ofMillis(124));
        rto.observeRto(Duration.ofMillis(402));
        rto.observeRto(Duration.ofMillis(728));
        rto.observeRto(Duration.ofMillis(89));
        rto.observeRto(Duration.ofMillis(126));
        assertEquals(800, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(124));
        assertEquals(800, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(122));
        assertEquals(709, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(123));
        assertEquals(630, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(124));
        assertEquals(561, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(122));
        assertEquals(504, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(124));
        assertEquals(453, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(124));
        assertEquals(409, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(124));
        assertEquals(372, rto.rto().toMillis());
        rto.observeRto(Duration.ofMillis(124));
        assertEquals(339, rto.rto().toMillis());
    }

    @Test
    void willAlwaysStayAboveRtt() {
        // In simulations, it's quite common to have a very stable RTT, and having an RTO at the
        // same value will cause issues as expiry timers will be scheduled to be expire exactly when
        // a packet is supposed to arrive. The RTO must be larger than the RTT. In non-simulated
        // environments, this is a non-issue as any jitter will increase the RTO.
        var rto = new RetransmissionTimeoutCalculator(makeOptions());

        for (var i = 0; i < 1000; i++) {
            rto.observeRto(Duration.ofMillis(124));
        }

        assertEquals(234, rto.rto().toMillis());
    }

    @Test
    void canSpecifySmallerMinimumRttVariance() {
        var options = makeOptions().toBuilder()
                .minRttVariance(Duration.ofMillis(100))
                .build();
        var rto = new RetransmissionTimeoutCalculator(options);

        for (var i = 0; i < 1000; i++) {
            rto.observeRto(Duration.ofMillis(124));
        }

        assertEquals(174, rto.rto().toMillis());
    }

    @Test
    void canSpecifyLargerMinimumRttVariance() {
        var options = makeOptions().toBuilder()
                .minRttVariance(Duration.ofMillis(320))
                .build();
        var rto = new RetransmissionTimeoutCalculator(options);

        for (var i = 0; i < 1000; i++) {
            rto.observeRto(Duration.ofMillis(124));
        }

        assertEquals(284, rto.rto().toMillis());
    }
}
