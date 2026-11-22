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

import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.transmit.Durations;
import com.github.auties00.sctp.jfr.RttMeasuredEvent;

import java.time.Duration;

/**
 * Manages the retransmission timeout (RTO) of the socket by observing measured round-trip times
 * (RTT) and computing the smoothed RTT and RTT variance as described in
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.1">RFC 9260, section 6.3.1</a>.
 *
 * <p>All calculations are performed in {@code double} seconds; conversions to and from
 * {@link Duration} go through {@link Durations} to keep bit-for-bit parity with the reference
 * implementation.
 */
public final class RetransmissionTimeoutCalculator {
    private static final double RTO_ALPHA = 0.125;
    private static final double RTO_BETA = 0.25;

    /**
     * A factor that {@link #minRttVariance} will be divided by (before later multiplied with K,
     * which is 4 according to RFC 6298).
     *
     * <p>When this value was introduced, it was unintentionally divided by 8 since that code
     * worked with scaled numbers (to avoid floating point math). That behavior is kept as
     * downstream users have measured good values for their use-cases.
     */
    private static final double HEURISTIC_VARIANCE_ADJUSTMENT = 8.0;

    private final double minRto;
    private final double maxRto;
    private final Duration maxRtt;
    private final double minRttVariance;
    private boolean firstMeasurement;
    private double srtt;
    private double rttVar;
    private Duration rto;

    /**
     * The seconds {@link #rto} was last computed from, or NaN until a measurement sets it.
     */
    private double rtoSeconds;

    /**
     * {@link #srtt} as a {@link Duration}, or {@code null} until {@link #srtt()} asks for it
     * after a measurement changed it, so a measurement allocates nothing for it.
     */
    private Duration srttDuration;

    /**
     * Creates a new RTO estimator, initialized from the RTO-related options.
     *
     * @param options the socket options
     */
    public RetransmissionTimeoutCalculator(SctpOptions options) {
        this.minRto = Durations.toSecondsDouble(options.rtoMin());
        this.maxRto = Durations.toSecondsDouble(options.rtoMax());
        this.maxRtt = options.rttMax();
        this.minRttVariance = Durations.toSecondsDouble(options.minRttVariance())
                / HEURISTIC_VARIANCE_ADJUSTMENT;
        this.firstMeasurement = true;
        this.srtt = Durations.toSecondsDouble(options.rtoInitial());
        this.rttVar = 0.0;
        this.rto = options.rtoInitial();
        this.rtoSeconds = Double.NaN;
    }

    /**
     * Returns the current retransmission timeout.
     *
     * @return the current RTO
     */
    public Duration rto() {
        return rto;
    }

    /**
     * Returns the current smoothed round-trip time.
     *
     * @return the current smoothed RTT
     */
    public Duration srtt() {
        var current = srttDuration;
        if (current == null) {
            current = Durations.ofSecondsDouble(srtt);
            srttDuration = current;
        }
        return current;
    }

    /**
     * Observes a measured round-trip time and recalculates the RTO.
     *
     * @param measuredRtt the measured RTT
     */
    public void observeRto(Duration measuredRtt) {
        // Unrealistic values will be skipped. If a wrongly measured (or otherwise corrupt) value
        // was processed, it could change the state in a way that would take a very long time to
        // recover.
        if (measuredRtt.compareTo(maxRtt) > 0) {
            return;
        }
        var rtt = Durations.toSecondsDouble(measuredRtt);

        // See <https://datatracker.ietf.org/doc/html/rfc9260#section-6.3.1>.
        if (firstMeasurement) {
            srtt = rtt;
            rttVar = rtt / 2.0;
            firstMeasurement = false;
        } else {
            rttVar = (1.0 - RTO_BETA) * rttVar + RTO_BETA * Math.abs(srtt - rtt);
            srtt = (1.0 - RTO_ALPHA) * srtt + RTO_ALPHA * rtt;
        }

        srttDuration = null;

        if (rttVar < minRttVariance) {
            rttVar = minRttVariance;
        }

        // Clamp RTO between min and max.
        var newRto = Math.clamp(srtt + 4.0 * rttVar, minRto, maxRto);
        // An RTO clamped to its bounds, as on a short path, repeats sample after sample, so its
        // Duration is kept rather than rebuilt
        if (newRto != rtoSeconds) {
            this.rto = Durations.ofSecondsDouble(newRto);
            this.rtoSeconds = newRto;
        }

        if (RttMeasuredEvent.enabled()) {
            var event = new RttMeasuredEvent();
            event.rttNanos = measuredRtt.toNanos();
            event.srttNanos = srtt().toNanos();
            event.rtoNanos = rto.toNanos();
            if (event.shouldCommit()) {
                event.commit();
            }
        }
    }
}
