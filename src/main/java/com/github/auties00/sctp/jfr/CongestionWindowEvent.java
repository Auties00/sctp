// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.jfr;

import jdk.jfr.Category;
import jdk.jfr.DataAmount;
import jdk.jfr.Description;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;

/**
 * JFR event emitted when the congestion control state changes: the congestion window or the
 * slow-start threshold is adjusted, on acknowledgement, packet loss or retransmission timeout.
 *
 * <p>Emitters must guard with {@link #enabled()} and construct the event object only when it
 * returns true, so that the disabled cost is a single static check and no allocation.
 */
@Name("sctp.CongestionWindow")
@Label("SCTP Congestion Window")
@Description("The congestion window or slow-start threshold was adjusted")
@Category("SCTP")
public final class CongestionWindowEvent extends Event {
    /**
     * A never-committed instance used only for the static {@link #enabled()} check: JFR keeps the
     * enabled state in per-class metadata, so any instance answers for the whole event type.
     */
    private static final CongestionWindowEvent PROBE = new CongestionWindowEvent();

    /**
     * The congestion window after the adjustment: the number of bytes that may be in-flight.
     */
    @Label("Congestion Window")
    @DataAmount
    public long cwnd;

    /**
     * The slow-start threshold after the adjustment, in bytes.
     */
    @Label("Slow-Start Threshold")
    @DataAmount
    public long ssthresh;

    /**
     * The congestion control phase after the adjustment: {@code SLOW_START} or
     * {@code CONGESTION_AVOIDANCE}.
     */
    @Label("Phase")
    public String phase;

    /**
     * Returns whether this event type is enabled by at least one running recording.
     *
     * @return true if the event should be constructed and committed
     */
    public static boolean enabled() {
        return PROBE.isEnabled();
    }
}
