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
import jdk.jfr.Description;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;

/**
 * JFR event emitted when DATA chunks are retransmitted, either by the fast-retransmit algorithm
 * or after a T3-RTX retransmission timeout.
 *
 * <p>Emitters must guard with {@link #enabled()} and construct the event object only when it
 * returns true, so that the disabled cost is a single static check and no allocation.
 */
@Name("sctp.Retransmit")
@Label("SCTP Retransmission")
@Description("DATA chunks were retransmitted, by fast retransmit or after a T3-RTX timeout")
@Category("SCTP")
public final class RetransmitEvent extends Event {
    /**
     * A never-committed instance used only for the static {@link #enabled()} check: JFR keeps the
     * enabled state in per-class metadata, so any instance answers for the whole event type.
     */
    private static final RetransmitEvent PROBE = new RetransmitEvent();

    /**
     * True when the chunks were fast-retransmitted, false when they were retransmitted after a
     * T3-RTX retransmission timeout.
     */
    @Label("Fast Retransmit")
    public boolean fast;

    /**
     * The number of DATA chunks retransmitted.
     */
    @Label("Chunk Count")
    public int chunkCount;

    /**
     * Returns whether this event type is enabled by at least one running recording.
     *
     * @return true if the event should be constructed and committed
     */
    public static boolean enabled() {
        return PROBE.isEnabled();
    }
}
