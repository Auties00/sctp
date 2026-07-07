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

package com.github.auties00.sctp.association;

import java.util.OptionalInt;

/**
 * Counts the number of consecutive transmission errors (retransmission timer expiries and missed
 * heartbeats), aborting the association when a configurable limit is exceeded.
 *
 * <p>Note the exact semantics (preserved from upstream): {@link #increment()} only bumps the
 * counter while it is less than or equal to the limit, and {@link #isExhausted()} reports the
 * counter being strictly greater than the limit, so the counter can reach {@code limit + 1}, but
 * never more.
 */
final class TransmissionErrorCounter {
    private long errorCounter; // u32
    private final boolean hasLimit;
    private final long limit; // u32 range; only meaningful when hasLimit

    /**
     * Creates a new counter, starting at zero.
     *
     * @param limit the maximum number of errors after which the counter reports itself exhausted;
     *              an empty value means the counter never becomes exhausted. The value is
     *              interpreted as an unsigned 32-bit integer
     */
    TransmissionErrorCounter(OptionalInt limit) {
        this.errorCounter = 0;
        this.hasLimit = limit.isPresent();
        this.limit = this.hasLimit ? Integer.toUnsignedLong(limit.getAsInt()) : 0;
    }

    /**
     * Increments the error counter, if there is a limit and the counter has not yet passed it.
     * Without a limit, the counter stays at zero forever.
     */
    void increment() {
        if (hasLimit && errorCounter <= limit) {
            errorCounter += 1;
        }
    }

    /**
     * Resets the error counter to zero, e.g. when the peer has been confirmed to be alive.
     */
    void reset() {
        errorCounter = 0;
    }

    /**
     * Returns whether the error counter has exceeded its limit.
     *
     * @return true if there is a limit and the counter is strictly greater than it
     */
    boolean isExhausted() {
        return hasLimit && errorCounter > limit;
    }

    /**
     * Returns the current value of the error counter.
     *
     * @return the counter value, in unsigned 32-bit range
     */
    long value() {
        return errorCounter;
    }
}
