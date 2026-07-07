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

package com.github.auties00.sctp.association;

/**
 * The current outgoing stream reset request operation of a {@link TransmissionControlBlock}.
 */
sealed interface ResetRequest {
    /**
     * There is no intention to reset outgoing streams.
     */
    record None() implements ResetRequest {
    }

    /**
     * There is a prepared, but not yet sent outgoing stream reset request.
     *
     * @param request the prepared request
     */
    record Prepared(PreparedResetRequest request) implements ResetRequest {
    }

    /**
     * Like {@link Prepared}, but it has been allocated a request sequence number and is
     * in-flight.
     *
     * @param request the in-flight request
     */
    record Inflight(InflightResetRequest request) implements ResetRequest {
    }

    /**
     * Like {@link Inflight}, but the receiver has responded "In Progress", so the request is
     * deferred and will be retried.
     *
     * @param request the deferred request
     */
    record Deferred(InflightResetRequest request) implements ResetRequest {
    }
}
