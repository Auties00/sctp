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

/**
 * State for DATA chunks (message fragments) in the queue, used in tests.
 */
enum ChunkState {
    /**
     * The chunk has been sent but not received yet (from the sender's point of view, as no SACK
     * has been received yet that reference this chunk).
     */
    IN_FLIGHT,

    /**
     * A SACK has been received which explicitly marked this chunk as missing: it's now NACKED
     * and may be retransmitted if NACKED enough times.
     */
    NACKED,

    /**
     * A chunk that will be retransmitted when possible.
     */
    TO_BE_RETRANSMITTED,

    /**
     * A SACK has been received which explicitly marked this chunk as received.
     */
    ACKED,

    /**
     * A chunk whose message has expired or has been retransmitted too many times (RFC 3758). It
     * will not be retransmitted anymore.
     */
    ABANDONED,
}
