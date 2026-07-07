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

package com.github.auties00.sctp;

import java.util.Objects;

/**
 * The capabilities negotiated with the peer during connection establishment.
 *
 * <p>These are facts about the association, fixed once the handshake completes: they never change
 * for the lifetime of the association and applications typically branch on them (for example to
 * decide how many streams to open, or whether interleaved sends are worthwhile). They are not
 * telemetry: the evolving counters and gauges live in {@link Metrics}.
 *
 * <p>Reported by {@link SctpSocket#capabilities()} and {@link SctpChannel#capabilities()} once the
 * association is established; until then those accessors return an empty optional. Every component
 * of a reported record is populated.
 *
 * @param maximumIncomingStreams the negotiated maximum number of incoming streams (an unsigned
 *                               16-bit value): the local announced maximum, bounded by what the
 *                               peer signalled during connection establishment
 * @param maximumOutgoingStreams similar to {@code maximumIncomingStreams}, but for outgoing
 *                               streams
 * @param messageInterleaving    indicates if RFC 8260 User Message Interleaving has been
 *                               negotiated by both peers
 * @param zeroChecksum           indicates if RFC 9653 zero checksum has been negotiated by both
 *                               peers
 * @param peerImplementation     the detected SCTP implementation of the peer. As this is not
 *                               explicitly signalled during the connection establishment,
 *                               heuristics is used to analyze e.g. the state cookie in the
 *                               INIT-ACK chunk; never {@code null}
 */
public record NegotiatedCapabilities(
        int maximumIncomingStreams,
        int maximumOutgoingStreams,
        boolean messageInterleaving,
        boolean zeroChecksum,
        SctpImplementation peerImplementation) {
    /**
     * Validates the components.
     *
     * @throws NullPointerException if {@code peerImplementation} is {@code null}
     */
    public NegotiatedCapabilities {
        Objects.requireNonNull(peerImplementation, "peerImplementation");
    }
}
