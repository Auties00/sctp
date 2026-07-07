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

package com.github.auties00.sctp;

import java.time.Duration;
import java.util.Objects;

/**
 * A telemetry snapshot of the association: the counters and gauges tracked by the socket, reported
 * once it is fully connected (until then the socket's {@code metrics()} accessor returns an empty
 * optional; every component of a reported record is populated).
 *
 * <p>Only values that evolve over the lifetime of the association are reported here. The facts
 * fixed at connection establishment (the negotiated stream counts, extensions and the detected
 * peer implementation) are exposed separately as {@link NegotiatedCapabilities}.
 *
 * @param sentPackets             number of packets sent
 * @param sentMessages            number of messages requested to be sent
 * @param retransmittedPackets    number of packets retransmitted. Since SCTP packets can contain
 *                                both retransmitted DATA chunks and DATA chunks that are
 *                                transmitted for the first time, this represents an upper bound
 *                                as it's incremented every time a packet contains a retransmitted
 *                                DATA chunk
 * @param retransmittedBytes      total number of bytes retransmitted. This includes the payload
 *                                and DATA/I-DATA headers, but not SCTP packet headers
 * @param congestionWindowBytes   the current congestion window (cwnd) in bytes, corresponding to
 *                                {@code spinfo_cwnd} defined in
 *                                <a href="https://datatracker.ietf.org/doc/html/rfc6458">RFC 6458</a>
 * @param smoothedRoundTripTime   smoothed round trip time, corresponding to {@code spinfo_srtt}
 *                                defined in
 *                                <a href="https://datatracker.ietf.org/doc/html/rfc6458">RFC 6458</a>;
 *                                never {@code null}
 * @param unacknowledgedDataCount number of data items in the retransmission queue that haven't
 *                                been acked/nacked yet and are in-flight. Corresponding to
 *                                {@code sstat_unackdata} defined in
 *                                <a href="https://datatracker.ietf.org/doc/html/rfc6458">RFC 6458</a>.
 *                                This may be an approximation when there are messages in the send
 *                                queue that haven't been fragmented/packetized yet
 * @param receivedPackets         number of packets received
 * @param receivedMessages        number of messages received
 * @param peerReceiverWindowBytes the peer's last announced receiver window size, corresponding to
 *                                {@code sstat_rwnd} defined in
 *                                <a href="https://datatracker.ietf.org/doc/html/rfc6458">RFC 6458</a>
 *                                (an unsigned 32-bit value)
 */
public record Metrics(
        long sentPackets,
        long sentMessages,
        long retransmittedPackets,
        long retransmittedBytes,
        int congestionWindowBytes,
        Duration smoothedRoundTripTime,
        int unacknowledgedDataCount,
        long receivedPackets,
        long receivedMessages,
        long peerReceiverWindowBytes) {
    /**
     * Validates the components.
     *
     * @throws NullPointerException if {@code smoothedRoundTripTime} is {@code null}
     */
    public Metrics {
        Objects.requireNonNull(smoothedRoundTripTime, "smoothedRoundTripTime");
    }
}
