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

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.packet.chunk.HeartbeatAckChunk;
import com.github.auties00.sctp.packet.parameter.HeartbeatInfoParameter;
import com.github.auties00.sctp.packet.chunk.HeartbeatRequestChunk;

import java.util.List;

/**
 * The heartbeat handling of the SCTP association: responding to received HEARTBEAT chunks,
 * validating received HEARTBEAT ACK chunks against the heartbeat counter, and driving the
 * heartbeat interval and heartbeat timeout timers.
 *
 * <p>The handler is constructed once per socket with the shared {@link Association}, on which all
 * mutable state (the {@link Association.Heartbeat} group) lives; only {@code now} remains an
 * explicit parameter.
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-8.3">RFC 9260, section
 * 8.3</a>.
 */
final class HeartbeatHandler {
    private final Association association;

    /**
     * Creates the heartbeat handler of an association.
     *
     * @param association the shared association core
     */
    HeartbeatHandler(Association association) {
        this.association = association;
    }

    /**
     * Handles a received HEARTBEAT chunk, immediately
     * responding with a HEARTBEAT ACK chunk echoing the received parameters, if there is an
     * association.
     *
     * <p>A HEARTBEAT that does not carry exactly one Heartbeat Information parameter is a
     * protocol violation and is not answered (<a
     * href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.5">RFC 9260, section
     * 3.3.5</a>). Only the first HEARTBEAT of a packet is answered, and none whose echo would not
     * fit one packet: the answers must not cost the peer's packet more packets or bytes than it
     * carried.
     *
     * @param chunk the received HEARTBEAT chunk
     */
    void handleHeartbeatReq(HeartbeatRequestChunk chunk) {
        var heartbeatInfos = 0;
        for (var parameter : chunk.parameters()) {
            if (parameter instanceof HeartbeatInfoParameter) {
                heartbeatInfos++;
            }
        }
        if (heartbeatInfos != 1) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PROTOCOL_VIOLATION,
                    "HEARTBEAT chunk must carry exactly one Heartbeat Information parameter, it carries "
                            + heartbeatInfos));
            return;
        }
        // From <https://datatracker.ietf.org/doc/html/rfc9260#section-8.3-9>:
        //
        //   The receiver of the HEARTBEAT chunk SHOULD immediately respond with a HEARTBEAT ACK
        //   chunk that contains the Heartbeat Information TLV, together with any other received
        //   TLVs, copied unchanged from the received HEARTBEAT chunk.
        var tcb = association.tcb();
        if (tcb == null) {
            return;
        }
        var ack = new HeartbeatAckChunk(chunk.parameters());
        var packet = tcb.newPacket();
        if (!packet.fits(ack)) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PROTOCOL_VIOLATION,
                    "HEARTBEAT chunk of " + chunk.serializedSize()
                            + " bytes cannot be echoed in one packet"));
            return;
        }
        if (association.claimReply(Association.Reply.HEARTBEAT_ACK)) {
            association.events.add(new SocketEvent.SendPacket(packet.add(ack).build()));
            association.counters.packetSent();
        }
    }

    /**
     * Handles a received HEARTBEAT ACK chunk: if the echoed heartbeat info matches the current
     * heartbeat counter, stops the heartbeat timeout timer and resets the transmission error
     * counter. An ACK echoing another counter changes nothing, so a peer cannot keep a dead path
     * alive by answering with any HEARTBEAT ACK. An ACK without a well-formed heartbeat info
     * parameter reports a parse error event.
     *
     * @param now   the current time on the socket's timeline
     * @param chunk the received HEARTBEAT ACK chunk
     */
    void handleHeartbeatAck(SocketTime now, HeartbeatAckChunk chunk) {
        HeartbeatInfoParameter heartbeatInfo = null; // only the first info parameter is considered
        for (var parameter : chunk.parameters()) {
            if (parameter instanceof HeartbeatInfoParameter p) {
                heartbeatInfo = p;
                break;
            }
        }
        if (heartbeatInfo != null && heartbeatInfo.info().length == 4) {
            var counter = Wire.readU32(heartbeatInfo.info(), 0);
            if (counter == association.heartbeat.counter) {
                association.heartbeat.timeout.stop();
                var _ = now.since(association.heartbeat.sentTime); // RTT computed but deliberately discarded, as upstream does
                // From <https://datatracker.ietf.org/doc/html/rfc9260#section-8.1>:
                //
                //   When a HEARTBEAT ACK chunk is received from the peer endpoint, the counter
                //   SHOULD also be reset.
                association.transmissionErrorCounter.reset();
            }
        } else {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PARSE_FAILED,
                    "Failed to parse HEARTBEAT-ACK; Invalid info parameter"));
        }
    }

    /**
     * Handles the heartbeat timers. When the
     * heartbeat interval timer expires and there is an association, a HEARTBEAT chunk carrying the
     * incremented heartbeat counter is sent and the heartbeat timeout timer is started; when the
     * heartbeat timeout timer expires, the transmission error counter is incremented.
     *
     * @param now the current time on the socket's timeline
     * @return true if any timer expired
     */
    boolean handleHeartbeatTimeouts(SocketTime now) {
        var heartbeat = association.heartbeat;
        var intervalExpired = heartbeat.interval.expire(now);
        if (intervalExpired) {
            var tcb = association.tcb();
            if (tcb != null) {
                heartbeat.timeout.setDuration(association.options.rtoInitial());
                heartbeat.timeout.start(now);
                heartbeat.counter = heartbeat.counter + 1; // wraps on overflow by design
                heartbeat.sentTime = now;
                var info = new byte[4];
                Wire.writeU32(info, 0, heartbeat.counter);
                association.events.add(new SocketEvent.SendPacket(
                        tcb.newPacket()
                                .add(new HeartbeatRequestChunk(
                                        List.of(new HeartbeatInfoParameter(info))))
                                .build()));
                association.counters.packetSent();
            }
        }

        var timeoutExpired = heartbeat.timeout.expire(now);
        if (timeoutExpired) {
            // Note that the timeout timer is not restarted. It will be started again when the
            // interval timer expires.
            assert !heartbeat.timeout.isRunning();
            association.transmissionErrorCounter.increment();
        }

        return intervalExpired || timeoutExpired;
    }
}
