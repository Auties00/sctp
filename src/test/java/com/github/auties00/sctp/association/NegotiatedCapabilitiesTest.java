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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.association;

import org.junit.jupiter.api.Test;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for the association facts fixed at connection establishment and reported as
 * {@link com.github.auties00.sctp.NegotiatedCapabilities}: message interleaving support detection
 * and negotiated stream counts (split out of {@link MetricsTest} when the negotiation facts moved
 * from the metrics snapshot to {@code capabilities()}). Ported from
 * {@code socket/socket_tests.rs}.
 */
class NegotiatedCapabilitiesTest {
    @Test
    void initialCapabilitiesAreUnset() {
        var socketA = createSocket("A");
        assertTrue(socketA.capabilities().isEmpty());
    }

    @Test
    void messageInterleavingCapabilityIsSet() {
        var combinations = new boolean[][]{{false, false}, {false, true}, {true, false}, {true, true}};
        for (var combination : combinations) {
            var aEnable = combination[0];
            var zEnable = combination[1];
            var aOptions = SctpOptions.builder().enableMessageInterleaving(aEnable).build();
            var zOptions = SctpOptions.builder().enableMessageInterleaving(zEnable).build();
            var socketA = createSocket("A", aOptions);
            var socketZ = createSocket("Z", zOptions);
            connectSockets(socketA, socketZ);

            assertEquals(
                    aEnable && zEnable,
                    socketA.capabilities().orElseThrow().messageInterleaving());
            assertEquals(
                    aEnable && zEnable,
                    socketZ.capabilities().orElseThrow().messageInterleaving());
        }
    }

    @Test
    void exposesTheNumberOfNegotiatedStreams() {
        var optionsA = defaultOptions().toBuilder()
                .announcedMaximumIncomingStreams(12)
                .announcedMaximumOutgoingStreams(45)
                .build();
        var optionsZ = defaultOptions().toBuilder()
                .announcedMaximumIncomingStreams(23)
                .announcedMaximumOutgoingStreams(34)
                .build();

        var socketA = createSocket("A", optionsA);
        var socketZ = createSocket("Z", optionsZ);
        connectSockets(socketA, socketZ);

        var capabilities = socketA.capabilities().orElseThrow();
        assertEquals(12, capabilities.maximumIncomingStreams());
        assertEquals(23, capabilities.maximumOutgoingStreams());

        capabilities = socketZ.capabilities().orElseThrow();
        assertEquals(23, capabilities.maximumIncomingStreams());
        assertEquals(12, capabilities.maximumOutgoingStreams());
    }
}
