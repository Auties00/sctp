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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.SctpImplementation;
import com.github.auties00.sctp.SocketState;
import org.junit.jupiter.api.Test;

import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for peer implementation detection from the INIT/INIT_ACK exchange. Ported from
 * {@code socket/socket_tests.rs}; unlike upstream, two sockets of this library detect each other
 * as {@link SctpImplementation#DCSCTP_JAVA} by default, this library's own identity, minted as the
 * {@code "jvSCTP10"} cookie prefix. The upstream {@code DCSCTP_RUST} expectations survive in the
 * masquerade tests, which pin the pre-{@code DCSCTP_JAVA} behavior behind
 * {@code implementation(DCSCTP_RUST)}.
 */
class PeerImplementationTest {
    @Test
    void canDetectDcsctpImplementation() {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        socketA.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(
                SctpImplementation.DCSCTP_JAVA,
                socketA.capabilities().orElseThrow().peerImplementation());
        assertEquals(
                SctpImplementation.UNKNOWN,
                socketZ.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void bothCanDetectDcsctpImplementation() {
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(
                SctpImplementation.DCSCTP_JAVA,
                socketA.capabilities().orElseThrow().peerImplementation());
        assertEquals(
                SctpImplementation.DCSCTP_JAVA,
                socketZ.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void masqueradingAsDcsctpRustIsDetectedAsDcsctpRust() {
        // Pins the pre-DCSCTP_JAVA behavior: a socket minting the Rust cookie signature is
        // detected exactly like an upstream Rust peer.
        var rust = defaultOptions().toBuilder()
                .implementation(SctpImplementation.DCSCTP_RUST)
                .build();
        var socketA = createSocket("A", rust);
        var socketZ = createSocket("Z", rust);
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(
                SctpImplementation.DCSCTP_RUST,
                socketA.capabilities().orElseThrow().peerImplementation());
        assertEquals(
                SctpImplementation.DCSCTP_RUST,
                socketZ.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void masqueradingAsDcsctpCppIsDetectedAsDcsctpCpp() {
        // The C++ magic is known to the ported detection too, and minting it must not break our
        // own cookie validation on the passive side.
        var cpp = defaultOptions().toBuilder()
                .implementation(SctpImplementation.DCSCTP_CPP)
                .build();
        var socketA = createSocket("A", cpp);
        var socketZ = createSocket("Z", cpp);
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(
                SctpImplementation.DCSCTP_CPP,
                socketA.capabilities().orElseThrow().peerImplementation());
        assertEquals(
                SctpImplementation.DCSCTP_CPP,
                socketZ.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void masqueradingAsUsrsctpIsDetectedAsUsrsctp() {
        // USRSCTP used to be rejected by the options because its "KAME-BSD" prefix heads a
        // different cookie layout upstream, but since SctpImplementation became signature-based
        // it is mintable like any other nonzero signature: the peer never parses our cookie (it
        // is opaque and echoed back verbatim), so the masquerade only affects how dcSCTP family
        // peers classify this socket.
        var usrsctp = defaultOptions().toBuilder()
                .implementation(SctpImplementation.USRSCTP)
                .build();
        var socketA = createSocket("A", usrsctp);
        var socketZ = createSocket("Z", defaultOptions());
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(
                SctpImplementation.USRSCTP,
                socketZ.capabilities().orElseThrow().peerImplementation());
        assertEquals(
                SctpImplementation.DCSCTP_JAVA,
                socketA.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void peersSharingACustomIdentityDetectEachOther() {
        // Detection recognizes the locally configured signature in addition to the built-in
        // ones, so two sockets declaring the same custom identity detect each other as exactly
        // that value.
        var custom = SctpImplementation.of("test", "tsSCTP10");
        var options = defaultOptions().toBuilder()
                .implementation(custom)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(custom, socketA.capabilities().orElseThrow().peerImplementation());
        assertEquals(custom, socketZ.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void defaultPeersDetectACustomIdentityAsUnknown() {
        // A socket that is not configured with the custom identity does not know its signature
        // and must report the custom peer as UNKNOWN.
        var custom = defaultOptions().toBuilder()
                .implementation(SctpImplementation.of("test", "tsSCTP10"))
                .build();
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", custom);
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        assertEquals(
                SctpImplementation.UNKNOWN,
                socketA.capabilities().orElseThrow().peerImplementation());
        assertEquals(
                SctpImplementation.DCSCTP_JAVA,
                socketZ.capabilities().orElseThrow().peerImplementation());
    }

    @Test
    void rejectsImplementationsWithoutMintableCookieSignature() {
        // Before SctpImplementation became signature-based, USRSCTP and OTHER were rejected
        // here too: USRSCTP is mintable now and OTHER no longer exists, so the rejection is
        // exactly the zero signature, which names no cookie prefix to mint.
        for (var unsupported : new SctpImplementation[]{
                SctpImplementation.UNKNOWN,
                SctpImplementation.of("zeroed", 0)}) {
            var exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> SctpOptions.builder().implementation(unsupported).build());
            assertTrue(exception.getMessage().contains(unsupported.name()),
                    "the rejection message must name the offending identity");
        }
    }
}
