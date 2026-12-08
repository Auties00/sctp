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
import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StateCookieTest {
    private static StateCookie sampleCookie() {
        return new StateCookie(
                123,
                321,
                new TransmissionSequenceNumber(456),
                new TransmissionSequenceNumber(654),
                789,
                1020304050L,
                new PeerCapabilities(
                        true,
                        false,
                        true,
                        ZeroChecksumMethod.LOWER_LAYER_DTLS,
                        123,
                        234));
    }

    @Test
    void serializeDeserialize() throws StateCookie.ParseException {
        // A socket only ever parses cookies it minted itself (the peer echoes them verbatim),
        // so the round trip must hold for every mintable identity, with the same configured
        // implementation on both sides. Since minting became signature-based, that includes
        // USRSCTP (previously not mintable) and custom identities.
        for (var implementation : new SctpImplementation[]{
                SctpImplementation.DCSCTP_JAVA,
                SctpImplementation.DCSCTP_RUST,
                SctpImplementation.DCSCTP_CPP,
                SctpImplementation.USRSCTP,
                SctpImplementation.of("test", "tsSCTP10")}) {
            var serialized = sampleCookie().serialize(implementation);
            assertEquals(StateCookie.COOKIE_SIZE, serialized.length);
            var deserialized = StateCookie.fromBytes(serialized, implementation);
            assertEquals(123, deserialized.peerTag());
            assertEquals(321, deserialized.myTag());
            assertEquals(new TransmissionSequenceNumber(456), deserialized.peerInitialTsn());
            assertEquals(new TransmissionSequenceNumber(654), deserialized.myInitialTsn());
            assertEquals(789, deserialized.aRwnd());
            assertEquals(1020304050L, deserialized.tieTag());
            assertTrue(deserialized.peerCapabilities().partialReliability());
            assertFalse(deserialized.peerCapabilities().messageInterleaving());
            assertTrue(deserialized.peerCapabilities().reconfig());
            assertEquals(ZeroChecksumMethod.LOWER_LAYER_DTLS, deserialized.peerCapabilities().zeroChecksumMethod());
            assertEquals(123, deserialized.peerCapabilities().nbrOutboundStreams());
            assertEquals(234, deserialized.peerCapabilities().nbrInboundStreams());
        }
    }

    @Test
    void serializesTheConfiguredMagic() {
        var java = sampleCookie().serialize(SctpImplementation.DCSCTP_JAVA);
        assertEquals("jvSCTP10", new String(java, 0, 8, StandardCharsets.US_ASCII));
        var rust = sampleCookie().serialize(SctpImplementation.DCSCTP_RUST);
        assertEquals("dcSCTPr0", new String(rust, 0, 8, StandardCharsets.US_ASCII));
        var cpp = sampleCookie().serialize(SctpImplementation.DCSCTP_CPP);
        assertEquals("dcSCTP00", new String(cpp, 0, 8, StandardCharsets.US_ASCII));
        var usrsctp = sampleCookie().serialize(SctpImplementation.USRSCTP);
        assertEquals("KAME-BSD", new String(usrsctp, 0, 8, StandardCharsets.US_ASCII));
        var custom = sampleCookie().serialize(SctpImplementation.of("test", "tsSCTP10"));
        assertEquals("tsSCTP10", new String(custom, 0, 8, StandardCharsets.US_ASCII));
    }

    @Test
    void rejectsCookiesMintedWithAnotherMagic() {
        // Even a known foreign magic must be rejected: a cookie not carrying the locally
        // configured signature cannot have been minted by this socket.
        var mintedAsRust = sampleCookie().serialize(SctpImplementation.DCSCTP_RUST);
        var exception = assertThrows(
                StateCookie.ParseException.class,
                () -> StateCookie.fromBytes(mintedAsRust, SctpImplementation.DCSCTP_JAVA));
        assertEquals("Invalid state cookie magic", exception.getMessage());
    }

    @Test
    void rejectsCookiesWithAZeroVerificationTag() {
        for (var offset : new int[]{8, 12}) {
            var serialized = sampleCookie().serialize(SctpImplementation.DCSCTP_JAVA);
            Arrays.fill(serialized, offset, offset + 4, (byte) 0);
            var exception = assertThrows(
                    StateCookie.ParseException.class,
                    () -> StateCookie.fromBytes(serialized, SctpImplementation.DCSCTP_JAVA));
            assertEquals("Invalid verification tag in state cookie", exception.getMessage());
        }
    }

    @Test
    void peerCapabilitiesAreNegotiatedAgainstTheLocalOptions() {
        var peer = new PeerCapabilities(true, true, true, ZeroChecksumMethod.LOWER_LAYER_DTLS, 65_535, 65_535);
        var options = SctpOptions.builder()
                .enablePartialReliability(false)
                .enableMessageInterleaving(false)
                .zeroChecksumMethod(ZeroChecksumMethod.NONE)
                .announcedMaximumIncomingStreams(10)
                .announcedMaximumOutgoingStreams(20)
                .build();

        var negotiated = peer.negotiate(options);

        assertFalse(negotiated.partialReliability());
        assertFalse(negotiated.messageInterleaving());
        assertTrue(negotiated.reconfig());
        assertFalse(negotiated.zeroChecksum());
        assertEquals(10, negotiated.negotiatedMaximumIncomingStreams());
        assertEquals(20, negotiated.negotiatedMaximumOutgoingStreams());
    }
}
