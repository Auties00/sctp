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

import com.github.auties00.sctp.SctpImplementation;
import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

/**
 * The state cookie, carried in the INIT ACK's State Cookie parameter and echoed back in the
 * COOKIE ECHO chunk
 * (<a href="https://datatracker.ietf.org/doc/html/rfc9260#section-5.1.3">RFC 9260, section
 * 5.1.3</a>).
 *
 * <p>Serialized as a fixed 48-byte plaintext blob, prefixed by the 8-byte magic signature that
 * identifies the minting implementation, the dcSCTP family convention that peer implementation
 * detection heuristics read. The signature is the
 * {@link SctpImplementation#cookieSignature()} of the configured
 * {@link SctpOptions#implementation()}: this library's own {@code "jvSCTP10"} by default, or any
 * other nonzero signature to masquerade as another identity. As in the upstream implementation,
 * the cookie is neither signed (no HMAC) nor time-limited (no expiry); security rests on the
 * verification and tie tags. Do not "fix" this. To limit what a tampered cookie can change, it
 * carries the capabilities the peer announced rather than the negotiated ones, which are
 * negotiated again against the local options when the association is created, and a cookie
 * with a zero verification tag is refused.
 *
 * @param peerTag          the peer's verification tag, as raw u32 bits
 * @param myTag            this socket's verification tag, as raw u32 bits
 * @param peerInitialTsn   the peer's initial TSN
 * @param myInitialTsn     this socket's initial TSN
 * @param aRwnd            the peer's announced receiver window, in bytes, as raw u32 bits
 * @param tieTag           the tie tag used to detect association restarts, as raw u64 bits
 * @param peerCapabilities the capabilities the peer announced in its INIT chunk
 */
record StateCookie(
        int peerTag,
        int myTag,
        TransmissionSequenceNumber peerInitialTsn,
        TransmissionSequenceNumber myInitialTsn,
        int aRwnd,
        long tieTag,
        PeerCapabilities peerCapabilities) {
    static final int COOKIE_SIZE = 48;

    /**
     * Deserializes a state cookie from its 48-byte serialized representation.
     *
     * <p>The magic signature is matched exactly against the
     * {@link SctpImplementation#cookieSignature()} of the configured {@code implementation}.
     * This exactness is correct because state cookies are opaque to the peer and echoed back
     * verbatim: the only cookies this socket ever parses are the ones it
     * {@linkplain #serialize(SctpImplementation) minted} itself with that same configured
     * signature, so a cookie carrying any other signature (even another known one) was not
     * minted by this socket and must be rejected.
     *
     * @param data           the serialized cookie
     * @param implementation the implementation whose signature this socket mints
     * @return the deserialized cookie
     * @throws ParseException if the data has the wrong size, the magic signature does not
     *                        match the configured implementation's signature, or a
     *                        verification tag is zero
     */
    static StateCookie fromBytes(byte[] data, SctpImplementation implementation) throws ParseException {
        if (data.length != COOKIE_SIZE) {
            throw new ParseException("Invalid state cookie size");
        }

        if (Wire.readU64(data, 0) != implementation.cookieSignature()) {
            throw new ParseException("Invalid state cookie magic");
        }

        var peerTag = Wire.readU32(data, 8);
        var myTag = Wire.readU32(data, 12);
        if (peerTag == 0 || myTag == 0) {
            throw new ParseException("Invalid verification tag in state cookie");
        }

        return new StateCookie(
                peerTag,
                myTag,
                new TransmissionSequenceNumber(Wire.readU32(data, 16)),
                new TransmissionSequenceNumber(Wire.readU32(data, 20)),
                Wire.readU32(data, 24),
                Wire.readU64(data, 28),
                new PeerCapabilities(
                        data[36] != 0,
                        data[37] != 0,
                        data[38] != 0,
                        Wire.readU32(data, 40) == 1 ? ZeroChecksumMethod.LOWER_LAYER_DTLS : ZeroChecksumMethod.NONE,
                        Wire.readU16(data, 44),
                        Wire.readU16(data, 46)));
    }

    /**
     * Serializes this cookie to its 48-byte representation, all multi-byte fields big-endian,
     * booleans as single bytes and the zero checksum method as its RFC 9653 identifier, prefixed
     * by the magic signature of the given implementation.
     *
     * @param implementation the implementation whose signature the cookie carries; must be
     *                       mintable, that is, its
     *                       {@link SctpImplementation#cookieSignature()} must be nonzero (which
     *                       {@link SctpOptions} guarantees for its configured implementation)
     * @return the serialized cookie
     */
    byte[] serialize(SctpImplementation implementation) {
        var data = new byte[COOKIE_SIZE];
        Wire.writeU64(data, 0, implementation.cookieSignature());
        Wire.writeU32(data, 8, peerTag);
        Wire.writeU32(data, 12, myTag);
        Wire.writeU32(data, 16, peerInitialTsn.value());
        Wire.writeU32(data, 20, myInitialTsn.value());
        Wire.writeU32(data, 24, aRwnd);
        Wire.writeU64(data, 28, tieTag);
        data[36] = (byte) (peerCapabilities.partialReliability() ? 1 : 0);
        data[37] = (byte) (peerCapabilities.messageInterleaving() ? 1 : 0);
        data[38] = (byte) (peerCapabilities.reconfig() ? 1 : 0);
        // data[39] is padding.
        Wire.writeU32(data, 40, switch (peerCapabilities.zeroChecksumMethod()) {
            case NONE -> 0;
            case LOWER_LAYER_DTLS -> 1;
        });
        Wire.writeU16(data, 44, peerCapabilities.nbrOutboundStreams());
        Wire.writeU16(data, 46, peerCapabilities.nbrInboundStreams());
        return data;
    }

    /**
     * Signals that a received state cookie could not be deserialized. The exception message
     * reproduces the upstream error text exactly, as it is surfaced to the user in an
     * {@code Error} event with {@code ErrorKind.PARSE_FAILED}.
     */
    static final class ParseException extends Exception {
        /**
         * Creates a new exception with the given message.
         *
         * @param message the reason the cookie failed to parse
         */
        ParseException(String message) {
            super(message);
        }
    }
}
