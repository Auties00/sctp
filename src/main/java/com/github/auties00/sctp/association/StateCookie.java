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
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.Wire;

/**
 * The state cookie, carried in the INIT ACK's State Cookie parameter and echoed back in the
 * COOKIE ECHO chunk
 * (<a href="https://datatracker.ietf.org/doc/html/rfc9260#section-5.1.3">RFC 9260, section
 * 5.1.3</a>).
 *
 * <p>Serialized as a fixed 44-byte plaintext blob, prefixed by the 8-byte magic signature that
 * identifies the minting implementation, the dcSCTP family convention that peer implementation
 * detection heuristics read. The signature is the
 * {@link SctpImplementation#cookieSignature()} of the configured
 * {@link SctpOptions#implementation()}: this library's own {@code "jvSCTP10"} by default, or any
 * other nonzero signature to masquerade as another identity. As in the upstream implementation,
 * the cookie is neither signed (no HMAC) nor time-limited (no expiry); security rests on the
 * verification and tie tags. Do not "fix" this.
 *
 * @param peerTag        the peer's verification tag, as raw u32 bits
 * @param myTag          this socket's verification tag, as raw u32 bits
 * @param peerInitialTsn the peer's initial TSN
 * @param myInitialTsn   this socket's initial TSN
 * @param aRwnd          the peer's announced receiver window, in bytes, as raw u32 bits
 * @param tieTag         the tie tag used to detect association restarts, as raw u64 bits
 * @param capabilities   the negotiated capabilities of the association
 */
record StateCookie(
        int peerTag,
        int myTag,
        TransmissionSequenceNumber peerInitialTsn,
        TransmissionSequenceNumber myInitialTsn,
        int aRwnd,
        long tieTag,
        Capabilities capabilities) {
    static final int COOKIE_SIZE = 44;

    /**
     * Deserializes a state cookie from its 44-byte serialized representation.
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
     * @throws ParseException if the data has the wrong size or the magic signature does not
     *                        match the configured implementation's signature
     */
    static StateCookie fromBytes(byte[] data, SctpImplementation implementation) throws ParseException {
        if (data.length != COOKIE_SIZE) {
            throw new ParseException("Invalid state cookie size");
        }

        if (Wire.readU64(data, 0) != implementation.cookieSignature()) {
            throw new ParseException("Invalid state cookie magic");
        }

        return new StateCookie(
                Wire.readU32(data, 8),
                Wire.readU32(data, 12),
                new TransmissionSequenceNumber(Wire.readU32(data, 16)),
                new TransmissionSequenceNumber(Wire.readU32(data, 20)),
                Wire.readU32(data, 24),
                Wire.readU64(data, 28),
                new Capabilities(
                        data[36] != 0,
                        data[37] != 0,
                        data[38] != 0,
                        data[39] != 0,
                        Wire.readU16(data, 40),
                        Wire.readU16(data, 42)));
    }

    /**
     * Serializes this cookie to its 44-byte representation, all multi-byte fields big-endian and
     * booleans as single bytes, prefixed by the magic signature of the given implementation.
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
        data[36] = (byte) (capabilities.partialReliability() ? 1 : 0);
        data[37] = (byte) (capabilities.messageInterleaving() ? 1 : 0);
        data[38] = (byte) (capabilities.reconfig() ? 1 : 0);
        data[39] = (byte) (capabilities.zeroChecksum() ? 1 : 0);
        Wire.writeU16(data, 40, capabilities.negotiatedMaximumIncomingStreams());
        Wire.writeU16(data, 42, capabilities.negotiatedMaximumOutgoingStreams());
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
