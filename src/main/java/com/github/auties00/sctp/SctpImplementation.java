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

import java.util.Objects;

/**
 * An SCTP implementation identity: a human readable name paired with the cookie signature that
 * identifies the implementation on the wire.
 *
 * <p>The cookie signature is the 8-byte prefix of the state cookie this library mints during
 * connection establishment, read as a big-endian {@code long} (for ASCII prefixes such as
 * {@code "jvSCTP10"}, the eight characters in order from the most significant byte to the least
 * significant one). The state cookie is opaque to the peer and echoed back verbatim, so the
 * signature has no wire interoperability impact: its only effect is how implementations of the
 * dcSCTP family, whose detection heuristics read the prefix, classify this socket in their
 * equivalent of {@link NegotiatedCapabilities#peerImplementation()}.
 *
 * <p>Instances appear in two roles:
 * <ul>
 *   <li>as a detection result, reported by
 *       {@link NegotiatedCapabilities#peerImplementation()}: the four constants with a nonzero
 *       signature, the locally configured identity when the peer declares the same one, or
 *       {@link #UNKNOWN} when the peer's cookie prefix matches nothing known;</li>
 *   <li>as the configured identity of a socket, set through the builders'
 *       {@code implementation} option: the socket then mints state cookies starting with the
 *       configured signature and is classified accordingly by dcSCTP family peers.</li>
 * </ul>
 *
 * <p>A signature of zero means the identity cannot be minted: it names no cookie prefix at all,
 * so the builders reject it. It exists only so {@link #UNKNOWN}, the detection sentinel, can be
 * expressed as a value of this type.
 *
 * <p>Beyond the constants, {@link #of(String, String)} and {@link #of(String, long)} create
 * custom identities. Two sockets of this library configured with the same custom identity detect
 * each other as exactly that value, while sockets with any other configuration (including the
 * default) report a custom peer as {@link #UNKNOWN}. By construction, the cookie prefix is the
 * self-declared identity of the minting socket, not proof of it.
 *
 * @param name            the human readable name of the implementation; never {@code null} or
 *                        blank
 * @param cookieSignature the 8-byte state cookie prefix identifying the implementation, as a
 *                        big-endian {@code long}, or zero if the identity cannot be minted
 */
public record SctpImplementation(String name, long cookieSignature) {
    /**
     * The detection sentinel: there is not enough information to determine any SCTP
     * implementation. Its signature is zero, so it cannot be configured as a socket's identity.
     */
    public static final SctpImplementation UNKNOWN = new SctpImplementation("unknown", 0);

    /**
     * This library, the Java implementation of dcSCTP.
     *
     * <p>Sockets built by this library identify themselves by starting their state cookie with
     * the ASCII signature {@code "jvSCTP10"}: {@code "jv"} for Java, {@code "SCTP"} for the
     * protocol and {@code "10"} for version 1.0. The signature follows the upstream dcSCTP family
     * convention of an 8-byte ASCII prefix ({@code "dcSCTPr0"} for the Rust implementation,
     * {@code "dcSCTP00"} for the C++ one) while remaining distinct from every upstream signature.
     *
     * <p>Peers of this library therefore detect each other as {@code DCSCTP_JAVA}, and any
     * dcSCTP family implementation whose detection heuristics learn the {@code "jvSCTP10"}
     * prefix can classify this library too. Current upstream Rust and C++ peers do not know the
     * prefix and report sockets of this library as {@link #UNKNOWN}. This is by design, as minting an
     * upstream signature would misreport who we are (but see the builders'
     * {@code implementation} option to deliberately mint another signature).
     */
    public static final SctpImplementation DCSCTP_JAVA = of("dcsctp-java", "jvSCTP10");

    /**
     * The Rust implementation of dcSCTP, from which this library was ported. Its cookies start
     * with the ASCII signature {@code "dcSCTPr0"}.
     */
    public static final SctpImplementation DCSCTP_RUST = of("dcsctp-rust", "dcSCTPr0");

    /**
     * C++ implementation of dcSCTP, see
     * <a href="https://webrtc.googlesource.com/src/+/refs/heads/main/net/dcsctp">net/dcsctp</a>.
     * Its cookies start with the ASCII signature {@code "dcSCTP00"}.
     */
    public static final SctpImplementation DCSCTP_CPP = of("dcsctp-cpp", "dcSCTP00");

    /**
     * Userland SCTP stack, see <a href="https://github.com/sctplab/usrsctp">usrsctp</a>. Its
     * cookies start with the ASCII signature {@code "KAME-BSD"}, the KAME/FreeBSD heritage
     * marker.
     *
     * <p>Configuring this identity mints a 44-byte dcSCTP style cookie that merely starts with
     * usrsctp's prefix, not usrsctp's own cookie layout. That is sound because state cookies are
     * opaque and echoed back verbatim: a real usrsctp peer never parses our cookie, so the
     * masquerade only affects how dcSCTP family peers classify this socket.
     */
    public static final SctpImplementation USRSCTP = of("usrsctp", "KAME-BSD");

    /**
     * Validates the components.
     *
     * <p>A {@code cookieSignature} of zero is accepted so {@link #UNKNOWN} can exist, but such an
     * identity cannot be minted and is rejected by the builders' {@code implementation} option.
     *
     * @throws NullPointerException     if {@code name} is {@code null}
     * @throws IllegalArgumentException if {@code name} is blank
     */
    public SctpImplementation {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
    }

    /**
     * Creates an implementation identity from a raw cookie signature.
     *
     * @param name            the human readable name of the implementation
     * @param cookieSignature the 8-byte state cookie prefix, as a big-endian {@code long}; zero
     *                        creates an identity that cannot be minted
     * @return the implementation identity
     * @throws NullPointerException     if {@code name} is {@code null}
     * @throws IllegalArgumentException if {@code name} is blank
     */
    public static SctpImplementation of(String name, long cookieSignature) {
        return new SctpImplementation(name, cookieSignature);
    }

    /**
     * Creates an implementation identity from an ASCII cookie signature, following the dcSCTP
     * family convention of an 8-character ASCII prefix (for example {@code "jvSCTP10"}).
     *
     * @param name           the human readable name of the implementation
     * @param asciiSignature the state cookie prefix, exactly 8 ASCII characters
     * @return the implementation identity
     * @throws NullPointerException     if {@code name} or {@code asciiSignature} is {@code null}
     * @throws IllegalArgumentException if {@code name} is blank, or if {@code asciiSignature} is
     *                                  not exactly 8 characters long or contains a character
     *                                  outside the ASCII range
     */
    public static SctpImplementation of(String name, String asciiSignature) {
        Objects.requireNonNull(asciiSignature, "asciiSignature");
        if (asciiSignature.length() != 8) {
            throw new IllegalArgumentException(
                    "asciiSignature must be exactly 8 characters long: " + asciiSignature);
        }
        var cookieSignature = 0L;
        for (var i = 0; i < asciiSignature.length(); i++) {
            var character = asciiSignature.charAt(i);
            if (character > 0x7F) {
                throw new IllegalArgumentException(
                        "asciiSignature must contain only ASCII characters: " + asciiSignature);
            }
            cookieSignature = (cookieSignature << 8) | character;
        }
        return new SctpImplementation(name, cookieSignature);
    }
}
