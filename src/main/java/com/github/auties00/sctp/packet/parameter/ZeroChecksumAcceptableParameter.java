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

package com.github.auties00.sctp.packet.parameter;

import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Zero Checksum Acceptable parameter
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9653#section-4">RFC 9653, section
 * 4</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |          Type = 0x8001        |          Length = 8           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |           Error Detection Method Identifier (EDMID)           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>The parameter carries the raw error detection method identifier: RFC 9653 allows any
 * registry value on the wire, including methods this implementation does not support, so parsing
 * preserves the announced identifier exactly. Mapping to {@link ZeroChecksumMethod} happens only
 * where the socket compares the announced method against its configured one, via
 * {@link #errorDetectionMethod()}.
 *
 * @param method the error detection method identifier (EDMID), an unsigned 32-bit value in the
 *               range {@code [0, 4294967295]}; values outside the range are rejected with an
 *               {@link IllegalArgumentException}
 */
public record ZeroChecksumAcceptableParameter(long method) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 0x8001;

    /**
     * Validates the error detection method identifier.
     *
     * @throws IllegalArgumentException if {@code method} is not in {@code [0, 4294967295]}
     */
    public ZeroChecksumAcceptableParameter {
        if (method < 0 || method > 0xFFFF_FFFFL) {
            throw new IllegalArgumentException(
                    "method must be an unsigned 32-bit integer: " + method);
        }
    }

    /**
     * Creates a parameter announcing the given configured alternate error detection method.
     *
     * @param method the configured alternate error detection method
     */
    public ZeroChecksumAcceptableParameter(ZeroChecksumMethod method) {
        this(wireValue(method));
    }

    /**
     * Returns the RFC 9653 error detection method identifier (EDMID) of a configured method.
     *
     * @param method the configured alternate error detection method
     * @return the wire value: {@code 0} for {@link ZeroChecksumMethod#NONE}, {@code 1} for
     *         {@link ZeroChecksumMethod#LOWER_LAYER_DTLS}
     */
    private static long wireValue(ZeroChecksumMethod method) {
        return switch (method) {
            case NONE -> 0;
            case LOWER_LAYER_DTLS -> 1;
        };
    }

    /**
     * Returns the alternate error detection method announced by this parameter. Identifiers this
     * implementation does not support map to {@link ZeroChecksumMethod#NONE}: an unsupported
     * method can never match the locally configured method, so zero checksum stays disabled, which
     * preserves the upstream raw wire-value comparison semantics.
     *
     * @return the announced method, or {@link ZeroChecksumMethod#NONE} if the identifier is not
     *         supported by this implementation
     */
    public ZeroChecksumMethod errorDetectionMethod() {
        return method == 1 ? ZeroChecksumMethod.LOWER_LAYER_DTLS : ZeroChecksumMethod.NONE;
    }

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a Zero Checksum Acceptable parameter, or
     *                             with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             parameter value is not exactly four bytes
     */
    public static ZeroChecksumAcceptableParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 4) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }
        return new ZeroChecksumAcceptableParameter(
                Integer.toUnsignedLong(raw.readU32(0)));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, (int) method);
    }

    @Override
    public int valueSize() {
        return 4;
    }

    /**
     * Returns the display string of this parameter.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Zero Checksum Acceptable, method=" + method;
    }
}
