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

import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Forward TSN supported parameter
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc3758#section-3.1">RFC 3758, section
 * 3.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |    Parameter Type = 49152     |  Parameter Length = 4         |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 */
public record ForwardTsnSupportedParameter() implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 0xC000;

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a Forward TSN supported parameter, or with
     *                             kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             parameter value is not empty
     */
    public static ForwardTsnSupportedParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }
        return new ForwardTsnSupportedParameter();
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
    }

    @Override
    public int valueSize() {
        return 0;
    }

    /**
     * Returns the display string of this parameter.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Forward-TSN supported";
    }
}
