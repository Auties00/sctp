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

package com.github.auties00.sctp.packet.cause;

import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.RawParameter;

import java.util.ArrayList;
import java.util.List;

/**
 * Missing Mandatory Parameter error cause
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.10.2">RFC 9260,
 * section 3.3.10.2</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |     Cause Code=2              |      Cause Length=8+N*2       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                   Number of missing params=N                  |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Missing Param Type #1       |   Missing Param Type #2       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Missing Param Type #N-1     |   Missing Param Type #N       |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param missingParameters the types of the missing mandatory parameters, each an unsigned 16-bit
 *                          value in the range {@code [0, 65535]}
 */
public record MissingMandatoryParameterErrorCause(List<Integer> missingParameters)
        implements ErrorCause {
    /**
     * The cause code of this error cause.
     */
    public static final int TYPE = 2;

    /**
     * Parses a raw parameter into this error cause.
     *
     * @param raw the raw parameter to parse
     * @return the parsed error cause
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a Missing Mandatory Parameter error cause,
     *                             or with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if
     *                             the value is shorter than the fixed 4-byte part or does not
     *                             match the announced number of missing parameter types
     */
    public static MissingMandatoryParameterErrorCause parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var valueLength = raw.valueLength();
        if (valueLength < 4) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var numParams = Integer.toUnsignedLong(raw.readU32(0));
        if (valueLength != 4 + numParams * 2) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var missingParameters = new ArrayList<Integer>((int) numParams);
        for (var offset = 4; offset < valueLength; offset += 2) {
            missingParameters.add(raw.readU16(offset));
        }
        return new MissingMandatoryParameterErrorCause(missingParameters);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, missingParameters.size());
        var position = valueOffset + 4;
        for (var parameterType : missingParameters) {
            Wire.writeU16(output, position, parameterType);
            position += 2;
        }
    }

    @Override
    public int valueSize() {
        return 4 + missingParameters.size() * 2;
    }

    /**
     * Returns the display string of this error cause.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Missing Mandatory Parameter, missing_parameters=" + missingParameters;
    }
}
