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
import com.github.auties00.sctp.packet.Wire;

/**
 * SSN/TSN Reset Request Parameter, from
 * <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-4.3">RFC 6525, section 4.3</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |     Parameter Type = 15       |      Parameter Length = 8     |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |         Re-configuration Request Sequence Number              |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>This implementation never resets its TSNs: a received request is answered "Denied".
 *
 * @param requestSeqNbr the Re-configuration Request Sequence Number, as raw u32 bits
 */
public record SsnTsnResetRequestParameter(int requestSeqNbr) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 15;

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not an SSN/TSN Reset Request parameter, or
     *                             with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             value is not 4 bytes long
     */
    public static SsnTsnResetRequestParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 4) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }
        return new SsnTsnResetRequestParameter(raw.readU32(0));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, requestSeqNbr);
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
        return "SSN/TSN Reset Request, req_seq_nbr=" + Integer.toUnsignedString(requestSeqNbr);
    }
}
