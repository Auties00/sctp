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
 * Add Incoming Streams Request Parameter, from
 * <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-4.6">RFC 6525, section 4.6</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |     Parameter Type = 18       |      Parameter Length = 12    |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |          Re-configuration Request Sequence Number             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |      Number of new streams    |         Reserved              |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>This implementation never grows its streams: a received request is answered "Denied".
 *
 * @param requestSeqNbr      the Re-configuration Request Sequence Number, as raw u32 bits
 * @param numberOfNewStreams the number of incoming streams to add, an unsigned 16-bit value in the
 *                           range {@code [0, 65535]}
 */
public record AddIncomingStreamsRequestParameter(int requestSeqNbr, int numberOfNewStreams) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 18;

    /**
     * Validates the stream count.
     *
     * @throws IllegalArgumentException if {@code numberOfNewStreams} is not an unsigned 16-bit value
     */
    public AddIncomingStreamsRequestParameter {
        if (numberOfNewStreams < 0 || numberOfNewStreams > 0xFFFF) {
            throw new IllegalArgumentException("numberOfNewStreams out of range: " + numberOfNewStreams);
        }
    }

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not an Add Incoming Streams Request parameter, or
     *                             with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             value is not 8 bytes long
     */
    public static AddIncomingStreamsRequestParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 8) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }
        return new AddIncomingStreamsRequestParameter(raw.readU32(0), raw.readU16(4));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        Wire.writeU32(output, valueOffset, requestSeqNbr);
        Wire.writeU16(output, valueOffset + 4, numberOfNewStreams);
        Wire.writeU16(output, valueOffset + 6, 0);
    }

    @Override
    public int valueSize() {
        return 8;
    }

    /**
     * Returns the display string of this parameter.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Add Incoming Streams Request, req_seq_nbr=" + Integer.toUnsignedString(requestSeqNbr)
                + ", new_streams=" + numberOfNewStreams;
    }
}
