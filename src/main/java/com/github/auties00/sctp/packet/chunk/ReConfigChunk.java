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

package com.github.auties00.sctp.packet.chunk;

import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Tlv;
import com.github.auties00.sctp.packet.parameter.Parameter;

/**
 * Re-configuration Chunk (RE-CONFIG) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-3.1">RFC 6525, section
 * 3.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * | Type = 130    |  Chunk Flags  |      Chunk Length             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                  Re-configuration Parameter                   /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /             Re-configuration Parameter (optional)             /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param parameters the re-configuration parameters carried by this chunk
 */
public record ReConfigChunk(List<Parameter> parameters) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 130;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not a RE-CONFIG chunk, or if a carried parameter
     *                             fails to parse
     */
    public static ReConfigChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        var parameters = Parameter.parametersFromBytes(
                raw.source(), raw.valueOffset(), raw.valueLength());
        return new ReConfigChunk(parameters);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Tlv.serializeSequence(parameters, output, valueOffset);
    }

    @Override
    public int valueSize() {
        return Tlv.sequenceSize(parameters);
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "RE-CONFIG";
    }
}
