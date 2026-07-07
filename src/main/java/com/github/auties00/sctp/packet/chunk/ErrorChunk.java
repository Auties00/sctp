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
import com.github.auties00.sctp.packet.cause.ErrorCause;

/**
 * Operation Error (ERROR) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.10">RFC 9260, section
 * 3.3.10</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 9    |  Chunk Flags  |            Length             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                   one or more Error Causes                    /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param errorCauses the error causes carried by this chunk; never empty after parsing
 */
public record ErrorChunk(List<ErrorCause> errorCauses) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 9;

    /**
     * Parses a raw chunk into an ERROR chunk.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not an ERROR chunk, with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if it carries no
     *                             error causes, or if an error cause fails to parse
     */
    public static ErrorChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }

        var errorCauses = ErrorCause.errorCauseFromBytes(
                raw.source(), raw.valueOffset(), raw.valueLength());
        if (errorCauses.isEmpty()) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        return new ErrorChunk(errorCauses);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        Tlv.serializeSequence(errorCauses, output, valueOffset);
    }

    @Override
    public int valueSize() {
        return Tlv.sequenceSize(errorCauses);
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "ERROR";
    }
}
