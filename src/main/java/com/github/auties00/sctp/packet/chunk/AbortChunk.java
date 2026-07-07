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
 * Abort (ABORT) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.7">RFC 9260, section
 * 3.3.7</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 6    |  Reserved   |T|            Length             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                   zero or more Error Causes                   /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param tagReflected the T-bit, indicating that the sender had no Transmission Control Block and
 *                     reflected the verification tag of the received packet
 * @param errorCauses  the error causes carried by this chunk, possibly empty
 */
public record AbortChunk(boolean tagReflected, List<ErrorCause> errorCauses) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 6;

    /**
     * Parses a raw chunk into an ABORT chunk.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk is not an ABORT chunk, or if an error cause fails to
     *                             parse
     */
    public static AbortChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }

        var errorCauses = ErrorCause.errorCauseFromBytes(
                raw.source(), raw.valueOffset(), raw.valueLength());
        var tagReflected = (raw.flags() & 0x01) != 0;
        return new AbortChunk(tagReflected, errorCauses);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var flags = tagReflected ? 1 : 0;
        var valueOffset = Chunk.writeChunkHeader(TYPE, flags, valueSize(), output, offset);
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
        return "ABORT, tag_reflected=" + tagReflected;
    }
}
