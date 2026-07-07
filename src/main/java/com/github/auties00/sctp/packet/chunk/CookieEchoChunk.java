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

import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * State Cookie (COOKIE ECHO) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.11">RFC 9260, section
 * 3.3.11</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 10   |  Chunk Flags  |            Length             |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                            Cookie                             /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>The cookie bytes are not defensively copied, and the record's {@code equals}/{@code hashCode}
 * are identity-based for the array component.
 *
 * @param cookie the state cookie, an opaque byte blob
 */
public record CookieEchoChunk(byte[] cookie) implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 10;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk has a different type, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the chunk
     *                             value is empty
     */
    public static CookieEchoChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() == 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        return new CookieEchoChunk(raw.copyValueRange(0, raw.valueLength()));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
        System.arraycopy(cookie, 0, output, valueOffset, cookie.length);
    }

    @Override
    public int valueSize() {
        return cookie.length;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "COOKIE-ECHO, cookie=" + cookie.length + " bytes";
    }
}
