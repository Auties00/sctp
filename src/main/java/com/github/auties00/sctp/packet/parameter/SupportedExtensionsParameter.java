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

import java.util.StringJoiner;
import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Supported Extensions parameter
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc5061#section-4.2.7">RFC 5061, section
 * 4.2.7</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |     Parameter Type = 0x8008   |      Parameter Length         |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * | CHUNK TYPE 1  |  CHUNK TYPE 2 |  CHUNK TYPE 3 |  CHUNK TYPE 4 |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |                             ....                              |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * | CHUNK TYPE N  |      PAD      |      PAD      |      PAD      |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param chunkTypes the supported chunk types, one unsigned byte each
 */
public record SupportedExtensionsParameter(byte[] chunkTypes) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 0x8008;

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a Supported Extensions parameter
     */
    public static SupportedExtensionsParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        return new SupportedExtensionsParameter(raw.copyValueRange(0, raw.valueLength()));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        System.arraycopy(chunkTypes, 0, output, valueOffset, chunkTypes.length);
    }

    @Override
    public int valueSize() {
        return chunkTypes.length;
    }

    /**
     * Returns the display string of this parameter: the chunk types as
     * unsigned decimal values, comma-joined.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        var chunks = new StringJoiner(",");
        for (var chunkType : chunkTypes) {
            chunks.add(String.valueOf(Byte.toUnsignedInt(chunkType)));
        }
        return "Supported extensions, chunks=" + chunks;
    }
}
