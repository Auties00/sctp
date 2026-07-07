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
 * Heartbeat Info parameter
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.5-4.6.1">RFC 9260,
 * section 3.3.5</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |    Heartbeat Info Type = 1    |        HB Info Length         |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                Sender-Specific Heartbeat Info                 /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param info the sender-specific heartbeat info bytes
 */
public record HeartbeatInfoParameter(byte[] info) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 1;

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a Heartbeat Info parameter
     */
    public static HeartbeatInfoParameter parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        return new HeartbeatInfoParameter(raw.copyValueRange(0, raw.valueLength()));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        System.arraycopy(info, 0, output, valueOffset, info.length);
    }

    @Override
    public int valueSize() {
        return info.length;
    }

    /**
     * Returns the display string of this parameter.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Heartbeat Info parameter, info_length=" + info.length;
    }
}
