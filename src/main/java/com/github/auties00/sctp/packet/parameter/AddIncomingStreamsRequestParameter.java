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
 * Add Incoming Streams Request Parameter, from
 * <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-4">RFC 6525, section 4</a>.
 *
 * <p>This parameter is unhandled, but known by type: its payload is mapped to an opaque
 * {@link UnknownParameter}.
 *
 * @param parameter the opaque payload
 */
public record AddIncomingStreamsRequestParameter(UnknownParameter parameter) implements Parameter {
    /**
     * The parameter type of this parameter.
     */
    public static final int TYPE = 18;

    /**
     * Parses a raw parameter into this type.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException never; declared for uniformity with the other parameters
     */
    public static AddIncomingStreamsRequestParameter parse(RawParameter raw) throws ChunkParseException {
        return new AddIncomingStreamsRequestParameter(UnknownParameter.parse(raw));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        parameter.serializeTo(output, offset);
    }

    @Override
    public int valueSize() {
        return parameter.valueSize();
    }
}
