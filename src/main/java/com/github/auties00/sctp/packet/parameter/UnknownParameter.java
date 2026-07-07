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
 * A parameter of an unrecognized type, preserved as-is: type and value bytes pass through parsing
 * and serialization untouched.
 *
 * <p>Besides representing truly unrecognized parameters, this type also carries the payload of the
 * known-by-type-but-unhandled parameters ({@link SsnTsnResetRequestParameter},
 * {@link AddOutgoingStreamsRequestParameter} and {@link AddIncomingStreamsRequestParameter}).
 *
 * @param type  the parameter type, an unsigned 16-bit value in the range {@code [0, 65535]}
 * @param value the parameter value, without TLV header or padding
 */
public record UnknownParameter(int type, byte[] value) implements Parameter {
    /**
     * Parses a raw parameter into this type. Any raw parameter is
     * accepted. The value bytes are copied out of the packet buffer: an unknown parameter outlives
     * the parse.
     *
     * @param raw the raw parameter to parse
     * @return the parsed parameter
     * @throws ChunkParseException never; declared for uniformity with the other parameters
     */
    public static UnknownParameter parse(RawParameter raw) throws ChunkParseException {
        return new UnknownParameter(raw.type(), raw.copyValueRange(0, raw.valueLength()));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(type, valueSize(), output, offset);
        System.arraycopy(value, 0, output, valueOffset, value.length);
    }

    @Override
    public int valueSize() {
        return value.length;
    }

    /**
     * Returns the display string of this parameter.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Unknown parameter, type=" + type;
    }
}
