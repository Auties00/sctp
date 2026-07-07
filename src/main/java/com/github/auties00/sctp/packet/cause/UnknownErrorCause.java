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

package com.github.auties00.sctp.packet.cause;

import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.RawParameter;
import com.github.auties00.sctp.packet.parameter.UnknownParameter;

/**
 * An error cause with an unrecognized cause code, kept as an opaque type and value.
 *
 * <p>Upstream reuses {@code UnknownParameter} for unknown error causes; since the sealed
 * {@link ErrorCause} hierarchy needs its own leaf, this record carries the same fields and
 * replicates {@code UnknownParameter}'s behavior exactly, including its display string
 * (which reads "Unknown parameter", an upstream quirk that is preserved).
 *
 * @param type  the cause code, an unsigned 16-bit value in the range {@code [0, 65535]}
 * @param value the error cause value, without TLV header or padding
 */
public record UnknownErrorCause(int type, byte[] value) implements ErrorCause {
    /**
     * Parses a raw parameter into an unknown error cause.
     * The value bytes are copied out of the packet buffer: an error cause outlives the parse.
     *
     * @param raw the raw parameter to parse
     * @return the parsed error cause
     */
    public static UnknownErrorCause parse(RawParameter raw) {
        return new UnknownErrorCause(raw.type(), raw.copyValueRange(0, raw.valueLength()));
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
     * Returns the display string of this error cause: {@code UnknownParameter}'s display string,
     * the preserved upstream quirk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Unknown parameter, type=" + type;
    }
}
