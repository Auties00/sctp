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

import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.RawParameter;

/**
 * Out of Resource error cause: the sender is out of resource, as a receiver whose reassembly
 * queue is full is.
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.10.4">RFC 9260,
 * section 3.3.10.4</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |        Cause Code = 4         |       Cause Length = 4        |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 */
public record OutOfResourceErrorCause() implements ErrorCause {
    /**
     * The cause code of this error cause.
     */
    public static final int TYPE = 4;

    /**
     * Parses a raw parameter into this error cause.
     *
     * @param raw the raw parameter to parse
     * @return the parsed error cause
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not an Out of Resource error cause, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if its value is
     *                             not empty
     */
    public static OutOfResourceErrorCause parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        return new OutOfResourceErrorCause();
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
    }

    @Override
    public int valueSize() {
        return 0;
    }

    /**
     * Returns the display string of this error cause.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Out Of Resource";
    }
}
