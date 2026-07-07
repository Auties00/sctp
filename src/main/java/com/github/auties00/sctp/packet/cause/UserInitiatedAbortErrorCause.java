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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.RawParameter;

/**
 * User-Initiated Abort error cause
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.10.12">RFC 9260,
 * section 3.3.10.12</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |        Cause Code = 12        |         Cause Length          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                   Upper Layer Abort Reason                    /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param reason the upper layer abort reason
 */
public record UserInitiatedAbortErrorCause(String reason) implements ErrorCause {
    /**
     * The cause code of this error cause.
     */
    public static final int TYPE = 12;

    /**
     * Parses a raw parameter into this error cause. A value that is not valid UTF-8 is replaced
     * with the fixed string {@code "Failed to parse abort reason"}; a strict decoder is used, so
     * no U+FFFD replacement ever happens.
     *
     * @param raw the raw parameter to parse
     * @return the parsed error cause
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not a User-Initiated Abort error cause
     */
    public static UserInitiatedAbortErrorCause parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }

        String reason;
        try {
            reason = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(raw.source(), raw.valueOffset(), raw.valueLength()))
                    .toString();
        } catch (CharacterCodingException exception) {
            reason = "Failed to parse abort reason";
        }
        return new UserInitiatedAbortErrorCause(reason);
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        var bytes = reason.getBytes(StandardCharsets.UTF_8);
        System.arraycopy(bytes, 0, output, valueOffset, bytes.length);
    }

    @Override
    public int valueSize() {
        // The length is the UTF-8 byte length, not the character count.
        return reason.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * Returns the display string of this error cause.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "User-Initiated Abort, reason=" + reason;
    }
}
