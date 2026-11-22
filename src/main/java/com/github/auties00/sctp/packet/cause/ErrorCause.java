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

import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.RawParameter;
import com.github.auties00.sctp.packet.Tlv;

/**
 * Enumerating all supported (and unknown) error causes. Error causes share the raw parameter
 * frame format, so they are parsed from {@link RawParameter}s.
 *
 * <p>Each permitted implementation exposes a {@code TYPE} constant, a static
 * {@code parse(RawParameter)} factory and its display string as {@code toString()}.
 */
public sealed interface ErrorCause extends Tlv
        permits UnrecognizedChunkErrorCause, NoUserDataErrorCause,
        CookieReceivedWhileShuttingDownErrorCause, UserInitiatedAbortErrorCause,
        ProtocolViolationErrorCause, MissingMandatoryParameterErrorCause, OutOfResourceErrorCause,
        UnknownErrorCause {

    /**
     * Discriminates a raw parameter into a fully parsed error cause. Error causes of an
     * unrecognized cause code are preserved as {@link UnknownErrorCause}.
     *
     * @param raw the raw parameter to discriminate
     * @return the parsed error cause
     * @throws ChunkParseException if the specific error cause type rejects the raw parameter
     */
    static ErrorCause parse(RawParameter raw) throws ChunkParseException {
        return switch (raw.type()) {
            case UnrecognizedChunkErrorCause.TYPE -> UnrecognizedChunkErrorCause.parse(raw);
            case NoUserDataErrorCause.TYPE -> NoUserDataErrorCause.parse(raw);
            case CookieReceivedWhileShuttingDownErrorCause.TYPE ->
                    CookieReceivedWhileShuttingDownErrorCause.parse(raw);
            case UserInitiatedAbortErrorCause.TYPE -> UserInitiatedAbortErrorCause.parse(raw);
            case ProtocolViolationErrorCause.TYPE -> ProtocolViolationErrorCause.parse(raw);
            case MissingMandatoryParameterErrorCause.TYPE ->
                    MissingMandatoryParameterErrorCause.parse(raw);
            case OutOfResourceErrorCause.TYPE -> OutOfResourceErrorCause.parse(raw);
            default -> UnknownErrorCause.parse(raw);
        };
    }

    /**
     * Returns the cause code of an error cause (RFC 9260, section 3.3.10): the {@code TYPE} of a
     * recognized cause, or the code an {@link UnknownErrorCause} carries.
     *
     * @param cause the error cause
     * @return the cause code, an unsigned 16-bit value
     */
    static int codeOf(ErrorCause cause) {
        return switch (cause) {
            case UnrecognizedChunkErrorCause _ -> UnrecognizedChunkErrorCause.TYPE;
            case NoUserDataErrorCause _ -> NoUserDataErrorCause.TYPE;
            case CookieReceivedWhileShuttingDownErrorCause _ ->
                    CookieReceivedWhileShuttingDownErrorCause.TYPE;
            case UserInitiatedAbortErrorCause _ -> UserInitiatedAbortErrorCause.TYPE;
            case ProtocolViolationErrorCause _ -> ProtocolViolationErrorCause.TYPE;
            case MissingMandatoryParameterErrorCause _ -> MissingMandatoryParameterErrorCause.TYPE;
            case OutOfResourceErrorCause _ -> OutOfResourceErrorCause.TYPE;
            case UnknownErrorCause unknown -> unknown.type();
        };
    }

    /**
     * Parses a sequence of error causes: the
     * {@link Tlv#parseSequence(byte[], int, int, Tlv.Parser)} read loop with
     * {@link #parse(RawParameter)} as the leaf factory.
     *
     * @param data   the buffer to read from
     * @param offset the position of the first byte of the first error cause
     * @param length the number of bytes available, starting at {@code offset}
     * @return the parsed error causes, in encounter order
     * @throws ChunkParseException if an error cause frame or a specific error cause fails to parse
     */
    static List<ErrorCause> errorCauseFromBytes(byte[] data, int offset, int length) throws ChunkParseException {
        return Tlv.parseSequence(data, offset, length, ErrorCause::parse);
    }
}
