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

import com.github.auties00.sctp.packet.Wire;

import java.util.List;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Tlv;

/**
 * Enumerating all supported (and unknown) parameters.
 *
 * <p>Each permitted implementation exposes a {@code TYPE} constant and a static
 * {@code parse(RawParameter)} factory. The three parameters that upstream maps to
 * {@code UnknownParameter} payloads ({@link SsnTsnResetRequestParameter},
 * {@link AddOutgoingStreamsRequestParameter} and {@link AddIncomingStreamsRequestParameter}) are
 * preserved as distinct wrapper records.
 */
public sealed interface Parameter extends Tlv
        permits HeartbeatInfoParameter, StateCookieParameter, OutgoingSsnResetRequestParameter,
        IncomingSsnResetRequestParameter, SsnTsnResetRequestParameter,
        ReconfigurationResponseParameter, AddOutgoingStreamsRequestParameter,
        AddIncomingStreamsRequestParameter, SupportedExtensionsParameter,
        ForwardTsnSupportedParameter, ZeroChecksumAcceptableParameter, UnknownParameter {

    /**
     * Size of the parameter header (type and length fields).
     */
    int PARAMETER_HEADER_SIZE = 4;

    /**
     * Writes a parameter header with the provided arguments and returns the offset of the
     * remaining part of the parameter (its value) that may be filled in by the caller with
     * additional data.
     *
     * @param type      the parameter type; the low 16 bits are used
     * @param valueSize the size of the parameter value that follows the header, in bytes
     * @param output    the buffer to write to; must have at least
     *                  {@code PARAMETER_HEADER_SIZE + valueSize} bytes available at {@code offset}
     * @param offset    the position of the first byte of the parameter header
     * @return the offset of the first byte of the parameter value
     */
    static int writeParameterHeader(int type, int valueSize, byte[] output, int offset) {
        var serializedSize = PARAMETER_HEADER_SIZE + valueSize;
        assert output.length - offset >= serializedSize;
        Wire.writeU16(output, offset, type);
        Wire.writeU16(output, offset + 2, serializedSize);
        return offset + PARAMETER_HEADER_SIZE;
    }

    /**
     * Discriminates a raw parameter into a fully parsed one. Parameters of an unrecognized type
     * are preserved as {@link UnknownParameter}.
     *
     * @param raw the raw parameter to discriminate
     * @return the parsed parameter
     * @throws ChunkParseException if the specific parameter type rejects the raw parameter
     */
    static Parameter parse(RawParameter raw) throws ChunkParseException {
        return switch (raw.type()) {
            case HeartbeatInfoParameter.TYPE -> HeartbeatInfoParameter.parse(raw);
            case StateCookieParameter.TYPE -> StateCookieParameter.parse(raw);
            case SupportedExtensionsParameter.TYPE -> SupportedExtensionsParameter.parse(raw);
            case ZeroChecksumAcceptableParameter.TYPE -> ZeroChecksumAcceptableParameter.parse(raw);
            case ForwardTsnSupportedParameter.TYPE -> ForwardTsnSupportedParameter.parse(raw);
            case OutgoingSsnResetRequestParameter.TYPE -> OutgoingSsnResetRequestParameter.parse(raw);
            case IncomingSsnResetRequestParameter.TYPE -> IncomingSsnResetRequestParameter.parse(raw);
            case SsnTsnResetRequestParameter.TYPE -> SsnTsnResetRequestParameter.parse(raw);
            case ReconfigurationResponseParameter.TYPE -> ReconfigurationResponseParameter.parse(raw);
            case AddOutgoingStreamsRequestParameter.TYPE -> AddOutgoingStreamsRequestParameter.parse(raw);
            case AddIncomingStreamsRequestParameter.TYPE -> AddIncomingStreamsRequestParameter.parse(raw);
            default -> UnknownParameter.parse(raw);
        };
    }

    /**
     * Parses a sequence of parameters: the
     * {@link Tlv#parseSequence(byte[], int, int, Tlv.Parser)} read loop with
     * {@link #parse(RawParameter)} as the leaf factory.
     *
     * @param data   the buffer to read from
     * @param offset the position of the first byte of the first parameter
     * @param length the number of bytes available, starting at {@code offset}
     * @return the parsed parameters, in encounter order
     * @throws ChunkParseException if a parameter frame or a specific parameter fails to parse
     */
    static List<Parameter> parametersFromBytes(byte[] data, int offset, int length) throws ChunkParseException {
        return Tlv.parseSequence(data, offset, length, Parameter::parse);
    }
}
