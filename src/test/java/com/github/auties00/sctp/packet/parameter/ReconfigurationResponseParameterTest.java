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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.packet.parameter;

import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.github.auties00.sctp.packet.ChunkParseException;

class ReconfigurationResponseParameterTest {
    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var cause = new ReconfigurationResponseParameter(
                1,
                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                Optional.of(new ReconfigurationResponseParameter.NextTsns(new TransmissionSequenceNumber(2), new TransmissionSequenceNumber(3))));

        var serialized = new byte[cause.serializedSize()];
        cause.serializeTo(serialized, 0);

        var param = ReconfigurationResponseParameter.parse(RawParameter.fromBytes(serialized, 0).parameter());
        assertEquals(1, param.responseSeqNbr());
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, param.result());
        assertEquals(
                Optional.of(new ReconfigurationResponseParameter.NextTsns(new TransmissionSequenceNumber(2), new TransmissionSequenceNumber(3))),
                param.nextTsns());
    }
}
