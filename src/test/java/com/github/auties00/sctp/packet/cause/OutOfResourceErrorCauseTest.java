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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.RawParameter;

class OutOfResourceErrorCauseTest {
    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var cause = new OutOfResourceErrorCause();

        var serialized = new byte[cause.serializedSize()];
        cause.serializeTo(serialized, 0);

        OutOfResourceErrorCause.parse(RawParameter.fromBytes(serialized, 0).parameter());
        var parsed = ErrorCause.parse(RawParameter.fromBytes(serialized, 0).parameter());
        assertEquals(cause, parsed);
        assertEquals(4, ErrorCause.codeOf(parsed));
    }
}
