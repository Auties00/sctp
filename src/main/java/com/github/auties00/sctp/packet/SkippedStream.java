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

package com.github.auties00.sctp.packet;

import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;

/**
 * A stream that is skipped by a FORWARD-TSN chunk (RFC 3758) or an I-FORWARD-TSN chunk
 * (RFC 8260).
 */
public sealed interface SkippedStream {
    /**
     * A skipped stream as carried by a FORWARD-TSN chunk.
     *
     * @param streamId the identifier of the skipped stream
     * @param ssn      the largest skipped stream sequence number of that stream
     */
    record ForwardTsn(StreamId streamId, StreamSequenceNumber ssn) implements SkippedStream {
    }

    /**
     * A skipped stream as carried by an I-FORWARD-TSN chunk.
     *
     * @param streamKey the ordered/unordered identifier of the skipped stream
     * @param mid       the largest skipped message identifier of that stream
     */
    record IForwardTsn(StreamKey streamKey, MessageId mid) implements SkippedStream {
    }
}
