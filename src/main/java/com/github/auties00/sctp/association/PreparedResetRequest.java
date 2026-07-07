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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;

import java.util.List;

/**
 * An outgoing stream reset request that has been prepared but is not necessarily in-flight yet.
 * The record is immutable, so its reference is simply shared when it moves between
 * {@link ResetRequest} variants.
 *
 * @param senderLastAssignedTsn the sender's last assigned TSN when the reset was requested
 * @param streams               the outgoing streams to reset
 */
record PreparedResetRequest(TransmissionSequenceNumber senderLastAssignedTsn, List<StreamId> streams) {
    /**
     * Defensively copies the stream list to an immutable list.
     */
    PreparedResetRequest {
        streams = List.copyOf(streams);
    }
}
