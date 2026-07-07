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

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;

/**
 * A fragment of user data that is either received and extracted from a DATA/I-DATA chunk, or data
 * that is supposed to be sent, and wrapped in a DATA/I-DATA chunk (depending on peer
 * capabilities).
 *
 * <p>The data wrapped in this structure is actually the same as the DATA/I-DATA chunk (actually
 * the union of them), but to avoid having all components be aware of the implementation details of
 * the different chunks, this abstraction is used instead. A notable difference is also that it
 * doesn't carry a transmission sequence number (TSN), as that is not known when a chunk is created
 * (assigned late, just when sending).
 *
 * <p>This is an immutable record: instances are
 * shared freely between the send queue, the outstanding-data window and retransmissions without
 * defensive copying. The payload array is owned by this fragment and must never be written to
 * after construction (move semantics; the generated {@code equals}/{@code hashCode} compare the
 * payload array by reference, not by content).
 *
 * @param streamKey   the ordered/unordered stream this data belongs to
 * @param ssn         the stream sequence number (DATA chunks; zero for unordered data)
 * @param mid         the message identifier (I-DATA chunks)
 * @param fsn         the fragment sequence number (I-DATA chunks)
 * @param ppid        the payload protocol identifier
 * @param payload     the user data carried by this fragment (not copied)
 * @param isBeginning whether this fragment is the beginning of a message
 * @param isEnd       whether this fragment is the end of a message
 */
public record DataFragment(
        StreamKey streamKey,
        StreamSequenceNumber ssn,
        MessageId mid,
        FragmentSequenceNumber fsn,
        PayloadProtocolId ppid,
        byte[] payload,
        boolean isBeginning,
        boolean isEnd) {
}
