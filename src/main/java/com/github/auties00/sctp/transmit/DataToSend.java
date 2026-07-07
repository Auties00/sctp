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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.sequence.OutgoingMessageId;
import com.github.auties00.sctp.packet.DataFragment;

/**
 * A fragment of data produced from the {@link SendQueue}, to be wrapped in a DATA/I-DATA chunk
 * and sent by the retransmission queue.
 *
 * @param messageId          the id of the message this data was carved from
 * @param data               the produced data fragment
 * @param maxRetransmissions the maximum number of retransmissions (an unsigned 16-bit value;
 *                           {@code 0xFFFF} when unlimited)
 * @param expiresAt          the time when the message expires
 * @param lifecycleId        the lifecycle id of the message, present only on the last fragment,
 *                           or {@code null} otherwise
 */
public record DataToSend(
        OutgoingMessageId messageId,
        DataFragment data,
        int maxRetransmissions,
        SocketTime expiresAt,
        LifecycleId lifecycleId) {
}
