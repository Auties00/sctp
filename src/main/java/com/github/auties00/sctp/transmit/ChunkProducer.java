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

import java.util.List;

/**
 * Backfills new data to send when the {@link RetransmissionQueue} has room for it, typically by
 * re-entering {@link SendQueue#produce} and {@link SendQueue#discard}.
 */
@FunctionalInterface
public interface ChunkProducer {
    /**
     * Produces the next fragment of data to send.
     *
     * @param maxSize           how many payload bytes may be produced, not including any headers
     * @param messagesToDiscard the messages to discard before producing any chunks, as those have
     *                          expired already
     * @return the produced data, or {@code null} if there is nothing to send
     */
    DataToSend produce(int maxSize, List<MessageRef> messagesToDiscard);
}
