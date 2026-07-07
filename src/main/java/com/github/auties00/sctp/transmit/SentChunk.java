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

import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;

/**
 * A DATA chunk payload together with the TSN it was (or will be) sent with.
 *
 * <p>Note that {@link DataFragment} compares its payload array by reference, so two instances of
 * this record are only equal when they share the very same payload array.
 *
 * @param tsn  the transmission sequence number
 * @param data the chunk payload
 */
public record SentChunk(TransmissionSequenceNumber tsn, DataFragment data) {
}
