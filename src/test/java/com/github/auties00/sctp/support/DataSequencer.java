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

package com.github.auties00.sctp.support;

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.packet.DataFragment;

/**
 * Test-only stateful builder of {@link DataFragment} fragments, ported from
 * {@code testing/data_sequencer.rs}.
 *
 * <p>Fragments are described by a flag string: {@code "B"} marks the beginning of a message and
 * {@code "E"} its end (so {@code "BE"} is a complete single-fragment message, and {@code ""} a
 * middle fragment). The sequencer keeps the message identifier (MID), fragment sequence number
 * (FSN) and stream sequence number (SSN) consistent across calls: the FSN restarts at zero on
 * every {@code "B"} fragment and increments otherwise, while the MID (and, for ordered data, the
 * SSN derived from it) advances after every {@code "E"} fragment. The payload protocol identifier
 * is always {@code PayloadProtocolId(53)}.
 */
public final class DataSequencer {
    private final StreamId streamId;
    private MessageId messageId;
    private FragmentSequenceNumber fsn;

    /**
     * Creates a sequencer producing fragments for the given stream, starting at message id zero
     * (Rust {@code DataSequencer::new}).
     *
     * @param streamId the stream all produced fragments belong to
     */
    public DataSequencer(StreamId streamId) {
        this.streamId = streamId;
        this.messageId = new MessageId(0);
        this.fsn = new FragmentSequenceNumber(0);
    }

    /**
     * Produces the next fragment of an ordered message (Rust {@code DataSequencer::ordered}).
     *
     * @param payload the fragment payload (copied)
     * @param flags   the flag string; contains {@code "B"} if this fragment begins a message and
     *                {@code "E"} if it ends one
     * @return the produced fragment
     */
    public DataFragment ordered(byte[] payload, String flags) {
        var isBeginning = flags.contains("B");
        var isEnd = flags.contains("E");
        if (isBeginning) {
            fsn = new FragmentSequenceNumber(0);
        } else {
            fsn = fsn.plus(1);
        }
        var data = new DataFragment(
                StreamKey.ordered(streamId),
                new StreamSequenceNumber(messageId.value()), // StreamSequenceNumber(self.message_id.0 as u16): masked to u16
                messageId,
                fsn,
                new PayloadProtocolId(53),
                payload.clone(), // payload.as_bytes().to_vec()
                isBeginning,
                isEnd);
        if (isEnd) {
            messageId = messageId.plus(1);
        }
        return data;
    }

    /**
     * Produces the next fragment of an unordered message (Rust {@code DataSequencer::unordered}).
     * Unordered fragments always carry SSN zero.
     *
     * @param payload the fragment payload (copied)
     * @param flags   the flag string; contains {@code "B"} if this fragment begins a message and
     *                {@code "E"} if it ends one
     * @return the produced fragment
     */
    public DataFragment unordered(byte[] payload, String flags) {
        var isBeginning = flags.contains("B");
        var isEnd = flags.contains("E");
        if (isBeginning) {
            fsn = new FragmentSequenceNumber(0);
        } else {
            fsn = fsn.plus(1);
        }
        var data = new DataFragment(
                StreamKey.unordered(streamId),
                new StreamSequenceNumber(0),
                messageId,
                fsn,
                new PayloadProtocolId(53),
                payload.clone(), // payload.as_bytes().to_vec()
                isBeginning,
                isEnd);
        if (isEnd) {
            messageId = messageId.plus(1);
        }
        return data;
    }
}
