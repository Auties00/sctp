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

import java.util.ArrayList;
import java.util.Comparator;
import com.github.auties00.sctp.packet.chunk.SackChunk.GapAckBlock;
import com.github.auties00.sctp.packet.chunk.SackChunk;

/**
 * Validation and sanitization of received {@link SackChunk}s.
 */
public final class SackValidator {
    private SackValidator() {
        throw new UnsupportedOperationException("SackValidator is a utility class");
    }

    /**
     * Returns whether the gap ack blocks of {@code sack} are well-formed: sorted in ascending
     * order, each with an end offset that is not before its start offset, non-overlapping,
     * non-adjacent and not touching the Cumulative TSN Ack.
     *
     * @param sack the SACK chunk to validate
     * @return true if the gap ack blocks are well-formed
     */
    public static boolean validate(SackChunk sack) {
        if (sack.gapAckBlocks().isEmpty()) {
            return true;
        }

        // Ensure that gap-ack-blocks are sorted, has an "end" that is not before "start" and are
        // non-overlapping and non-adjacent.
        var prevEnd = 0;
        for (var gapAckBlock : sack.gapAckBlocks()) {
            // Upstream widens both sides to u32 so that `prev_end + 1` survives u16 overflow when
            // prev_end == 65535; the values are u16 stored in `int`, so plain int arithmetic
            // computes the same result here.
            if (gapAckBlock.end() < gapAckBlock.start()
                    || gapAckBlock.start() <= prevEnd + 1) {
                return false;
            }
            prevEnd = gapAckBlock.end();
        }
        return true;
    }

    /**
     * Returns a well-formed variant of {@code sack}: if {@link #validate(SackChunk)} passes, the
     * chunk is returned as-is; otherwise gap ack blocks whose end offset is before their start
     * offset are removed, and the remaining blocks are sorted by start offset and merged when
     * overlapping or adjacent.
     *
     * @param sack the SACK chunk to sanitize
     * @return a SACK chunk with well-formed gap ack blocks
     */
    public static SackChunk clean(SackChunk sack) {
        if (validate(sack)) {
            return sack;
        }

        // First, filter out invalid ranges.
        var gapAckBlocks = new ArrayList<GapAckBlock>();
        for (var block : sack.gapAckBlocks()) {
            if (block.end() >= block.start()) {
                gapAckBlocks.add(block);
            }
        }

        if (gapAckBlocks.size() <= 1) {
            return new SackChunk(sack.cumulativeTsnAck(), sack.aRwnd(), gapAckBlocks,
                    sack.duplicateTsns());
        }

        // Sort the intervals by their start value, to aid in the merging below.
        gapAckBlocks.sort(Comparator.comparingInt(GapAckBlock::start));

        var merged = new ArrayList<GapAckBlock>(gapAckBlocks.size());
        merged.add(gapAckBlocks.getFirst());

        for (var i = 1; i < gapAckBlocks.size(); i++) {
            var block = gapAckBlocks.get(i);
            var last = merged.getLast();
            // Upstream widens both sides to u32 so that `end + 1` survives u16 overflow when
            // end == 65535; the values are u16 stored in `int`, so plain int arithmetic computes
            // the same result here.
            if (last.end() + 1 >= block.start()) {
                merged.set(merged.size() - 1,
                        new GapAckBlock(last.start(), Math.max(last.end(), block.end())));
            } else {
                merged.add(block);
            }
        }

        return new SackChunk(sack.cumulativeTsnAck(), sack.aRwnd(), merged, sack.duplicateTsns());
    }
}
