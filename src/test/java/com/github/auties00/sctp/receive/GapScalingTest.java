package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.support.DataSequencer;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.function.IntToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// Checks that out-of-order DATA costs about logarithmic time per chunk in the number of open gaps: a peer may open
/// tens of thousands of gaps within the accepted TSN window, and a cost linear in that number makes one such flood
/// cost time quadratic in it. The checks compare the time of a small and a large flood, the best of several runs
/// each, so a slow machine scales both: about 25 times more chunks cost 25 to 60 times more with a logarithmic cost
/// (the larger maps fall out of the caches) and several hundred times more with a linear one.
class GapScalingTest {
    private static final int SMALL = 2_000;
    private static final int LARGE = 49_000;
    private static final double MAX_RATIO = 120;

    @Test
    @DisplayName("a tracker opens and fills tens of thousands of gaps in about n log n time")
    void trackerGaps() {
        assertScales(GapScalingTest::floodTracker);
    }

    @Test
    @DisplayName("an interval list holds and drains tens of thousands of intervals in about n log n time")
    void intervalListGaps() {
        assertScales(GapScalingTest::floodIntervals);
    }

    private static void assertScales(IntToLongFunction flood) {
        for (var i = 0; i < 3; i++) {
            flood.applyAsLong(LARGE);
        }
        var small = best(flood, SMALL);
        var large = best(flood, LARGE);
        var ratio = (double) large / small;
        assertTrue(ratio < MAX_RATIO, "%d chunks took %d ns, %d chunks %d ns: ratio %.0f".formatted(SMALL, small,
                LARGE, large, ratio));
    }

    private static long best(IntToLongFunction flood, int n) {
        var best = Long.MAX_VALUE;
        for (var i = 0; i < 7; i++) {
            best = Math.min(best, flood.applyAsLong(n));
        }
        return Math.max(best, 1);
    }

    // The flood stays within the 100,000 TSNs a tracker accepts past its cumulative TSN.
    // Every other TSN, highest first, then the TSNs in between in order, so each gap starts at the head of the list
    // and each filled gap moves the cumulative TSN over the first block.
    private static long floodTracker(int n) {
        var tracker = new DataTracker(new TransmissionSequenceNumber(1001), SctpOptions.defaults());
        var now = SocketTime.zero();
        var start = System.nanoTime();
        for (var i = n; i >= 1; i--) {
            tracker.observe(now, new TransmissionSequenceNumber(1000 + 2 * i), false);
        }
        for (var i = 0; i <= n; i++) {
            tracker.observe(now, new TransmissionSequenceNumber(1000 + 2 * i + 1), false);
        }
        var elapsed = System.nanoTime() - start;
        assertEquals(new TransmissionSequenceNumber(1000 + 2 * n + 1), tracker.lastCumulativeAckedTsn());
        return elapsed;
    }

    // Complete messages at every other key, highest first, then drained from the front.
    private static long floodIntervals(int n) {
        var list = new IntervalList<TraditionalReassembly.TraditionalKey>(Integer.MAX_VALUE);
        var sequencer = new DataSequencer(new StreamId(0));
        var payload = new byte[1];
        var fragments = new com.github.auties00.sctp.packet.DataFragment[n + 1];
        for (var i = 0; i <= n; i++) {
            fragments[i] = sequencer.ordered(payload, "BE");
        }
        var start = System.nanoTime();
        for (var i = n; i >= 1; i--) {
            list.add(key(2 * i), fragments[i]);
        }
        var drained = 0;
        while (list.popFrontIfCompleteAnd(_ -> true) != null) {
            drained++;
        }
        var elapsed = System.nanoTime() - start;
        assertEquals(n, drained);
        return elapsed;
    }

    private static TraditionalReassembly.TraditionalKey key(int tsn) {
        return new TraditionalReassembly.TraditionalKey(new com.github.auties00.sctp.sequence.StreamSequenceNumber(0),
                new TransmissionSequenceNumber(tsn));
    }
}
