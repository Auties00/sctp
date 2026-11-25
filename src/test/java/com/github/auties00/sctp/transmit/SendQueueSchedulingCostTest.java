package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.Events;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bounds the work the stream scheduler does per produced chunk as the number of busy streams
 * grows: choosing the next stream, and the next stream that may start a message under the
 * interleaving limit, must cost logarithmic time in the number of active streams, since every
 * chunk is produced under the socket's lock.
 */
class SendQueueSchedulingCostTest {
    private static final int CHUNK = 1180;

    @ParameterizedTest(name = "streams={0} messageSize={1} interleaved={2}")
    @CsvSource({
            "16, 8192, false",
            "4000, 8192, false",
            "16000, 1024, false",
            "16, 8192, true",
            "4000, 8192, true",
            "16000, 1024, true",
    })
    void schedulingCostIsLogarithmic(int streams, int messageSize, boolean interleaved) {
        var queue = new SendQueue(CHUNK, SctpOptions.defaults(), new Events());
        queue.enableMessageInterleaving(interleaved);
        if (interleaved) {
            // 128 KiB of started messages: 16 of the 8 KiB messages, so most chunks are chosen
            // while the limit is full and the stream the scheduler proposes may not start.
            queue.limitInterleavedMessages(256 * 1024);
        }
        var now = SocketTime.zero();
        var payload = new byte[messageSize];
        for (var stream = 0; stream < streams; stream++) {
            queue.add(now, new Message(new StreamId(stream), new PayloadProtocolId(53), ByteBuffer.wrap(payload)),
                    SendOptions.defaults());
        }
        var before = queue.schedulerSteps();
        var chunks = 0L;
        var bytes = 0L;
        DataToSend chunk;
        while ((chunk = queue.produce(now, CHUNK)) != null) {
            chunks++;
            bytes += chunk.data().payloadLength();
        }
        assertEquals((long) streams * messageSize, bytes);
        var stepsPerChunk = (double) (queue.schedulerSteps() - before) / chunks;
        var log2 = 32 - Integer.numberOfLeadingZeros(streams);
        assertTrue(stepsPerChunk <= 8.0 * log2,
                "scheduler visited " + stepsPerChunk + " streams per chunk with " + streams + " streams");
    }
}
