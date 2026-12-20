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

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.EventSink;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.OutgoingMessageId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.packet.DataFragment;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * The send queue holds the messages that the client has enqueued for sending, and carves out
 * fragments from them as {@link DataToSend} when the socket has room for more data.
 *
 * <p>Message IDs (MID), Stream Sequence Numbers (SSN) and Fragment Sequence Numbers (FSN) are
 * assigned lazily, when the first fragment of a message is produced, and messages are scheduled
 * across streams by a {@link StreamScheduler}: weighted fair queuing with each stream's priority
 * as its weight, on message boundaries, or per fragment when message interleaving (RFC 8260) is
 * enabled.
 *
 * <p>The queue also tracks per-stream and total buffered amounts, emitting
 * {@link SocketEvent.BufferedAmountLow} and {@link SocketEvent.TotalBufferedAmountLow} events on
 * downward threshold crossings, and implements the pause/reset lifecycle used by outgoing stream
 * resets (RFC 6525).
 *
 * <p>The queue is not thread-safe, with one exception: the buffered amounts are published as they
 * change, so {@link #publishedBufferedAmount(StreamId)} and
 * {@link #publishedTotalBufferedAmount()} may be called from any thread while the thread that
 * owns the queue changes it.
 */
public final class SendQueue {
    /**
     * The pages of {@link #directory}, each holding the streams that share a high byte.
     */
    private static final int DIRECTORY_PAGES = 256;

    /**
     * The release and acquire accessors of the pages of {@link #directory}.
     */
    private static final VarHandle DIRECTORY_PAGE =
            MethodHandles.arrayElementVarHandle(OutgoingStream[][].class);

    /**
     * The release and acquire accessors of the slots of a page of {@link #directory}.
     */
    private static final VarHandle DIRECTORY_SLOT =
            MethodHandles.arrayElementVarHandle(OutgoingStream[].class);

    private boolean enableMessageInterleaving;
    private final int defaultPriority;
    private final int defaultLowBufferedAmountLowThreshold;
    private final ThresholdWatcher bufferedAmount;
    private OutgoingMessageId currentMessageId;
    private final StreamScheduler scheduler;
    /**
     * The size of the fragment to produce from the stream
     * {@link #getStreamToProduceFrom(SocketTime, int)} last returned.
     */
    private int producedBytes;
    private final LinkedHashMap<StreamId, OutgoingStream> streams;

    /**
     * The streams of {@link #streams} by identifier, for the readers of
     * {@link #publishedBufferedAmount(StreamId)}: a stream identifier is an unsigned 16-bit value,
     * whose high byte selects one of {@value #DIRECTORY_PAGES} pages, allocated with the first
     * stream they hold, and whose low byte the stream's slot in it. Pages and slots are written
     * with release semantics once the stream is complete and read with acquire semantics, so a
     * reader sees either no stream or a complete one.
     */
    private final OutgoingStream[][] directory;

    private final EventSink events;

    /**
     * The number of {@link StreamingMessage}s that are still enqueued (added but neither fully
     * produced nor removed). While non-zero, the queue reports itself as not ready for handover
     * even when the buffered amount is zero, as a starved streaming message buffers no bytes.
     */
    private int activeStreamingCount;

    /**
     * The messages, regular or streaming, that expired after producing fragments but before
     * producing their ending fragment: unlike messages that never produced a fragment, dropping
     * them from the queue is not enough. The receiver holds an unfinished message (even when every
     * produced fragment was already acked and left the retransmission queue) and must be told to
     * skip it, or an ordered stream blocks forever behind it. Collected here by the expiry branch
     * of {@link #getStreamToProduceFrom(SocketTime, int)} and drained by the caller with
     * {@link #takeExpiredStartedMessages()}, which abandons them through the partial-reliability
     * machinery of the retransmission queue.
     */
    private final List<ExpiredMessage> expiredStartedMessages = new ArrayList<>();

    /**
     * The most bytes of messages that have produced a fragment but not their ending fragment
     * (started messages) that may be outstanding before another message is started, while message
     * interleaving is enabled; {@link Long#MAX_VALUE} for no limit. See
     * {@link #limitInterleavedMessages(long)}.
     */
    private long startedMessageBudget = Long.MAX_VALUE;

    /**
     * The total size, in bytes, of the started messages, each counted with the size it had when
     * its first fragment was produced ({@link Item#startedBytes}).
     */
    private long startedMessageBytes;

    /**
     * The number of started messages: messages that have produced a fragment but not their
     * ending fragment, and are still enqueued.
     */
    private int startedMessages;

    /**
     * Creates an empty send queue.
     *
     * @param maxPayloadBytes the maximum payload size of a fragment, in bytes
     * @param options         the socket options
     * @param events          the sink that receives generated events
     */
    public SendQueue(int maxPayloadBytes, SctpOptions options, EventSink events) {
        this.enableMessageInterleaving = false;
        this.defaultPriority = options.defaultStreamPriority();
        this.defaultLowBufferedAmountLowThreshold =
                options.defaultStreamBufferedAmountLowThreshold();
        this.bufferedAmount = new ThresholdWatcher(
                options.totalBufferedAmountLowThreshold(),
                () -> events.add(new SocketEvent.TotalBufferedAmountLow()));
        this.currentMessageId = new OutgoingMessageId(0);
        this.streams = new LinkedHashMap<>();
        this.directory = new OutgoingStream[DIRECTORY_PAGES][];
        this.scheduler = new StreamScheduler(maxPayloadBytes);
        this.events = events;
    }

    private static void addLifecycleEvents(EventSink events, LifecycleId lifecycleId) {
        if (lifecycleId != null) {
            events.add(new SocketEvent.Lifecycle.Expired(lifecycleId));
            events.add(new SocketEvent.Lifecycle.End(lifecycleId));
        }
    }

    /**
     * Enables or disables message interleaving (RFC 8260), which affects how streams are
     * scheduled: weighted fair queuing per fragment when enabled, on message boundaries
     * otherwise.
     *
     * @param enable whether to enable message interleaving
     */
    public void enableMessageInterleaving(boolean enable) {
        if (enable != enableMessageInterleaving) {
            enableMessageInterleaving = enable;
            // The stream scheduler needs to recalculate the next virtual time for every stream.
            for (var entry : streams.entrySet()) {
                var stream = entry.getValue();
                scheduler.setBytesRemaining(
                        entry.getKey(),
                        nextSchedulerBytes(stream),
                        stream.priority, enableMessageInterleaving);
            }
        }
    }

    /**
     * Limits how many messages are started at once while message interleaving (RFC 8260) is
     * enabled, given the receiver window the peer announced in its INIT or INIT-ACK chunk.
     *
     * <p>With interleaving, the fragments of messages on different streams are produced in turn,
     * so every message enqueued at the same time is partially sent at once. The receiver must hold
     * the fragments of every partially received message until the message is complete, so once
     * the started messages are larger together than its reassembly buffer no message can complete
     * and the buffer stays full: the receiver can only abort the association (RFC 9260 lets it
     * renege on gap-acknowledged data only, and in-order fragments are cumulatively
     * acknowledged). A new message is therefore started only while the started messages, the new
     * one included, fit in half of the announced window; the other half covers the fragments in
     * flight and the assembled messages the reader has not taken yet. A message is always started
     * when no other is, so a message larger than the limit is still sent, alone, as it would be
     * without interleaving. A message that fits the fragment being produced is sent whatever the
     * limit: it is complete on arrival, so it never waits in the reassembly buffer.
     *
     * @param peerReceiveWindow the receiver window the peer announced at association setup, in
     *                          bytes, as an unsigned value
     */
    public void limitInterleavedMessages(long peerReceiveWindow) {
        startedMessageBudget = Math.max(1, peerReceiveWindow / 2);
    }

    /**
     * Returns the most bytes a message that is not started may have to produce its first fragment
     * under the started message limit of {@link #limitInterleavedMessages(long)}: a started message
     * always may produce, and a new message may when no message is started or the started messages
     * and the new one fit in the limit. The scheduler compares the allowance with the byte count it
     * was given ({@link #schedulerBytes(Item)}), which counts an unfinished streaming message with
     * one byte more than it holds.
     *
     * @return the allowance, in bytes, or {@link Long#MAX_VALUE} for no limit
     */
    private long newMessageAllowance() {
        if (!enableMessageInterleaving || startedMessages == 0) {
            return Long.MAX_VALUE;
        }
        return startedMessageBudget - startedMessageBytes;
    }

    /**
     * Counts an item as started, with its size when its first fragment is produced.
     *
     * @param item the item whose first, non-ending fragment is being produced
     */
    private void markStarted(Item item) {
        item.startedBytes = Math.max(1, (long) item.remainingOffset + item.remainingSize);
        startedMessageBytes += item.startedBytes;
        startedMessages++;
        scheduler.setStarted(item.message.streamId(), true);
    }

    /**
     * Stops counting an item as started, if it was: called when it produces its ending fragment,
     * is removed from the queue, or is rewound.
     *
     * @param item the item that ends, leaves the queue or is rewound
     */
    private void clearStarted(Item item) {
        if (item.startedBytes != 0) {
            startedMessageBytes -= item.startedBytes;
            startedMessages--;
            item.startedBytes = 0;
            scheduler.setStarted(item.message.streamId(), false);
        }
    }

    /**
     * Returns the byte count to report to the scheduler for the head item of a stream, or zero
     * when the stream has no items (which deactivates the stream).
     *
     * @param stream the stream whose head item is scheduled
     * @return the byte count to report to the scheduler
     */
    private static int nextSchedulerBytes(OutgoingStream stream) {
        var item = stream.items.peekFirst();
        return item == null ? 0 : schedulerBytes(item);
    }

    /**
     * Returns the byte count to report to the scheduler for an item: the remaining payload size
     * for regular and finished streaming messages, and one extra phantom byte for unfinished
     * streaming messages. The phantom byte keeps the stream active (and, without message
     * interleaving, pinned as the scheduler's current stream) even when every pushed byte has
     * been produced, so that fragments of another message can never be interleaved into the
     * unfinished message.
     *
     * @param item the item to schedule
     * @return the byte count to report to the scheduler
     */
    private static int schedulerBytes(Item item) {
        return item.streaming == null || item.streaming.finished
                ? item.remainingSize
                : item.remainingSize + 1;
    }

    /**
     * Picks the stream to produce the next fragment from and accepts the scheduler's proposal
     * for it, dropping the expired messages it meets on the way.
     *
     * @return the stream, whose fragment size is left in {@link #producedBytes}, or {@code null}
     *         if nothing can be produced, or if it dropped a message that had produced
     *         fragments, which must be abandoned before anything else takes a TSN
     */
    private StreamId getStreamToProduceFrom(SocketTime now, int maxSize) {
        while (true) {
            // While the started messages fill the limit, the scheduler proposes a started message
            // or a new one that fits. A new message that fits this fragment is sent whole, with its
            // beginning and its end, so the receiver never holds a part of it: it is proposed
            // whatever the limit, or a short message would wait for a long one on another stream.
            var allowance = newMessageAllowance();
            var streamId = scheduler.peekStream(maxSize, Math.max(allowance, maxSize));
            if (streamId == null) {
                return null;
            }
            var stream = streams.get(streamId);
            var item = stream.items.getFirst();
            if (item.streaming != null && !item.streaming.finished && item.remainingOffset == 0
                    && schedulerBytes(item) > allowance) {
                // An unfinished streaming message never ends with its first fragment, so it is
                // started only within the limit.
                streamId = scheduler.peekStream(maxSize, allowance);
                if (streamId == null) {
                    return null;
                }
                stream = streams.get(streamId);
                item = stream.items.getFirst();
            }
            if (item.attributes.expiresAt().compareTo(now) <= 0) {
                // Oops, this entire message has already expired. Try the next one.
                bufferedAmount.subtract(item.remainingSize);
                stream.bufferedAmount.subtract(item.remainingSize);
                addLifecycleEvents(events, item.attributes.lifecycleId());
                if (item.mid != null) {
                    // The receiver holds this message's produced fragments but will never get
                    // its ending fragment: hand its wire identity to the caller so the message is
                    // abandoned through the partial-reliability machinery (FORWARD-TSN).
                    expiredStartedMessages.add(new ExpiredMessage(
                            item.messageId,
                            new StreamKey(item.attributes.unordered(), streamId),
                            item.ssn != null ? item.ssn : new StreamSequenceNumber(0),
                            item.mid));
                }
                markStreamingRemoved(item);
                clearStarted(item);
                stream.items.pollFirst();
                if (stream.pauseState == PauseState.PENDING) {
                    // The reset was waiting for this part sent message to end: it never will, so
                    // the stream is now ready to be reset.
                    stream.pauseState = PauseState.PAUSED;
                    scheduler.setBytesRemaining(streamId, 0, stream.priority, enableMessageInterleaving);
                } else {
                    scheduler.setBytesRemaining(
                            streamId,
                            nextSchedulerBytes(stream),
                            stream.priority, enableMessageInterleaving);
                }
                if (item.mid != null) {
                    // The caller abandons this message with a placeholder end taking the next
                    // TSN: produce nothing more until it has. Without message interleaving, RFC
                    // 9260 section 6.9 gives a message's DATA fragments consecutive TSNs, so that
                    // TSN would otherwise fall inside the fragments of the next message. With
                    // interleaving, a later message of the same stream would take a TSN before
                    // the placeholder, and a FORWARD-TSN skipping the placeholder together with a
                    // later abandoned message would also skip that message, which is not abandoned.
                    return null;
                }
                continue;
            }
            var bytes = scheduler.peekedBytes();
            if (item.streaming != null && !item.streaming.finished) {
                var available = item.remainingSize;
                if (available == 0) {
                    if (item.remainingOffset == 0) {
                        // The streaming message has not produced its first fragment yet, so
                        // nothing binds the stream: deactivate it and let other streams produce.
                        // The stream is reactivated when bytes are pushed.
                        scheduler.setBytesRemaining(
                                streamId, 0, stream.priority, enableMessageInterleaving);
                        continue;
                    }
                    // The streaming message is starved mid-production. Without message
                    // interleaving, fragments of other messages must not be interleaved into it,
                    // so nothing at all can be produced until more bytes are pushed. With
                    // interleaving that restriction does not exist, but the same conservative
                    // stall is applied for uniformity: it only costs throughput while the
                    // producer of the streaming message is slower than the network.
                    return null;
                }
                // The scheduler may propose the phantom byte: clamp to the pushed bytes.
                bytes = Math.min(bytes, available);
            }
            scheduler.accept(streamId, bytes);
            producedBytes = bytes;
            return streamId;
        }
    }

    /**
     * Removes and returns the messages, regular or streaming, that expired after producing at
     * least one fragment but not their ending fragment, so that the caller can abandon them
     * through the partial-reliability machinery of the retransmission queue with the wire
     * identity their first fragment was produced with.
     *
     * @return the expired started messages, or an empty list
     */
    public List<ExpiredMessage> takeExpiredStartedMessages() {
        if (expiredStartedMessages.isEmpty()) {
            return List.of();
        }
        var taken = List.copyOf(expiredStartedMessages);
        expiredStartedMessages.clear();
        return taken;
    }

    /**
     * A message that expired in the send queue after producing at least one fragment but not its
     * ending fragment, identified as its fragments were sent on the wire.
     *
     * @param messageId the internal identifier of the message
     * @param streamKey the stream key (unordered flag and stream) the fragments were sent with
     * @param ssn       the Stream Sequence Number the fragments were sent with (zero for unordered
     *                  messages)
     * @param mid       the Message ID (MID) the fragments were sent with
     */
    public record ExpiredMessage(
            OutgoingMessageId messageId,
            StreamKey streamKey,
            StreamSequenceNumber ssn,
            MessageId mid) {
    }

    /**
     * Marks the streaming state of an item that is being removed from its stream's queue, so
     * that pushes through its handle are rejected from now on.
     *
     * @param item the item being removed
     */
    private void markStreamingRemoved(Item item) {
        if (item.streaming != null && item.streaming.deactivate(StreamingMessage.State.REMOVED)) {
            activeStreamingCount--;
        }
    }

    /**
     * Returns the work the stream scheduler has done since the queue was created, in streams it
     * visited, so tests can bound the cost of scheduling a chunk.
     *
     * @return the number of streams the scheduler visited
     */
    long schedulerSteps() {
        return scheduler.steps();
    }

    /**
     * Returns whether there is data that could be produced.
     *
     * @return true if a call to {@link #produce(SocketTime, int)} could return data
     */
    public boolean hasDataToSend() {
        return scheduler.hasActiveStreams();
    }

    /**
     * Returns the stream with the given identifier, creating it with the default priority and
     * low threshold when it does not exist yet.
     *
     * @param streamId the stream identifier
     * @return the stream
     */
    private OutgoingStream streamOf(StreamId streamId) {
        var stream = streams.get(streamId);
        if (stream == null) {
            stream = makeStream(streamId, defaultPriority, defaultLowBufferedAmountLowThreshold);
            putStream(streamId, stream);
        }
        return stream;
    }

    /**
     * Stores a stream in {@link #streams} and publishes it in {@link #directory}.
     *
     * @param streamId the stream identifier
     * @param stream   the stream
     */
    private void putStream(StreamId streamId, OutgoingStream stream) {
        streams.put(streamId, stream);
        var id = streamId.value();
        var page = directory[id >>> 8];
        if (page == null) {
            page = new OutgoingStream[DIRECTORY_PAGES];
            DIRECTORY_SLOT.setRelease(page, id & 0xFF, stream);
            DIRECTORY_PAGE.setRelease(directory, id >>> 8, page);
        } else {
            DIRECTORY_SLOT.setRelease(page, id & 0xFF, stream);
        }
    }

    private OutgoingStream makeStream(StreamId streamId, int priority, int lowThreshold) {
        return new OutgoingStream(priority, lowThreshold,
                () -> events.add(new SocketEvent.BufferedAmountLow(streamId)));
    }

    // A message without a lifetime is reliable: it never expires, however long it waits
    private static SocketTime expiresAt(SocketTime now, SendOptions sendOptions) {
        var lifetime = sendOptions.lifetime();
        return lifetime.isPresent() ? now.plus(lifetime.get()).plus(Duration.ofMillis(1)) : SocketTime.infiniteFuture();
    }

    /**
     * Adds a message to be sent.
     *
     * @param now         the current time
     * @param message     the message to send
     * @param sendOptions the options of the message
     */
    public void add(SocketTime now, Message message, SendOptions sendOptions) {
        var attributes = new MessageAttributes(
                sendOptions.unordered(),
                sendOptions.maxRetransmissions().orElse(0xFFFF),
                expiresAt(now, sendOptions),
                sendOptions.lifecycleId().orElse(null));
        var streamId = message.streamId();
        var stream = streamOf(streamId);
        var messageId = currentMessageId;
        currentMessageId = currentMessageId.plus(1);
        stream.bufferedAmount.add(message.payload().remaining());
        bufferedAmount.add(message.payload().remaining());
        stream.items.addLast(new Item(messageId, message, attributes));
        if ((stream.pauseState == PauseState.NOT_PAUSED
                || stream.pauseState == PauseState.PENDING)
                && stream.items.size() == 1) {
            scheduler.setBytesRemaining(
                    streamId, stream.items.getFirst().remainingSize, stream.priority, enableMessageInterleaving);
        }
    }

    /**
     * Adds a streaming message to be sent: a message whose payload is not known upfront but is
     * pushed incrementally with {@link #pushStreaming(StreamingMessage, byte[])} and completed
     * with {@link #finishStreaming(StreamingMessage, byte[])}. Fragments are produced as bytes
     * become available, so the memory held by the queue stays bounded by the push rate instead of
     * the message size.
     *
     * <p>While the message has produced at least one fragment and is not finished, no fragment of
     * any other message is produced (fragments of a message must be contiguous on the wire when
     * message interleaving is not negotiated). A streaming message that fails mid-production can
     * only be recovered from by abandoning it through the partial-reliability machinery, which is
     * why callers must ensure the peer supports RFC 3758 before using streaming messages.
     *
     * @param now             the current time
     * @param streamId        the stream to send the message on
     * @param payloadProtocol the payload protocol identifier of the message
     * @param sendOptions     the options of the message (a lifecycle id, if set, reports the
     *                        message's lifecycle events as usual)
     * @return the handle used to push payload bytes into the message
     */
    public StreamingMessage addStreaming(SocketTime now, StreamId streamId,
                                         PayloadProtocolId payloadProtocol, SendOptions sendOptions) {
        var attributes = new MessageAttributes(
                sendOptions.unordered(),
                sendOptions.maxRetransmissions().orElse(0xFFFF),
                expiresAt(now, sendOptions),
                sendOptions.lifecycleId().orElse(null));
        var stream = streamOf(streamId);
        var messageId = currentMessageId;
        currentMessageId = currentMessageId.plus(1);
        var handle = new StreamingMessage(streamId, messageId);
        var item = new Item(
                messageId,
                new Message(streamId, payloadProtocol, ByteBuffer.allocate(0)),
                attributes,
                handle);
        handle.item = item;
        stream.items.addLast(item);
        activeStreamingCount++;
        if ((stream.pauseState == PauseState.NOT_PAUSED
                || stream.pauseState == PauseState.PENDING)
                && stream.items.size() == 1) {
            scheduler.setBytesRemaining(
                    streamId, schedulerBytes(item), stream.priority, enableMessageInterleaving);
        }
        return handle;
    }

    /**
     * Appends payload bytes to a streaming message. The bytes are taken over by the queue and
     * must not be modified by the caller afterwards.
     *
     * @param handle the handle returned by
     *               {@link #addStreaming(SocketTime, StreamId, PayloadProtocolId, SendOptions)}
     * @param chunk  the bytes to append; taken over by the queue
     * @return true if the bytes were accepted, false if the message is no longer enqueued
     *         (finished, expired, discarded or abandoned) and the bytes were dropped
     */
    public boolean pushStreaming(StreamingMessage handle, byte[] chunk) {
        if (handle.state != StreamingMessage.State.ACTIVE || handle.finished
                || chunk.length == 0) {
            return handle.state == StreamingMessage.State.ACTIVE && !handle.finished;
        }
        appendStreamingBytes(handle, chunk);
        return true;
    }

    /**
     * Completes a streaming message with its final payload bytes: the last fragment produced from
     * {@code finalChunk} carries the "ending" flag that lets the receiver assemble the message.
     *
     * @param handle     the handle returned by
     *                   {@link #addStreaming(SocketTime, StreamId, PayloadProtocolId, SendOptions)}
     * @param finalChunk the final bytes of the message; taken over by the queue and must not be
     *                   empty, as a fragment must carry at least one payload byte
     * @return true if the message was completed, false if the message is no longer enqueued
     * @throws IllegalArgumentException if {@code finalChunk} is empty
     */
    public boolean finishStreaming(StreamingMessage handle, byte[] finalChunk) {
        if (finalChunk.length == 0) {
            throw new IllegalArgumentException("the final chunk of a streaming message must not be empty");
        }
        if (handle.state != StreamingMessage.State.ACTIVE || handle.finished) {
            return false;
        }
        handle.finished = true;
        appendStreamingBytes(handle, finalChunk);
        return true;
    }

    private void appendStreamingBytes(StreamingMessage handle, byte[] chunk) {
        handle.segments.addLast(chunk);
        handle.totalPushedBytes += chunk.length;
        var item = handle.item;
        item.remainingSize += chunk.length;
        var stream = streams.get(handle.streamId);
        stream.bufferedAmount.add(chunk.length);
        bufferedAmount.add(chunk.length);
        if (stream.items.peekFirst() == item
                && (stream.pauseState == PauseState.NOT_PAUSED
                        || stream.pauseState == PauseState.PENDING)) {
            scheduler.setBytesRemaining(
                    handle.streamId, schedulerBytes(item), stream.priority, enableMessageInterleaving);
        }
    }

    /**
     * Abandons a streaming message, removing it from the queue wherever it is. Does nothing if
     * the message already completed or was already removed. Note that fragments already handed to
     * the retransmission queue are not touched: the caller abandons those through the
     * partial-reliability machinery of the retransmission queue.
     *
     * @param handle the handle of the message to abandon
     */
    public void abandonStreaming(StreamingMessage handle) {
        if (handle.state != StreamingMessage.State.ACTIVE) {
            return;
        }
        var item = handle.item;
        var stream = streams.get(handle.streamId);
        var wasHead = stream.items.peekFirst() == item;
        stream.items.remove(item);
        stream.bufferedAmount.subtract(item.remainingSize);
        bufferedAmount.subtract(item.remainingSize);
        addLifecycleEvents(events, item.attributes.lifecycleId());
        markStreamingRemoved(item);
        clearStarted(item);
        if (wasHead) {
            if (stream.pauseState == PauseState.PENDING) {
                stream.pauseState = PauseState.PAUSED;
                scheduler.setBytesRemaining(
                        handle.streamId, 0, stream.priority, enableMessageInterleaving);
            } else {
                scheduler.setBytesRemaining(
                        handle.streamId,
                        nextSchedulerBytes(stream),
                        stream.priority, enableMessageInterleaving);
            }
        }
    }

    /**
     * Produces the next fragment of data to send, at most {@code maxSize} payload bytes.
     *
     * @param now     the current time
     * @param maxSize the maximum payload size of the produced fragment, in bytes
     * @return the produced fragment, or {@code null} if there is nothing to send, or if a
     *         message that had produced fragments expired and must first be abandoned with the
     *         messages {@link #takeExpiredStartedMessages()} returns
     */
    public DataToSend produce(SocketTime now, int maxSize) {
        var streamId = getStreamToProduceFrom(now, maxSize);
        if (streamId == null) {
            return null;
        }
        var size = producedBytes;

        var stream = streams.get(streamId);
        var item = stream.items.getFirst();
        if (item.mid == null) {
            if (item.attributes.unordered()) {
                item.mid = stream.nextUnorderedMid;
                stream.nextUnorderedMid = stream.nextUnorderedMid.plus(1);
            } else {
                item.mid = stream.nextOrderedMid;
                stream.nextOrderedMid = stream.nextOrderedMid.plus(1);
                item.ssn = stream.nextSsn;
                stream.nextSsn = stream.nextSsn.plus(1);
            }
        }
        var isBeginning = item.remainingOffset == 0;
        var isEnd = size == item.remainingSize
                && (item.streaming == null || item.streaming.finished);
        var fsn = item.currentFsn;
        var lifecycleId = isEnd ? item.attributes.lifecycleId() : null;
        if (isEnd) {
            clearStarted(item);
        } else if (isBeginning) {
            markStarted(item);
        }
        item.currentFsn = item.currentFsn.plus(1);
        byte[] payload;
        int payloadOffset;
        if (item.streaming != null) {
            payload = item.streaming.takeBytes(size);
            payloadOffset = 0;
        } else {
            var messagePayload = item.message.payload();
            // A heap payload is referenced, every fragment a range of the message's own array:
            // DataFragment is immutable and Message payload ownership is documented as transferred
            // to the socket on send. A read-only or direct buffer takes the one owned copy that
            // reliable delivery requires, through a bulk absolute get that never mutates the
            // buffer's position or limit.
            if (messagePayload.hasArray()) {
                payload = messagePayload.array();
                payloadOffset = messagePayload.arrayOffset() + messagePayload.position()
                        + item.remainingOffset;
            } else {
                payload = new byte[size];
                payloadOffset = 0;
                messagePayload.get(messagePayload.position() + item.remainingOffset, payload, 0, size);
            }
        }
        bufferedAmount.subtract(size);
        stream.bufferedAmount.subtract(size);

        var streamKey = new StreamKey(item.attributes.unordered(), streamId);
        var ssn = item.ssn != null ? item.ssn : new StreamSequenceNumber(0);
        if (item.streaming != null && !item.streaming.produced) {
            // Capture the message's wire identity, so that the message can be abandoned through
            // the partial-reliability machinery even after all its produced fragments were acked.
            item.streaming.produced = true;
            item.streaming.streamKey = streamKey;
            item.streaming.ssn = ssn;
            item.streaming.mid = item.mid;
        }
        var data = new DataFragment(
                streamKey,
                ssn,
                item.mid,
                fsn,
                item.message.payloadProtocol(),
                payload,
                payloadOffset,
                size,
                isBeginning,
                isEnd);

        var dataToSend = new DataToSend(
                item.messageId,
                data,
                item.attributes.maxRetransmissions(),
                item.attributes.expiresAt(),
                lifecycleId);
        if (isEnd) {
            if (item.streaming != null
                    && item.streaming.deactivate(StreamingMessage.State.COMPLETED)) {
                activeStreamingCount--;
            }
            stream.items.pollFirst();

            if (stream.pauseState == PauseState.PENDING) {
                stream.pauseState = PauseState.PAUSED;
            }

            var bytesNext = stream.pauseState == PauseState.PAUSED
                    ? 0
                    : nextSchedulerBytes(stream);
            scheduler.setBytesRemaining(streamId, bytesNext, stream.priority, enableMessageInterleaving);
        } else {
            item.remainingOffset += size;
            item.remainingSize -= size;
        }
        return dataToSend;
    }

    /**
     * Discards the partially sent message identified by the provided stream and message id, if
     * it's still the stream's current message. Used when a partially sent message is abandoned.
     *
     * @param streamId  the stream the message was sent on
     * @param messageId the id of the message to discard
     */
    public void discard(StreamId streamId, OutgoingMessageId messageId) {
        var stream = streams.get(streamId);
        if (stream == null) {
            return;
        }
        var item = stream.items.peekFirst();
        if (item == null) {
            return;
        }
        if (!item.messageId.equals(messageId)) {
            return;
        }
        bufferedAmount.subtract(item.remainingSize);
        stream.bufferedAmount.subtract(item.remainingSize);
        addLifecycleEvents(events, item.attributes.lifecycleId());
        markStreamingRemoved(item);
        clearStarted(item);
        stream.items.pollFirst();

        if (stream.pauseState == PauseState.PENDING) {
            stream.pauseState = PauseState.PAUSED;
            scheduler.setBytesRemaining(streamId, 0, stream.priority, enableMessageInterleaving);
        } else {
            scheduler.setBytesRemaining(
                    streamId,
                    nextSchedulerBytes(stream),
                    stream.priority, enableMessageInterleaving);
        }
    }

    /**
     * Prepares a stream to be reset by pausing it, discarding all enqueued messages that haven't
     * been partially sent.
     *
     * @param streamId the stream to prepare for reset
     */
    public void prepareResetStream(StreamId streamId) {
        var stream = streamOf(streamId);
        if (stream.pauseState != PauseState.NOT_PAUSED) {
            // Already in progress.
            return;
        }
        var hadPendingItems = !stream.items.isEmpty();

        // From <https://datatracker.ietf.org/doc/html/rfc8831#section-6.7>:
        //
        //   Closing of a data channel MUST be signaled by resetting the corresponding outgoing
        //   streams [RFC6525]. This means that if one side decides to close the data channel, it
        //   resets the corresponding outgoing stream. When the peer sees that an incoming stream
        //   was reset, it also resets its corresponding outgoing stream. [...]
        //
        //   [RFC6525] also guarantees that all the messages are delivered (or abandoned) before the
        //   stream is reset.
        //
        // A stream is paused when it's about to be reset. In this implementation, it will throw
        // away all non-partially send messages: they will be abandoned as noted above. This is
        // subject to change. It will however not discard any partially sent messages, only whole
        // messages. Partially delivered messages (at the time of receiving a Stream Reset command)
        // will always deliver all the fragments before actually resetting the stream.
        var iterator = stream.items.iterator();
        while (iterator.hasNext()) {
            var item = iterator.next();
            if (item.remainingOffset == 0) {
                stream.bufferedAmount.subtract(item.remainingSize);
                bufferedAmount.subtract(item.remainingSize);
                addLifecycleEvents(events, item.attributes.lifecycleId());
                markStreamingRemoved(item);
                clearStarted(item);
                iterator.remove();
            }
        }
        if (stream.items.isEmpty()) {
            stream.pauseState = PauseState.PAUSED;
            if (hadPendingItems) {
                scheduler.setBytesRemaining(streamId, 0, stream.priority, enableMessageInterleaving);
            }
        } else {
            stream.pauseState = PauseState.PENDING;
        }
    }

    /**
     * Returns whether any stream is fully paused and ready to be reset.
     *
     * @return true if any stream is ready to be reset
     */
    public boolean hasStreamsReadyToBeReset() {
        for (var stream : streams.values()) {
            if (stream.pauseState == PauseState.PAUSED) {
                return true;
            }
        }
        return false;
    }

    /**
     * Removes and returns the streams that are ready to be reset, transitioning them to the
     * resetting state.
     *
     * @return the streams ready to be reset
     */
    public List<StreamId> takeStreamsReadyToReset() {
        return takeStreamsReadyToReset(Integer.MAX_VALUE);
    }

    /**
     * Removes and returns at most {@code max} of the streams that are ready to be reset,
     * transitioning them to the resetting state; the others stay ready for a later request.
     *
     * @param max the most streams to take, positive
     * @return the streams taken
     */
    public List<StreamId> takeStreamsReadyToReset(int max) {
        var ready = new ArrayList<StreamId>();
        for (var entry : streams.entrySet()) {
            if (ready.size() >= max) {
                break;
            }
            var stream = entry.getValue();
            if (stream.pauseState == PauseState.PAUSED) {
                stream.pauseState = PauseState.RESETTING;
                ready.add(entry.getKey());
            }
        }
        return ready;
    }

    /**
     * Commits the pending stream resets: the resetting streams are resumed with their message
     * counters (MIDs and SSN) reset to zero. Called when the peer has accepted the reset request.
     */
    public void commitResetStreams() {
        for (var entry : streams.entrySet()) {
            var stream = entry.getValue();
            if (stream.pauseState == PauseState.RESETTING) {
                stream.pauseState = PauseState.NOT_PAUSED;
                stream.nextOrderedMid = new MessageId(0);
                stream.nextUnorderedMid = new MessageId(0);
                stream.nextSsn = new StreamSequenceNumber(0);
                var item = stream.items.peekFirst();
                if (item != null) {
                    scheduler.setBytesRemaining(
                            entry.getKey(), schedulerBytes(item), stream.priority, enableMessageInterleaving);
                }
            }
        }
    }

    /**
     * Rolls back the pending stream resets: the resetting streams are resumed with their message
     * counters (MIDs and SSN) untouched. Called when the peer has rejected the reset request.
     */
    public void rollbackResetStreams() {
        for (var entry : streams.entrySet()) {
            var stream = entry.getValue();
            if (stream.pauseState == PauseState.RESETTING) {
                stream.pauseState = PauseState.NOT_PAUSED;
                var item = stream.items.peekFirst();
                if (item != null) {
                    scheduler.setBytesRemaining(
                            entry.getKey(), schedulerBytes(item), stream.priority, enableMessageInterleaving);
                }
            }
        }
    }

    /**
     * Resets all streams: pause states and message counters (MIDs and SSN) are cleared, and
     * partially sent messages are rewound so that they are produced from the beginning again.
     * Used when the connection is restarted.
     */
    public void reset() {
        for (var entry : streams.entrySet()) {
            var stream = entry.getValue();
            stream.pauseState = PauseState.NOT_PAUSED;
            stream.nextOrderedMid = new MessageId(0);
            stream.nextUnorderedMid = new MessageId(0);
            stream.nextSsn = new StreamSequenceNumber(0);
            // Streaming messages cannot be rewound: their produced fragments were consumed from
            // the pushed byte segments and cannot be replayed from the beginning. Drop them; the
            // producer observes the removal through its handle and stops.
            var droppedStreaming = false;
            var iterator = stream.items.iterator();
            while (iterator.hasNext()) {
                var streamingItem = iterator.next();
                if (streamingItem.streaming != null) {
                    stream.bufferedAmount.subtract(streamingItem.remainingSize);
                    bufferedAmount.subtract(streamingItem.remainingSize);
                    addLifecycleEvents(events, streamingItem.attributes.lifecycleId());
                    markStreamingRemoved(streamingItem);
                    clearStarted(streamingItem);
                    iterator.remove();
                    droppedStreaming = true;
                }
            }
            var item = stream.items.peekFirst();
            if (item != null) {
                var itemSize = item.message.payload().remaining();
                bufferedAmount.add(itemSize - item.remainingSize);
                stream.bufferedAmount.add(itemSize - item.remainingSize);
                clearStarted(item);
                item.remainingOffset = 0;
                item.remainingSize = itemSize;
                scheduler.setBytesRemaining(entry.getKey(), itemSize, stream.priority, enableMessageInterleaving);
            } else if (droppedStreaming) {
                // The stream may have been active for a dropped streaming item: deactivate it.
                scheduler.setBytesRemaining(entry.getKey(), 0, stream.priority, enableMessageInterleaving);
            }
        }
    }

    /**
     * Returns the number of enqueued payload bytes on the provided stream.
     *
     * @param streamId the stream to query
     * @return the buffered amount, in bytes
     */
    public int bufferedAmount(StreamId streamId) {
        var stream = streams.get(streamId);
        return stream == null ? 0 : stream.bufferedAmount.value();
    }

    /**
     * Returns the total number of enqueued payload bytes, for all streams.
     *
     * @return the total buffered amount, in bytes
     */
    public int totalBufferedAmount() {
        return bufferedAmount.value();
    }

    /**
     * Returns the number of enqueued payload bytes on the provided stream as
     * {@link #bufferedAmount(StreamId)} does, from any thread: the value the thread that owns the
     * queue last stored, never a value it was changing.
     *
     * @param streamId the stream to query
     * @return the buffered amount, in bytes
     */
    public int publishedBufferedAmount(StreamId streamId) {
        var id = streamId.value();
        var page = (OutgoingStream[]) DIRECTORY_PAGE.getAcquire(directory, id >>> 8);
        if (page == null) {
            return 0;
        }
        var stream = (OutgoingStream) DIRECTORY_SLOT.getAcquire(page, id & 0xFF);
        return stream == null ? 0 : stream.bufferedAmount.published();
    }

    /**
     * Returns the total number of enqueued payload bytes as {@link #totalBufferedAmount()} does,
     * from any thread: the value the thread that owns the queue last stored.
     *
     * @return the total buffered amount, in bytes
     */
    public int publishedTotalBufferedAmount() {
        return bufferedAmount.published();
    }

    /**
     * Returns the buffered-amount-low threshold of the provided stream.
     *
     * @param streamId the stream to query
     * @return the threshold, in bytes
     */
    public int bufferedAmountLowThreshold(StreamId streamId) {
        var stream = streams.get(streamId);
        return stream == null
                ? defaultLowBufferedAmountLowThreshold
                : stream.bufferedAmount.lowThreshold();
    }

    /**
     * Sets the buffered-amount-low threshold of the provided stream, which may generate a
     * {@link SocketEvent.BufferedAmountLow} event if the new threshold reaches (or passes) the
     * stream's buffered amount.
     *
     * @param streamId  the stream to update
     * @param threshold the new threshold, in bytes
     */
    public void setBufferedAmountLowThreshold(StreamId streamId, int threshold) {
        var stream = streamOf(streamId);
        stream.bufferedAmount.setLowThreshold(threshold);
    }

    /**
     * Sets the priority of the provided stream.
     *
     * @param streamId the stream to update
     * @param priority the new priority (an unsigned 16-bit value)
     * @throws IllegalArgumentException if {@code priority} is outside the unsigned 16-bit range
     */
    public void setPriority(StreamId streamId, int priority) {
        if (priority < 0 || priority > 0xFFFF) {
            throw new IllegalArgumentException(
                    "priority must be an unsigned 16-bit integer: " + priority);
        }
        var stream = streamOf(streamId);
        stream.priority = priority;
    }

    /**
     * Returns the priority of the provided stream.
     *
     * @param streamId the stream to query
     * @return the stream's priority (an unsigned 16-bit value)
     */
    public int priority(StreamId streamId) {
        var stream = streams.get(streamId);
        return stream == null ? defaultPriority : stream.priority;
    }

    /**
     * Returns whether this queue is ready for handover.
     *
     * @return {@link HandoverReadiness#READY} if the queue is empty and no streaming message is
     *         enqueued, {@link HandoverReadiness#SEND_QUEUE_NOT_EMPTY} otherwise
     */
    public HandoverReadiness handoverReadiness() {
        return totalBufferedAmount() == 0 && activeStreamingCount == 0
                ? HandoverReadiness.READY
                : HandoverReadiness.SEND_QUEUE_NOT_EMPTY;
    }

    /**
     * Contributes this queue's outgoing stream counters to a handover state snapshot. As
     * {@link SuspendedAssociation} is immutable, this returns an updated copy of the provided state
     * instead of mutating it.
     *
     * @param state the handover state to contribute to
     * @return a copy of the provided state with the outgoing stream states filled in
     */
    public SuspendedAssociation addToHandoverState(SuspendedAssociation state) {
        var outgoingStreams = new ArrayList<SuspendedAssociation.OutgoingStream>();
        for (var entry : streams.entrySet()) {
            var stream = entry.getValue();
            outgoingStreams.add(new SuspendedAssociation.OutgoingStream(
                    entry.getKey().value(),
                    stream.nextSsn.value(),
                    Integer.toUnsignedLong(stream.nextUnorderedMid.value()),
                    Integer.toUnsignedLong(stream.nextOrderedMid.value()),
                    stream.priority));
        }
        var tx = state.transmission();
        var newTx = new SuspendedAssociation.Transmission(
                tx.nextTsn(),
                tx.nextResetReqSn(),
                tx.cwnd(),
                tx.advertisedReceiverWindow(),
                tx.ssthresh(),
                tx.partialBytesAcked(),
                outgoingStreams);
        return new SuspendedAssociation(
                state.socketState(),
                state.myVerificationTag(),
                state.myInitialTsn(),
                state.peerVerificationTag(),
                state.peerInitialTsn(),
                state.tieTag(),
                state.capabilities(),
                newTx,
                state.receive());
    }

    /**
     * Restores this queue's outgoing stream counters from a handover state snapshot.
     *
     * @param state the handover state to restore from
     */
    public void restoreFromState(SuspendedAssociation state) {
        for (var s : state.transmission().streams()) {
            var streamId = new StreamId(s.id());
            var stream = makeStream(
                    streamId,
                    s.priority(),
                    defaultLowBufferedAmountLowThreshold);
            stream.nextSsn = new StreamSequenceNumber(s.nextSsn());
            stream.nextUnorderedMid = new MessageId((int) s.nextUnorderedMid());
            stream.nextOrderedMid = new MessageId((int) s.nextOrderedMid());
            putStream(streamId, stream);
        }
    }

    /**
     * Per-stream information.
     */
    private static final class OutgoingStream {
        int priority;
        PauseState pauseState;
        MessageId nextUnorderedMid;
        MessageId nextOrderedMid;
        StreamSequenceNumber nextSsn;
        final ThresholdWatcher bufferedAmount;
        final ArrayDeque<Item> items;

        OutgoingStream(int priority, int lowThreshold, Runnable lowCallback) {
            this.priority = priority;
            this.pauseState = PauseState.NOT_PAUSED;
            this.nextUnorderedMid = new MessageId(0);
            this.nextOrderedMid = new MessageId(0);
            this.nextSsn = new StreamSequenceNumber(0);
            this.bufferedAmount = new ThresholdWatcher(lowThreshold, lowCallback);
            this.items = new ArrayDeque<>();
        }
    }

    /**
     * An enqueued message and metadata.
     */
    private static final class Item {
        final OutgoingMessageId messageId;
        final Message message;
        final MessageAttributes attributes;

        /**
         * The streaming state of the message, or {@code null} for a regular message whose whole
         * payload is carried by {@link #message}. For a streaming item, {@link #remainingSize}
         * counts the pushed-but-unproduced bytes, and the payload bytes live in the handle's
         * segments while {@link #message} only carries the identifiers with an empty payload.
         */
        final StreamingMessage streaming;

        /**
         * The remaining payload offset to be sent when the message is fragmented.
         */
        int remainingOffset;

        /**
         * The remaining size of the payload to be sent when the message is fragmented.
         */
        int remainingSize;

        /**
         * The allocated Message ID, assigned when the first fragment is sent, or {@code null}
         * when not yet assigned.
         */
        MessageId mid;

        /**
         * The allocated Stream Sequence Number, assigned when the first fragment is sent, or
         * {@code null} when not yet assigned.
         */
        StreamSequenceNumber ssn;

        /**
         * The current Fragment Sequence Number, incremented for each fragment.
         */
        FragmentSequenceNumber currentFsn;

        /**
         * The size, in bytes, the message is counted with among the started messages of the
         * queue, or zero when it is not started (no fragment produced, or the ending fragment
         * produced).
         */
        long startedBytes;

        Item(OutgoingMessageId messageId, Message message, MessageAttributes attributes) {
            this(messageId, message, attributes, null);
        }

        Item(OutgoingMessageId messageId, Message message, MessageAttributes attributes,
             StreamingMessage streaming) {
            this.messageId = messageId;
            this.message = message;
            this.attributes = attributes;
            this.streaming = streaming;
            this.remainingOffset = 0;
            this.remainingSize = message.payload().remaining();
            this.mid = null;
            this.ssn = null;
            this.currentFsn = new FragmentSequenceNumber(0);
        }
    }

    /**
     * The handle of a streaming message: an enqueued outgoing message whose payload arrives
     * incrementally through {@link SendQueue#pushStreaming(StreamingMessage, byte[])} instead of
     * being known upfront.
     *
     * <p>Instances are created by
     * {@link SendQueue#addStreaming(SocketTime, StreamId, PayloadProtocolId, SendOptions)} and
     * must only be used with the queue that created them, under the same external
     * synchronization as the queue itself.
     */
    public static final class StreamingMessage {
        /**
         * The lifecycle of a streaming message within the queue.
         */
        enum State {
            /**
             * The message is enqueued: bytes can be pushed and fragments are produced from them.
             */
            ACTIVE,

            /**
             * Every byte of the finished message has been produced; the message left the queue.
             */
            COMPLETED,

            /**
             * The message was removed from the queue without completing: it was abandoned,
             * discarded, expired, or purged by a stream reset or connection restart.
             */
            REMOVED
        }

        private final StreamId streamId;
        private final OutgoingMessageId messageId;
        private final ArrayDeque<byte[]> segments;

        /**
         * The item that carries this message in the queue.
         */
        private Item item;

        /**
         * The read offset into the first segment; bytes before it were already produced.
         */
        private int firstSegmentOffset;

        /**
         * The total number of payload bytes pushed so far, including the final chunk.
         */
        private long totalPushedBytes;

        /**
         * Whether the final chunk has been pushed.
         */
        private boolean finished;

        /**
         * Whether at least one fragment has been produced (and handed to the retransmission
         * queue).
         */
        private boolean produced;

        private State state;

        /**
         * The message's wire identity, captured when the first fragment is produced, so that the
         * message can be abandoned through the partial-reliability machinery even after all its
         * produced fragments were acknowledged and dropped from the retransmission queue.
         */
        private StreamKey streamKey;
        private StreamSequenceNumber ssn;
        private MessageId mid;

        private StreamingMessage(StreamId streamId, OutgoingMessageId messageId) {
            this.streamId = streamId;
            this.messageId = messageId;
            this.segments = new ArrayDeque<>();
            this.state = State.ACTIVE;
        }

        /**
         * Consumes the next {@code size} bytes of pushed payload.
         *
         * @param size the number of bytes to consume; never more than the unproduced bytes
         * @return the consumed bytes
         */
        private byte[] takeBytes(int size) {
            var payload = new byte[size];
            var copied = 0;
            while (copied < size) {
                var segment = segments.peekFirst();
                var take = Math.min(size - copied, segment.length - firstSegmentOffset);
                System.arraycopy(segment, firstSegmentOffset, payload, copied, take);
                copied += take;
                firstSegmentOffset += take;
                if (firstSegmentOffset == segment.length) {
                    segments.pollFirst();
                    firstSegmentOffset = 0;
                }
            }
            return payload;
        }

        /**
         * Moves the message out of the {@link State#ACTIVE} state, once.
         *
         * @param newState the state to move to
         * @return true if the message was active and has now been deactivated
         */
        private boolean deactivate(State newState) {
            if (state != State.ACTIVE) {
                return false;
            }
            state = newState;
            segments.clear();
            return true;
        }

        /**
         * Returns the stream this message is sent on.
         *
         * @return the stream identifier
         */
        public StreamId streamId() {
            return streamId;
        }

        /**
         * Returns the internal identifier of this message, unique across the socket's lifetime.
         *
         * @return the outgoing message identifier
         */
        public OutgoingMessageId messageId() {
            return messageId;
        }

        /**
         * Returns the total number of payload bytes pushed so far.
         *
         * @return the pushed byte count
         */
        public long totalPushedBytes() {
            return totalPushedBytes;
        }

        /**
         * Returns the number of pushed payload bytes that have not been produced into fragments
         * yet: the memory this message currently holds inside the queue. Zero once the message
         * is no longer enqueued.
         *
         * @return the pushed-but-unproduced byte count
         */
        public int unproducedBytes() {
            return state == State.ACTIVE ? item.remainingSize : 0;
        }

        /**
         * Returns whether the message is still enqueued: neither completed nor removed.
         *
         * @return true if the message is still enqueued
         */
        public boolean isActive() {
            return state == State.ACTIVE;
        }

        /**
         * Returns whether every pushed byte of the finished message has been produced, meaning
         * the message left the queue with its ending fragment.
         *
         * @return true if the message completed
         */
        public boolean isCompleted() {
            return state == State.COMPLETED;
        }

        /**
         * Returns whether at least one fragment of this message has been produced and handed to
         * the retransmission queue. When true, abandoning the message requires the
         * partial-reliability machinery; when false, the message simply leaves the queue.
         *
         * @return true if a fragment has been produced
         */
        public boolean hasProducedFragments() {
            return produced;
        }

        /**
         * Returns the stream key (unordered flag and stream) used on the wire, captured when the
         * first fragment was produced.
         *
         * @return the stream key, or {@code null} if no fragment has been produced
         */
        public StreamKey streamKey() {
            return streamKey;
        }

        /**
         * Returns the Stream Sequence Number used on the wire, captured when the first fragment
         * was produced (zero for unordered messages).
         *
         * @return the stream sequence number, or {@code null} if no fragment has been produced
         */
        public StreamSequenceNumber streamSequenceNumber() {
            return ssn;
        }

        /**
         * Returns the Message ID (MID) used on the wire, captured when the first fragment was
         * produced.
         *
         * @return the message id, or {@code null} if no fragment has been produced
         */
        public MessageId wireMessageId() {
            return mid;
        }
    }

    /**
     * Attributes of an enqueued message, resolved from the send options when the message is added
     * to the {@link SendQueue}.
     *
     * @param unordered          whether the message is sent with unordered message delivery
     * @param maxRetransmissions the maximum number of retransmissions (an unsigned 16-bit value;
     *                           {@code 0xFFFF} when unlimited)
     * @param expiresAt          the time when the message expires
     * @param lifecycleId        the lifecycle id of the message, or {@code null} if lifecycle
     *                           events are not generated for it
     */
    private record MessageAttributes(
            boolean unordered,
            int maxRetransmissions,
            SocketTime expiresAt,
            LifecycleId lifecycleId) {
    }

    /**
     * The pause state of an outgoing stream in the {@link SendQueue}.
     *
     * <p>Streams are paused before they can be reset. To reset a stream, the socket sends an
     * outgoing stream reset command with the TSN of the last fragment of the last message, so
     * that receivers and senders can agree on when it stopped. And if the send queue is in the
     * middle of sending a message, and without fragments not yet sent and without TSNs allocated
     * to them, it will keep sending data until that message has ended.
     */
    private enum PauseState {
        /**
         * The stream is not paused, and not scheduled to be reset.
         */
        NOT_PAUSED,

        /**
         * The stream has requested to be reset/paused but is still producing fragments of a
         * message that hasn't ended yet. When it does, it will transition to the {@link #PAUSED}
         * state.
         */
        PENDING,

        /**
         * The stream is fully paused and can be reset.
         */
        PAUSED,

        /**
         * The stream has been added to an outgoing stream reset request and a response from the
         * peer hasn't been received yet.
         */
        RESETTING
    }

    /**
     * A non-negative value with a low threshold, whose callback fires whenever the value crosses
     * the threshold downwards, either because the value was decreased below (or to) the
     * threshold in {@link #subtract(int)}, or because the threshold was raised above (or to) the
     * value in {@link #setLowThreshold(int)}.
     */
    private static final class ThresholdWatcher {
        /**
         * The release and acquire accessor of {@link #value}.
         */
        private static final VarHandle VALUE;

        static {
            try {
                VALUE = MethodHandles.lookup().findVarHandle(ThresholdWatcher.class, "value", int.class);
            } catch (ReflectiveOperationException exception) {
                throw new ExceptionInInitializerError(exception);
            }
        }

        /**
         * The current value: written by the thread that owns the queue with release semantics,
         * read by it plainly and by any other thread through {@link #published()}.
         */
        private int value;
        private int lowThreshold;
        private final Runnable lowCallback;

        /**
         * Creates a watcher with an initial value of zero.
         *
         * @param lowThreshold the initial low threshold
         * @param lowCallback  the callback fired on downward crossings
         */
        ThresholdWatcher(int lowThreshold, Runnable lowCallback) {
            this.value = 0;
            this.lowThreshold = lowThreshold;
            this.lowCallback = lowCallback;
        }

        /**
         * Returns the current value.
         *
         * @return the current value
         */
        int value() {
            return value;
        }

        /**
         * Returns the current value from any thread.
         *
         * @return the value last stored
         */
        int published() {
            return (int) VALUE.getAcquire(this);
        }

        /**
         * Returns the current low threshold.
         *
         * @return the current low threshold
         */
        int lowThreshold() {
            return lowThreshold;
        }

        /**
         * Sets the low threshold, firing the callback if the value was above the old threshold
         * and the new threshold reaches (or passes) the value.
         *
         * @param lowThreshold the new low threshold
         */
        void setLowThreshold(int lowThreshold) {
            if (this.lowThreshold < value && lowThreshold >= value) {
                lowCallback.run();
            }
            this.lowThreshold = lowThreshold;
        }

        /**
         * Increases the value. Never fires the callback.
         *
         * @param rhs the amount to add
         */
        void add(int rhs) {
            VALUE.setRelease(this, value + rhs);
        }

        /**
         * Decreases the value, firing the callback if the value transitions from above the
         * threshold to at-or-below it.
         *
         * @param rhs the amount to subtract
         */
        void subtract(int rhs) {
            assert value >= rhs;

            var oldValue = value;
            var newValue = oldValue - rhs;
            VALUE.setRelease(this, newValue);
            if (oldValue > lowThreshold && newValue <= lowThreshold) {
                lowCallback.run();
            }
        }
    }
}
