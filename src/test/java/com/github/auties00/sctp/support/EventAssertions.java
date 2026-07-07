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
//
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp), Copyright 2025 The dcSCTP Authors

package com.github.auties00.sctp.support;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;

import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Test-only assertion helpers, ported from the {@code expect_*!} macros and the lifecycle filter
 * factories in {@code testing/event_helpers.rs}.
 *
 * <p>Each {@code expect*} method fails the running test if the given event is empty or is not of
 * the expected type, and returns the event's payload (if any) otherwise.
 */
public final class EventAssertions {
    private EventAssertions() {
        throw new UnsupportedOperationException("EventAssertions is a utility class");
    }

    private static SocketEvent unwrap(Optional<SocketEvent> event) {
        if (event.isEmpty()) {
            return fail("No event emitted");
        }
        return event.get();
    }

    /**
     * Expects a {@link SocketEvent.SendPacket} event ({@code expect_sent_packet!}).
     *
     * @param event the polled event
     * @return the packet to be sent
     */
    public static byte[] expectSentPacket(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.SendPacket(var packet) -> packet;
            case SocketEvent e -> fail("Expected SendPacket, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Connected} event ({@code expect_on_connected!}).
     *
     * @param event the polled event
     */
    public static void expectOnConnected(Optional<SocketEvent> event) {
        var e = unwrap(event);
        if (!(e instanceof SocketEvent.Connected)) {
            fail("Expected Connected, got " + e);
        }
    }

    /**
     * Expects a {@link SocketEvent.Closed} event ({@code expect_on_closed!}).
     *
     * @param event the polled event
     */
    public static void expectOnClosed(Optional<SocketEvent> event) {
        var e = unwrap(event);
        if (!(e instanceof SocketEvent.Closed)) {
            fail("Expected Closed, got " + e);
        }
    }

    /**
     * Expects a {@link SocketEvent.BufferedAmountLow} event
     * ({@code expect_buffered_amount_low!}).
     *
     * @param event the polled event
     * @return the stream whose buffered amount fell to or below its threshold
     */
    public static StreamId expectBufferedAmountLow(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.BufferedAmountLow(var streamId) -> streamId;
            case SocketEvent e -> fail("Expected BufferedAmountLow, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.TotalBufferedAmountLow} event
     * ({@code expect_total_buffered_amount_low!}).
     *
     * @param event the polled event
     */
    public static void expectTotalBufferedAmountLow(Optional<SocketEvent> event) {
        var e = unwrap(event);
        if (!(e instanceof SocketEvent.TotalBufferedAmountLow)) {
            fail("Expected TotalBufferedAmountLow, got " + e);
        }
    }

    /**
     * Expects a {@link SocketEvent.Lifecycle.FullySent} event
     * ({@code expect_on_lifecycle_message_fully_sent!}).
     *
     * @param event the polled event
     * @return the lifecycle id of the fully sent message
     */
    public static LifecycleId expectLifecycleFullySent(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Lifecycle.FullySent(var id) -> id;
            case SocketEvent e -> fail("Expected Lifecycle.FullySent, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Lifecycle.Expired} event
     * ({@code expect_on_lifecycle_message_expired!}).
     *
     * @param event the polled event
     * @return the lifecycle id of the expired message
     */
    public static LifecycleId expectLifecycleExpired(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Lifecycle.Expired(var id) -> id;
            case SocketEvent e -> fail("Expected Lifecycle.Expired, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Lifecycle.MaybeExpired} event
     * ({@code expect_on_lifecycle_message_maybe_sent!}).
     *
     * <p>Note: the upstream macro, despite saying "maybe sent", matches the "maybe expired"
     * event.
     *
     * @param event the polled event
     * @return the lifecycle id of the maybe-expired message
     */
    public static LifecycleId expectLifecycleMaybeExpired(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Lifecycle.MaybeExpired(var id) -> id;
            case SocketEvent e -> fail("Expected Lifecycle.MaybeExpired, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Lifecycle.Delivered} event
     * ({@code expect_on_lifecycle_message_delivered!}).
     *
     * @param event the polled event
     * @return the lifecycle id of the delivered message
     */
    public static LifecycleId expectLifecycleDelivered(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Lifecycle.Delivered(var id) -> id;
            case SocketEvent e -> fail("Expected Lifecycle.Delivered, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Lifecycle.End} event ({@code expect_on_lifecycle_end!}).
     *
     * @param event the polled event
     * @return the lifecycle id whose tracking ended
     */
    public static LifecycleId expectLifecycleEnd(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Lifecycle.End(var id) -> id;
            case SocketEvent e -> fail("Expected Lifecycle.End, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Error} event ({@code expect_on_error!}).
     *
     * @param event the polled event
     * @return the kind of the reported error
     */
    public static ErrorKind expectOnError(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Error(var kind, _) -> kind;
            case SocketEvent e -> fail("Expected Error, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.Aborted} event ({@code expect_on_aborted!}).
     *
     * @param event the polled event
     * @return the kind of the error that caused the abort
     */
    public static ErrorKind expectOnAborted(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.Aborted(var kind, _) -> kind;
            case SocketEvent e -> fail("Expected Aborted, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.StreamsResetPerformed} event
     * ({@code expect_on_streams_reset_performed!}).
     *
     * @param event the polled event
     * @return the outgoing streams whose reset was performed
     */
    public static List<StreamId> expectOnStreamsResetPerformed(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.StreamsResetPerformed(var streams) -> streams;
            case SocketEvent e -> fail("Expected StreamsResetPerformed, got " + e);
        };
    }

    /**
     * Expects a {@link SocketEvent.IncomingStreamsReset} event
     * ({@code expect_on_incoming_stream_reset!}).
     *
     * @param event the polled event
     * @return the incoming streams that were reset by the peer
     */
    public static List<StreamId> expectOnIncomingStreamReset(Optional<SocketEvent> event) {
        return switch (unwrap(event)) {
            case SocketEvent.IncomingStreamsReset(var streams) -> streams;
            case SocketEvent e -> fail("Expected IncomingStreamsReset, got " + e);
        };
    }

    /**
     * Expects that no event was emitted ({@code expect_no_event!}).
     *
     * @param event the polled event
     */
    public static void expectNoEvent(Optional<SocketEvent> event) {
        event.ifPresent(e -> fail("Expected no event, got " + e));
    }

    /**
     * Returns a filter matching a {@link SocketEvent.Lifecycle.Delivered} event with the
     * given lifecycle id ({@code is_lifecycle_message_delivered}).
     *
     * @param lifecycleId the lifecycle id to match
     * @return the filter
     */
    public static Predicate<SocketEvent> isLifecycleDelivered(LifecycleId lifecycleId) {
        return event -> event instanceof SocketEvent.Lifecycle.Delivered(var id)
                && id.equals(lifecycleId);
    }

    /**
     * Returns a filter matching a {@link SocketEvent.Lifecycle.MaybeExpired} event with the
     * given lifecycle id ({@code is_lifecycle_message_maybe_expired}).
     *
     * @param lifecycleId the lifecycle id to match
     * @return the filter
     */
    public static Predicate<SocketEvent> isLifecycleMaybeExpired(LifecycleId lifecycleId) {
        return event -> event instanceof SocketEvent.Lifecycle.MaybeExpired(var id)
                && id.equals(lifecycleId);
    }

    /**
     * Returns a filter matching a {@link SocketEvent.Lifecycle.Expired} event with the
     * given lifecycle id ({@code is_lifecycle_message_expired}).
     *
     * @param lifecycleId the lifecycle id to match
     * @return the filter
     */
    public static Predicate<SocketEvent> isLifecycleExpired(LifecycleId lifecycleId) {
        return event -> event instanceof SocketEvent.Lifecycle.Expired(var id)
                && id.equals(lifecycleId);
    }

    /**
     * Returns a filter matching a {@link SocketEvent.Lifecycle.End} event with the given lifecycle
     * id ({@code is_lifecycle_end}).
     *
     * @param lifecycleId the lifecycle id to match
     * @return the filter
     */
    public static Predicate<SocketEvent> isLifecycleEnd(LifecycleId lifecycleId) {
        return event -> event instanceof SocketEvent.Lifecycle.End(var id)
                && id.equals(lifecycleId);
    }
}
