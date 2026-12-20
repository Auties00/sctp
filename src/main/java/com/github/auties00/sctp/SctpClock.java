// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp;

/**
 * The monotonic time source of an {@link SctpSocket} or an {@link SctpChannel}: every protocol
 * timer (retransmission, delayed acknowledgement, heartbeat, shutdown, message lifetimes) and
 * every timestamp the association takes is measured on it.
 *
 * <p>Readings are meaningful only as differences between two readings of the same clock, like
 * {@link System#nanoTime()}, and must never decrease. A socket reads its clock while it holds its
 * internal lock, from any of its threads and the threads of its callers, so the clock must be
 * safe to read from several threads and must not block.
 *
 * <p>An application that runs its whole stack on one clock (a simulation, a test that advances
 * time by hand, a clock shared by several protocol layers) passes it to the builders'
 * {@code clock(SctpClock)}. A socket's timer thread sleeps on real time for the interval the clock
 * says is left, so a clock that moves faster or slower than real time, or jumps, tells the socket
 * through {@link SctpSocket#runDueTimers()}; an {@link SctpChannel} reads its clock on every
 * {@link SctpChannel#process()} and {@link SctpChannel#nextTimeout()} call and needs nothing
 * more.
 */
@FunctionalInterface
public interface SctpClock {
    /**
     * Returns the current time in nanoseconds, never smaller than a previous reading of this
     * clock.
     *
     * @return the current time, in nanoseconds
     */
    long nanos();

    /**
     * Returns the clock backed by {@link System#nanoTime()}, the default of every builder. The
     * same instance is returned on every call.
     *
     * @return the system monotonic clock
     */
    static SctpClock system() {
        return SystemClock.INSTANCE;
    }
}

/**
 * The holder of the clock {@link SctpClock#system()} returns.
 */
final class SystemClock {
    /**
     * The clock backed by {@link System#nanoTime()}.
     */
    static final SctpClock INSTANCE = System::nanoTime;

    private SystemClock() {
    }
}
