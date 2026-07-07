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

package com.github.auties00.sctp.transmit;

import org.junit.jupiter.api.Test;

import java.util.NoSuchElementException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IndexedQueueTest {
    @Test
    void startsEmpty() {
        var queue = new IndexedQueue<Integer>();
        assertTrue(queue.isEmpty());
        assertEquals(0, queue.size());
        assertNull(queue.pollFirst());
    }

    @Test
    void addsAndPollsInFifoOrder() {
        var queue = new IndexedQueue<Integer>();
        for (var i = 0; i < 5; i++) {
            queue.addLast(i);
        }
        assertEquals(5, queue.size());
        assertFalse(queue.isEmpty());
        for (var i = 0; i < 5; i++) {
            assertEquals(i, queue.pollFirst());
        }
        assertTrue(queue.isEmpty());
        assertNull(queue.pollFirst());
    }

    @Test
    void getReturnsElementsByLogicalIndex() {
        var queue = new IndexedQueue<String>();
        queue.addLast("a");
        queue.addLast("b");
        queue.addLast("c");
        assertEquals("a", queue.get(0));
        assertEquals("b", queue.get(1));
        assertEquals("c", queue.get(2));

        queue.pollFirst();
        assertEquals("b", queue.get(0));
        assertEquals("c", queue.get(1));
    }

    @Test
    void getRejectsOutOfBoundsIndexes() {
        var queue = new IndexedQueue<Integer>();
        assertThrows(IndexOutOfBoundsException.class, () -> queue.get(0));
        queue.addLast(1);
        assertThrows(IndexOutOfBoundsException.class, () -> queue.get(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> queue.get(1));
        assertEquals(1, queue.get(0));
    }

    @Test
    void getFirstAndGetLastReturnEnds() {
        var queue = new IndexedQueue<Integer>();
        queue.addLast(10);
        assertEquals(10, queue.getFirst());
        assertEquals(10, queue.getLast());
        queue.addLast(20);
        queue.addLast(30);
        assertEquals(10, queue.getFirst());
        assertEquals(30, queue.getLast());
        queue.pollFirst();
        assertEquals(20, queue.getFirst());
        assertEquals(30, queue.getLast());
    }

    @Test
    void getFirstAndGetLastThrowWhenEmpty() {
        var queue = new IndexedQueue<Integer>();
        assertThrows(NoSuchElementException.class, queue::getFirst);
        assertThrows(NoSuchElementException.class, queue::getLast);
    }

    @Test
    void addLastRejectsNull() {
        var queue = new IndexedQueue<Integer>();
        assertThrows(NullPointerException.class, () -> queue.addLast(null));
    }

    @Test
    void wrapsAroundWithoutGrowing() {
        var queue = new IndexedQueue<Integer>();
        // Advance the head so that subsequent additions wrap around the initial backing array,
        // keeping the size below the initial capacity the whole time.
        for (var i = 0; i < 6; i++) {
            queue.addLast(i);
        }
        for (var i = 0; i < 6; i++) {
            assertEquals(i, queue.pollFirst());
        }
        for (var i = 100; i < 107; i++) {
            queue.addLast(i);
        }
        assertEquals(7, queue.size());
        for (var i = 0; i < 7; i++) {
            assertEquals(100 + i, queue.get(i));
        }
        assertEquals(100, queue.getFirst());
        assertEquals(106, queue.getLast());
    }

    @Test
    void growsWhileWrappedPreservingOrder() {
        var queue = new IndexedQueue<Integer>();
        // Wrap the queue: head sits in the middle of the initial backing array...
        for (var i = 0; i < 5; i++) {
            queue.addLast(-1);
        }
        for (var i = 0; i < 5; i++) {
            queue.pollFirst();
        }
        // ...then add enough elements to force (repeated) growth while wrapped.
        for (var i = 0; i < 100; i++) {
            queue.addLast(i);
        }
        assertEquals(100, queue.size());
        for (var i = 0; i < 100; i++) {
            assertEquals(i, queue.get(i));
        }
        assertEquals(0, queue.getFirst());
        assertEquals(99, queue.getLast());
        for (var i = 0; i < 100; i++) {
            assertEquals(i, queue.pollFirst());
        }
        assertTrue(queue.isEmpty());
    }

    @Test
    void rollingWindowKeepsIndexingConsistent() {
        var queue = new IndexedQueue<Integer>();
        var expectedFirst = 0;
        for (var i = 0; i < 1000; i++) {
            queue.addLast(i);
            if (queue.size() > 10) {
                assertEquals(expectedFirst, queue.pollFirst());
                expectedFirst++;
            }
            assertEquals(expectedFirst, queue.getFirst());
            assertEquals(i, queue.getLast());
            for (var index = 0; index < queue.size(); index++) {
                assertEquals(expectedFirst + index, queue.get(index));
            }
        }
    }

    @Test
    void clearEmptiesTheQueueAndAllowsReuse() {
        var queue = new IndexedQueue<Integer>();
        for (var i = 0; i < 20; i++) {
            queue.addLast(i);
        }
        queue.clear();
        assertTrue(queue.isEmpty());
        assertEquals(0, queue.size());
        assertNull(queue.pollFirst());
        assertThrows(IndexOutOfBoundsException.class, () -> queue.get(0));

        queue.addLast(42);
        assertEquals(1, queue.size());
        assertEquals(42, queue.get(0));
        assertEquals(42, queue.getFirst());
        assertEquals(42, queue.getLast());
    }
}
