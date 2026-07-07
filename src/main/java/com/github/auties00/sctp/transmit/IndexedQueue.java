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

import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * An array-backed circular buffer used where a FIFO queue with indexed access is needed (notably
 * the outstanding-data window in the retransmission queue, which addresses items by their offset
 * from the cumulative TSN ack point).
 *
 * <p>All operations are O(1), except {@link #addLast(Object)} when the backing array must grow.
 * Null elements are not permitted, so {@link #pollFirst()} returning null unambiguously means the
 * queue is empty.
 *
 * @param <T> the element type
 */
public final class IndexedQueue<T> {
    private static final int INITIAL_CAPACITY = 8;

    private Object[] elements;
    private int head;
    private int size;

    /**
     * Creates an empty queue.
     */
    public IndexedQueue() {
        this.elements = new Object[INITIAL_CAPACITY];
    }

    /**
     * Appends an element to the back of the queue.
     *
     * @param element the element to append, which must not be null
     */
    public void addLast(T element) {
        Objects.requireNonNull(element, "element");
        if (size == elements.length) {
            grow();
        }
        var tail = head + size;
        if (tail >= elements.length) {
            tail -= elements.length;
        }
        elements[tail] = element;
        size++;
    }

    /**
     * Removes and returns the element at the front of the queue.
     *
     * @return the removed element, or null if the queue is empty
     */
    public T pollFirst() {
        if (size == 0) {
            return null;
        }
        var element = elementAt(head);
        elements[head] = null;
        head++;
        if (head == elements.length) {
            head = 0;
        }
        size--;
        return element;
    }

    /**
     * Returns the element at the given index, where index 0 is the front of the queue.
     *
     * @param index the index of the element to return
     * @return the element at {@code index}
     * @throws IndexOutOfBoundsException if {@code index} is negative or not less than
     *                                   {@link #size()}
     */
    public T get(int index) {
        Objects.checkIndex(index, size);
        var physical = head + index;
        if (physical >= elements.length) {
            physical -= elements.length;
        }
        return elementAt(physical);
    }

    /**
     * Returns the element at the front of the queue.
     *
     * @return the first element
     * @throws NoSuchElementException if the queue is empty; call {@link #isEmpty()} first
     */
    public T getFirst() {
        if (size == 0) {
            throw new NoSuchElementException("queue is empty");
        }
        return elementAt(head);
    }

    /**
     * Returns the element at the back of the queue.
     *
     * @return the last element
     * @throws NoSuchElementException if the queue is empty; call {@link #isEmpty()} first
     */
    public T getLast() {
        if (size == 0) {
            throw new NoSuchElementException("queue is empty");
        }
        return get(size - 1);
    }

    /**
     * Returns the number of elements in the queue.
     *
     * @return the number of elements
     */
    public int size() {
        return size;
    }

    /**
     * Returns whether the queue is empty.
     *
     * @return true if the queue contains no elements
     */
    public boolean isEmpty() {
        return size == 0;
    }

    /**
     * Removes all elements from the queue.
     */
    public void clear() {
        Arrays.fill(elements, null);
        head = 0;
        size = 0;
    }

    private void grow() {
        var grown = new Object[elements.length << 1];
        var leading = Math.min(size, elements.length - head);
        System.arraycopy(elements, head, grown, 0, leading);
        System.arraycopy(elements, 0, grown, leading, size - leading);
        elements = grown;
        head = 0;
    }

    @SuppressWarnings("unchecked")
    private T elementAt(int physicalIndex) {
        return (T) elements[physicalIndex];
    }
}
