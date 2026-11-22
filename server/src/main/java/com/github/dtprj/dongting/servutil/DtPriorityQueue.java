/*
 * Copyright The Dongting Project
 *
 * The Dongting Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package com.github.dtprj.dongting.servutil;

import java.util.Objects;

/**
 * Indexed binary heap ordered by priority, a node can be in at most one queue. Priorities are
 * compared by subtraction to support overflowing monotonic values like {@link System#nanoTime()}.
 * Misuse throws IllegalStateException. Not thread-safe.
 *
 * @author huangli
 */
public final class DtPriorityQueue<E> {
    @SuppressWarnings("unchecked")
    Node<E>[] queue = (Node<E>[]) new Node[8];
    // priorities.length must equal queue.length
    long[] priorities = new long[8];
    int size;

    public void add(Node<E> node, long priority) {
        Objects.requireNonNull(node, "node");
        if (node.index >= 0) {
            throw new IllegalStateException("node already in queue: " + node.element);
        }
        if (size == queue.length) {
            int newLength = queue.length + (queue.length >> 1) + 1;
            @SuppressWarnings("unchecked")
            Node<E>[] newQueue = (Node<E>[]) new Node[newLength];
            System.arraycopy(queue, 0, newQueue, 0, size);
            queue = newQueue;
            long[] newPriorities = new long[newLength];
            System.arraycopy(priorities, 0, newPriorities, 0, size);
            priorities = newPriorities;
        }
        siftUp(size, node, priority);
        size++;
    }

    public Node<E> peek() {
        return size == 0 ? null : queue[0];
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /**
     * Returns the priority of the first node. The queue must not be empty.
     */
    public long peekPriority() {
        if (size == 0) {
            throw new IllegalStateException("queue is empty");
        }
        return priorities[0];
    }

    public Node<E> poll() {
        if (size == 0) {
            return null;
        }
        Node<E> node = queue[0];
        removeAt(0);
        node.index = -1;
        return node;
    }

    /**
     * Returns true if the node was in the queue.
     */
    public boolean remove(Node<E> node) {
        if (node == null) {
            return false;
        }
        int index = node.index;
        if (index < 0 || index >= size || queue[index] != node) {
            return false;
        }
        removeAt(index);
        node.index = -1;
        return true;
    }

    public boolean contains(Node<E> node) {
        if (node == null) {
            return false;
        }
        int index = node.index;
        return index >= 0 && index < size && queue[index] == node;
    }

    public int size() {
        return size;
    }

    private void removeAt(int index) {
        Node<E>[] queue = this.queue;
        long[] priorities = this.priorities;
        int lastIndex = --size;
        Node<E> last = queue[lastIndex];
        long lastPriority = priorities[lastIndex];
        queue[lastIndex] = null;
        if (index == lastIndex) {
            return;
        }
        if (index > 0 && lastPriority - priorities[(index - 1) >>> 1] < 0) {
            siftUp(index, last, lastPriority);
        } else {
            siftDown(index, last, lastPriority);
        }
    }

    // hole at index: node is not in queue yet, always filled before return
    private void siftUp(int index, Node<E> node, long priority) {
        Node<E>[] queue = this.queue;
        long[] priorities = this.priorities;
        while (index > 0) {
            int parentIndex = (index - 1) >>> 1;
            long parentPriority = priorities[parentIndex];
            if (priority - parentPriority >= 0) {
                break;
            }
            Node<E> parent = queue[parentIndex];
            queue[index] = parent;
            parent.index = index;
            priorities[index] = parentPriority;
            index = parentIndex;
        }
        queue[index] = node;
        priorities[index] = priority;
        node.index = index;
    }

    // hole at index: node is not in queue yet, always filled before return
    private void siftDown(int index, Node<E> node, long priority) {
        Node<E>[] queue = this.queue;
        long[] priorities = this.priorities;
        int half = size >>> 1;
        while (index < half) {
            int childIndex = (index << 1) + 1;
            long childPriority = priorities[childIndex];
            int rightIndex = childIndex + 1;
            if (rightIndex < size) {
                long rightPriority = priorities[rightIndex];
                if (rightPriority - childPriority < 0) {
                    childIndex = rightIndex;
                    childPriority = rightPriority;
                }
            }
            if (priority - childPriority <= 0) {
                break;
            }
            Node<E> child = queue[childIndex];
            queue[index] = child;
            child.index = index;
            priorities[index] = childPriority;
            index = childIndex;
        }
        queue[index] = node;
        priorities[index] = priority;
        node.index = index;
    }

    public static class Node<E> {
        // maintained by DtPriorityQueue only
        int index = -1;
        public final E element;

        public Node(E element) {
            this.element = element;
        }

        // the subclass itself is the element, avoids one extra object per node
        @SuppressWarnings("unchecked")
        protected Node() {
            this.element = (E) this;
        }
    }
}
