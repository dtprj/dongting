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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.function.ToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * @author huangli
 */
public class DtPriorityQueueTest {

    @Test
    public void testAddAndPoll() {
        DtPriorityQueue<Integer> q = new DtPriorityQueue<>();
        assertTrue(q.isEmpty());
        List<DtPriorityQueue.Node<Integer>> nodes = createNodes(100);
        // add in reverse order to trigger growth and sift up
        for (int i = nodes.size() - 1; i >= 0; i--) {
            DtPriorityQueue.Node<Integer> node = nodes.get(i);
            q.add(node, 1000 + node.element);
        }
        assertFalse(q.isEmpty());
        assertEquals(1000, q.peekPriority());
        checkInvariant(q, n -> 1000 + n.element);
        for (DtPriorityQueue.Node<Integer> expected : nodes) {
            DtPriorityQueue.Node<Integer> node = q.poll();
            assertSame(expected, node);
            assertEquals(-1, node.index);
        }
        assertTrue(q.isEmpty());
        assertNull(q.poll());
        assertNull(q.peek());
        assertEquals(0, q.size());
    }

    @Test
    public void testEqualPriority() {
        DtPriorityQueue<Integer> q = new DtPriorityQueue<>();
        List<DtPriorityQueue.Node<Integer>> nodes = createNodes(100);
        Set<DtPriorityQueue.Node<Integer>> expected = new HashSet<>(nodes);
        for (DtPriorityQueue.Node<Integer> node : nodes) {
            q.add(node, 100);
        }
        checkInvariant(q, n -> 100);
        for (int i = 0; i < nodes.size(); i += 3) {
            DtPriorityQueue.Node<Integer> node = nodes.get(i);
            assertTrue(q.remove(node));
            assertFalse(q.remove(node));
            expected.remove(node);
            assertEquals(-1, node.index);
            checkInvariant(q, n -> 100);
        }
        for (DtPriorityQueue.Node<Integer> node : expected) {
            assertTrue(q.contains(node));
        }
        DtPriorityQueue.Node<Integer> node;
        while ((node = q.poll()) != null) {
            assertTrue(expected.remove(node));
            assertEquals(-1, node.index);
        }
        assertNull(q.peek());
        assertEquals(0, q.size());
        assertTrue(expected.isEmpty());
    }

    @Test
    public void testMisuse() {
        DtPriorityQueue<Integer> q = new DtPriorityQueue<>();
        assertThrows(IllegalStateException.class, q::peekPriority);
        assertFalse(q.remove(null));
        assertFalse(q.contains(null));
        DtPriorityQueue.Node<Integer> node = new DtPriorityQueue.Node<>(1);
        q.add(node, 1);
        assertThrows(IllegalStateException.class, () -> q.add(node, 2));
    }

    @Test
    public void testNanoTimeOverflow() {
        long base = Long.MAX_VALUE - 5;
        List<DtPriorityQueue.Node<Integer>> nodes = createNodes(16);
        DtPriorityQueue<Integer> q = new DtPriorityQueue<>();
        for (int i = nodes.size() - 1; i >= 0; i--) {
            q.add(nodes.get(i), base + i);
        }
        assertEquals(base, q.peekPriority());
        for (DtPriorityQueue.Node<Integer> expected : nodes) {
            assertSame(expected, q.poll());
        }
        assertNull(q.poll());
        assertEquals(0, q.size());
    }

    @Test
    public void testRandomWithReference() {
        Random r = new Random(20261121L);
        List<DtPriorityQueue.Node<Integer>> nodes = createNodes(300);
        PriorityQueue<DtPriorityQueue.Node<Integer>> reference =
                new PriorityQueue<>(Comparator.comparingLong(n -> n.element));
        Set<DtPriorityQueue.Node<Integer>> inQueue = new HashSet<>();
        DtPriorityQueue<Integer> q = new DtPriorityQueue<>();

        for (int step = 0; step < 5000; step++) {
            int op = r.nextInt(100);
            DtPriorityQueue.Node<Integer> node = nodes.get(r.nextInt(nodes.size()));
            if (op < 45) {
                if (inQueue.add(node)) {
                    q.add(node, node.element);
                    reference.add(node);
                }
            } else if (op < 80) {
                if (inQueue.remove(node)) {
                    assertTrue(q.remove(node));
                    reference.remove(node);
                } else {
                    assertFalse(q.remove(node));
                }
            } else {
                DtPriorityQueue.Node<Integer> expected = reference.poll();
                DtPriorityQueue.Node<Integer> actual = q.poll();
                assertSame(expected, actual);
                if (expected != null) {
                    inQueue.remove(expected);
                }
            }
            checkInvariant(q, n -> n.element);
            assertEquals(reference.size(), q.size());
            DtPriorityQueue.Node<Integer> refFirst = reference.peek();
            assertSame(refFirst, q.peek());
            if (refFirst != null) {
                assertEquals(refFirst.element.longValue(), q.peekPriority());
            }
        }

        while (!reference.isEmpty()) {
            DtPriorityQueue.Node<Integer> expected = reference.poll();
            assertSame(expected, q.poll());
        }
        assertNull(q.poll());
        assertNull(q.peek());
        assertEquals(0, q.size());
        for (DtPriorityQueue.Node<Integer> node : nodes) {
            assertFalse(q.contains(node));
            assertEquals(-1, node.index);
        }
    }

    private static List<DtPriorityQueue.Node<Integer>> createNodes(int count) {
        List<DtPriorityQueue.Node<Integer>> nodes = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            nodes.add(new DtPriorityQueue.Node<>(i));
        }
        return nodes;
    }

    private static void checkInvariant(DtPriorityQueue<Integer> q,
                                       ToLongFunction<DtPriorityQueue.Node<Integer>> priorityOf) {
        for (int i = 0; i < q.size; i++) {
            DtPriorityQueue.Node<Integer> node = q.queue[i];
            assertNotNull(node);
            assertEquals(i, node.index);
            assertEquals(priorityOf.applyAsLong(node), q.priorities[i]);
            if (i > 0) {
                int parentIndex = (i - 1) >>> 1;
                assertTrue(q.priorities[parentIndex] <= q.priorities[i]);
            }
        }
    }
}
