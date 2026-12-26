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
package com.github.dtprj.dongting.net;

final class TimeoutBucket {
    final long index;
    PacketInfoReq head;
    private PacketInfoReq tail;

    TimeoutBucket(long index) {
        this.index = index;
    }

    void add(PacketInfoReq pi) {
        pi.timeoutBucket = this;
        pi.timeoutPrev = tail;
        if (tail == null) {
            head = pi;
        } else {
            tail.timeoutNext = pi;
        }
        tail = pi;
    }

    void remove(PacketInfoReq pi) {
        PacketInfoReq prev = pi.timeoutPrev;
        PacketInfoReq next = pi.timeoutNext;
        if (prev == null) {
            head = next;
        } else {
            prev.timeoutNext = next;
        }
        if (next == null) {
            tail = prev;
        } else {
            next.timeoutPrev = prev;
        }
        pi.timeoutBucket = null;
        pi.timeoutPrev = null;
        pi.timeoutNext = null;
    }
}
