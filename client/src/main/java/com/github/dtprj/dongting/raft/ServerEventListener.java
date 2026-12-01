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
package com.github.dtprj.dongting.raft;

/**
 * Receive server pushes and changes to the group membership managed by the client.
 * Register by {@link RaftClient#addServerEventListener(ServerEventListener)}.
 * <p>
 * The callback runs in bizExecutor of NioClient (or the fallback executor), it may be invoked concurrently
 * and in no defined order, so it should be short and non-blocking. The event object is shared by all listeners,
 * don't modify it. A removed listener may still receive an in-flight event.
 *
 * @author huangli
 */
@FunctionalInterface
public interface ServerEventListener {

    void onServerEvent(RaftServerEventPush event);

    /** The server list of an existing group changed, or the group was removed; not fired when a group is added. */
    default void onGroupChanged(int groupId) {
    }
}
