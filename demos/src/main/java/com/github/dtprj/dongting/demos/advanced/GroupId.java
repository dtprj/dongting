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
package com.github.dtprj.dongting.demos.advanced;

/**
 * @author huangli
 */
public interface GroupId {
    // the group id is used to auto generate storage dir name in target dir (see DemoKvServerBase),
    // use different group id to ensure different demos will use different storage dir.
    int CLUSTER = 1;
    int CONFIG_CHANGE = 2;
    int EMBEDDED = 3;
    int STANDALONE = 4;
    int DTKV_LOCK = 5;
    int DTKV_TTL = 6;
    int DTKV_WATCH = 7;
    int DTMQ_MESSAGES = 8;
    int DTKV_OFFSETS = 9;
    int MULTI_RAFT_1 = 101;
    int MULTI_RAFT_2 = 102;
    int MULTI_RAFT_3 = 103;
}
