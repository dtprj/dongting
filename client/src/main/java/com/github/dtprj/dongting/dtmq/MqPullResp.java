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
package com.github.dtprj.dongting.dtmq;

import com.github.dtprj.dongting.raft.ReadServerResp;

import java.util.List;

/**
 * @author huangli
 */
public class MqPullResp implements ReadServerResp {
    public static final int IDX_QUEUE_ID = 1;
    public static final int IDX_FROM_SEQ = 2;
    public static final int IDX_COUNT = 3;
    public static final int IDX_TRUNCATED = 4;
    public static final int IDX_MAX_SEQ = 5;
    public static final int IDX_READY_FOR_LOCAL_READ = 6;
    public static final int IDX_RECORDS = 15;

    // 1-based; 0 is reserved
    public long queueId;
    // 0-based; for a truncated response this is the earliest seq still available
    public long fromSeq;
    // next pull cursor = fromSeq + count
    public int count;
    // requested position expired: no records, retry from fromSeq
    public boolean truncated;
    // highest sequence known to the responding replica; -1 for an empty queue
    public long maxSeq;
    public boolean readyForLocalRead;
    public List<DtMsg> records;

    @Override
    public boolean isReadyForLocalRead() {
        return readyForLocalRead;
    }
}
