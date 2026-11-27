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
package com.github.dtprj.dongting.dtmq.server;

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.PbCallback;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;

/**
 * @author huangli
 */
public final class MqPullReqCallback extends MqPullReq implements PbCallback<MqPullReq> {
    @Override
    public void readVarNumber(DecodeContext context, int index, long value) {
        switch (index) {
            case IDX_GROUP_ID:
                groupId = (int) value;
                break;
            case IDX_LIMIT:
                limit = (int) value;
                break;
            case IDX_BYTES_LIMIT:
                bytesLimit = (int) value;
                break;
            case IDX_WAIT_MILLIS:
                waitMillis = value;
                break;
            case IDX_LEADER_ONLY:
                leaderOnly = value != 0;
                break;
        }
    }

    @Override
    public void readFix64(DecodeContext context, int index, long value) {
        if (index == IDX_QUEUE_ID) {
            queueId = value;
        } else if (index == IDX_FROM_SEQ) {
            fromSeq = value;
        }
    }

    @Override
    public MqPullReq getResult(DecodeContext context) {
        return this;
    }
}
