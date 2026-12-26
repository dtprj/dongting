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
package com.github.dtprj.dongting.raft.rpc;

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.ParseUtil;
import com.github.dtprj.dongting.codec.PbCallback;
import com.github.dtprj.dongting.codec.PbUtil;
import com.github.dtprj.dongting.codec.SimpleEncodable;

import java.nio.ByteBuffer;

/**
 * @author huangli
 */
public class AdminAddGroupReq implements PbCallback<AdminAddGroupReq>, SimpleEncodable {
    public int groupId;
    public String nodeIdOfMembers;
    public String nodeIdOfObservers;
    public String stateMachine;

    @Override
    public void encode(ByteBuffer buf) {
        PbUtil.writeInt32Field(buf, 1, groupId);
        PbUtil.writeAsciiField(buf, 2, nodeIdOfMembers);
        PbUtil.writeAsciiField(buf, 3, nodeIdOfObservers);
        PbUtil.writeAsciiField(buf, 4, stateMachine);
    }

    @Override
    public int actualSize() {
        return PbUtil.sizeOfInt32Field(1, groupId) +
                PbUtil.sizeOfAscii(2, nodeIdOfMembers) +
                PbUtil.sizeOfAscii(3, nodeIdOfObservers) +
                PbUtil.sizeOfAscii(4, stateMachine);
    }

    @Override
    public AdminAddGroupReq getResult(DecodeContext context) {
        return this;
    }

    @Override
    public void readVarNumber(DecodeContext context, int index, long value) {
        if (index == 1) {
            groupId = (int) value;
        }
    }

    @Override
    public void readBytes(DecodeContext context, int index, ByteBuffer buf, int fieldLen, int currentPos) {
        if (index == 2) {
            nodeIdOfMembers = ParseUtil.parseUTF8(context, buf, fieldLen, currentPos);
        } else if (index == 3) {
            nodeIdOfObservers = ParseUtil.parseUTF8(context, buf, fieldLen, currentPos);
        } else if (index == 4) {
            stateMachine = ParseUtil.parseUTF8(context, buf, fieldLen, currentPos);
        }
    }
}
