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
package com.github.dtprj.dongting.raft.server;

import com.github.dtprj.dongting.raft.RaftException;

/**
 * The raft group is stopping or has been stopped, so the operation can not be processed.
 *
 * @author huangli
 */
public class GroupStopException extends RaftException {
    private static final long serialVersionUID = 2904167783350218479L;

    public GroupStopException() {
        super("raft group is stopping");
    }

    public GroupStopException(String message) {
        super("raft group is stopping: " + message);
    }
}
