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

import com.github.dtprj.dongting.common.DtTime;

/**
 * @author huangli
 */
public interface ReqContext {

    DtTime getTimeout();

    DtChannel getDtChannel();

    /**
     * Submit at most once, from any thread. Concurrent calls are not supported.
     * An accepted response belongs to the framework; do not modify or clean it.
     * @throws IllegalStateException if a duplicate submission is detected; ownership is unchanged
     */
    void writeRespInBizThreads(WritePacket resp);
}
