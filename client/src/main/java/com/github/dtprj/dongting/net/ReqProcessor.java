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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;

import java.util.concurrent.Executor;

/**
 * @author huangli
 */
public abstract class ReqProcessor<T> {

    Executor executor;
    boolean useDefaultExecutor;

    /**
     * Takes ownership of the request/body. Clean it or transfer ownership, even on null return or failure.
     * Return a response for the framework to send, or null for no automatic response.
     * After writing a response or delegating it to another task, return null and do not throw.
     */
    public abstract WritePacket process(ReadPacket<T> packet, ReqContext reqContext) throws Exception;

    public abstract DecoderCallback<T> createDecoderCallback(int command, DecodeContext context);

}
