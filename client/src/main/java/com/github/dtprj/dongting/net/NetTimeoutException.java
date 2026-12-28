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

/**
 * @author huangli
 */
public class NetTimeoutException extends NetException {
    private static final long serialVersionUID = 6210442767957695035L;

    public NetTimeoutException(String message) {
        super(message);
    }

    NetTimeoutException(String message, boolean local) {
        super(message, local);
    }

    public NetTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }

    // Capture the caller's stack without modifying a timeout shared by multiple requests.
    NetTimeoutException copyForCaller() {
        NetTimeoutException copy = new NetTimeoutException(getMessage(), isLocal());
        copy.initCause(this);
        return copy;
    }
}
