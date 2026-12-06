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

import com.github.dtprj.dongting.common.DtException;

/**
 * @author huangli
 */
public class NetException extends DtException {
    private static final long serialVersionUID = 1639923130954156868L;
    private boolean local;

    public NetException() {
        super();
    }

    public NetException(String message) {
        super(message);
    }

    NetException(String message, boolean local) {
        super(message);
        this.local = local;
    }

    /** The failure is known to be local and should not invalidate the peer. */
    public boolean isLocal() {
        return local;
    }

    public NetException(String message, Throwable cause) {
        super(message, cause);
    }

    public NetException(Throwable cause) {
        super(cause);
    }
}
