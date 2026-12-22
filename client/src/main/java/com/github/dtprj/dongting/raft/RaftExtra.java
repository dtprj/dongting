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

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public final class RaftExtra {
    public static final String LEADER_ID = "leaderId";
    public static final String RETRYABLE = "retryable";

    private RaftExtra() {
    }

    /**
     * Parse key=value pairs separated by ';'. Unknown or malformed pairs are ignored.
     */
    public static Map<String, String> parse(byte[] extra) {
        if (extra == null || extra.length == 0) {
            return Collections.emptyMap();
        }
        String s = new String(extra, StandardCharsets.UTF_8);
        Map<String, String> map = new HashMap<>();
        int start = 0;
        while (start < s.length()) {
            int end = s.indexOf(';', start);
            if (end < 0) {
                end = s.length();
            }
            int eq = s.indexOf('=', start);
            if (eq > start && eq < end) {
                map.put(s.substring(start, eq), s.substring(eq + 1, end));
            }
            start = end + 1;
        }
        return map;
    }
}
