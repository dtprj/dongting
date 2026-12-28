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
package com.github.dtprj.dongting.dist;

import com.github.dtprj.dongting.dtkv.server.DtKV;
import com.github.dtprj.dongting.dtkv.server.KvServerConfig;
import com.github.dtprj.dongting.dtmq.server.DtMQ;
import com.github.dtprj.dongting.dtmq.server.MqServerConfig;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.sm.StateMachine;

import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import static com.github.dtprj.dongting.dist.Bootstrap.GROUP_PREFIX;

final class DistGroupConfig extends RaftGroupConfigEx {
    private static final String DTKV = "dtkv";
    private static final String DTMQ = "dtmq";

    final String stateMachine;

    DistGroupConfig(int groupId, String members, String observers, String stateMachine,
                    Properties configProps, Properties serversProps) {
        super(groupId, members, observers);
        this.stateMachine = stateMachine;
        PropsUtil.setFieldsFromProps(this, configProps, "");
        PropsUtil.setFieldsFromProps(this, serversProps, GROUP_PREFIX + "." + groupId);
    }

    static Map<Integer, String> parseGroupTypes(Properties props) {
        Map<Integer, String> groups = new TreeMap<>();
        for (String key : props.stringPropertyNames()) {
            if (!key.startsWith(GROUP_PREFIX + ".")) {
                continue;
            }
            int start = GROUP_PREFIX.length() + 1;
            int end = key.indexOf('.', start);
            if (end <= start) {
                throw new IllegalArgumentException("Invalid group config key: " + key);
            }
            int groupId;
            try {
                groupId = Integer.parseInt(key, start, end, 10);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid group id in key: " + key, e);
            }
            if (groupId <= 0) {
                throw new IllegalArgumentException("Group id must be positive: " + key);
            }
            if (!groups.containsKey(groupId)) {
                String prefix = GROUP_PREFIX + "." + groupId;
                String members = props.getProperty(prefix + ".nodeIdOfMembers");
                if (members == null || members.isBlank()) {
                    throw new IllegalArgumentException("Missing nodeIdOfMembers for group " + groupId);
                }
                String typeKey = prefix + ".stateMachine";
                groups.put(groupId, parseType(typeKey, props.getProperty(typeKey)));
            }
        }
        return groups;
    }

    static String parseType(String key, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + key + " (expected dtkv or dtmq)");
        }
        value = value.trim();
        if (DTKV.equalsIgnoreCase(value)) {
            return DTKV;
        } else if (DTMQ.equalsIgnoreCase(value)) {
            return DTMQ;
        }
        throw new IllegalArgumentException("Invalid " + key + ": " + value + " (expected dtkv or dtmq)");
    }

    StateMachine createStateMachine(Properties serversProps) {
        String prefix = GROUP_PREFIX + "." + groupId;
        if (DTKV.equals(stateMachine)) {
            KvServerConfig kvConfig = new KvServerConfig();
            PropsUtil.setFieldsFromProps(kvConfig, serversProps, prefix);
            return new DtKV(this, kvConfig);
        } else if (DTMQ.equals(stateMachine)) {
            MqServerConfig mqConfig = new MqServerConfig();
            PropsUtil.setFieldsFromProps(mqConfig, serversProps, prefix);
            return new DtMQ(this, mqConfig);
        }
        throw new IllegalStateException("Unknown state machine: " + stateMachine);
    }
}
