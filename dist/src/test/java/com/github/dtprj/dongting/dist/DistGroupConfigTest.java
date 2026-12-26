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

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DistGroupConfigTest {
    @Test
    void stateMachineRequiredForEveryGroup() {
        Properties props = new Properties();
        props.setProperty("group.1.nodeIdOfMembers", "1");
        props.setProperty("group.1.stateMachine", "dtmq");
        props.setProperty("group.7.nodeIdOfMembers", "1");
        for (String value : new String[]{null, "  ", "unknown"}) {
            if (value != null) {
                props.setProperty("group.7.stateMachine", value);
            }
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> DistGroupConfig.parseGroupTypes(props));
            assertTrue(ex.getMessage().contains("group.7.stateMachine"));
        }
        props.setProperty("group.7.stateMachine", " DtKV ");
        assertEquals(Map.of(1, DistGroupConfig.Type.dtmq, 7, DistGroupConfig.Type.dtkv),
                DistGroupConfig.parseGroupTypes(props));
    }
}
