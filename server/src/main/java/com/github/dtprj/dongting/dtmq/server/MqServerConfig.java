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

/**
 * @author huangli
 */
public class MqServerConfig {
    public int maxHeaderSize = 64 * 1024;
    public int maxBodySize = 2_000_000;
    public long logRetentionSeconds = 2 * 24 * 3600;
    public int maxPullLimit = 1024;
    // soft limit: a response may exceed it by up to one record
    public int maxPullBytesLimit = 256 * 1024;
    // client waitMillis above it is clamped to it
    public long maxWaitMillis = 180_000;

    // mq idx: 32 bytes per item, each queue has its own dir and file queue
    public int mqIdxItemsPerFile = 256 * 1024; // 8MB per file
    public int mqIdxCacheBlocks = 16 * 1024;
    public int mqIdxFlushThreshold = 1024;
    public long mqIdxFlushIntervalMillis = 60_000;
    public int mqIdxFlushBatchItems = 32 * 1024; // 1MB per write batch
    public int mqIdxFlushAllConcurrency = 8;
}
