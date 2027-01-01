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
package com.github.dtprj.dongting.dtkv;

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.PacketType;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.ReqContext;
import com.github.dtprj.dongting.net.ReqProcessor;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftClientConfig;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * DtKV client. All reads are linearizable lease reads.
 * For synchronous KV reads and writes, keep input arrays and lists unchanged until the call returns or throws.
 * Async KV calls may wait for outbound capacity. Callback dispatch follows {@link RaftClientConfig#useBizExecutor}.
 *
 * @author huangli
 */
public class KvClient extends AbstractLifeCircle {
    private static final DtLog log = DtLogs.getLogger(KvClient.class);
    final KvClientConfig config;
    final RaftClient raftClient;
    private final boolean ownRaftClient;
    private final WatchManager watchManager;
    final LockManager lockManager;

    private static final DecoderCallbackCreator<KvResp> DECODER = ctx -> ctx.toDecoderCallback(new KvResp.Callback());

    public KvClient() {
        this(new KvClientConfig(), new RaftClientConfig(), new NioClientConfig("KvClient"));
    }

    public KvClient(KvClientConfig config, RaftClientConfig raftClientConfig,
                    NioClientConfig nioConfig) {
        this(config, new RaftClient(raftClientConfig, nioConfig), true);
    }

    /** For internal sharing with MqClient. Construct before the shared {@link RaftClient} starts to register KV processors. */
    public KvClient(KvClientConfig config, RaftClient raftClient) {
        this(config, raftClient, false);
    }

    private KvClient(KvClientConfig config, RaftClient raftClient, boolean ownRaftClient) {
        this.config = config;
        Objects.requireNonNull(config);
        Objects.requireNonNull(raftClient);
        if (config.autoRenewalRetryMillis == null || config.autoRenewalRetryMillis.length == 0) {
            throw new IllegalArgumentException("autoRenewalRetryMillis is empty");
        }
        this.raftClient = raftClient;
        this.ownRaftClient = ownRaftClient;
        this.watchManager = createClientWatchManager();
        this.lockManager = createLockManager();
        NioClient nioClient = raftClient.getNioClient();
        nioClient.register(Commands.DTKV_WATCH_NOTIFY_PUSH, new WatchNotifyProcessor(), null);
        nioClient.register(Commands.DTKV_LOCK_PUSH, new LockPushProcessor(), null);
        watchManager.registerListeners();
    }

    protected WatchManager createClientWatchManager() {
        return new WatchManager(this);
    }

    protected LockManager createLockManager() {
        return new LockManager(this);
    }

    // package-private for testing
    static boolean isSuccess(int cmd, int bizCode) {
        switch (cmd) {
            case Commands.DTKV_PUT:
            case Commands.DTKV_PUT_TEMP_NODE:
                return bizCode == KvCodes.SUCCESS || bizCode == KvCodes.SUCCESS_OVERWRITE;
            case Commands.DTKV_GET:
            case Commands.DTKV_REMOVE:
                return bizCode == KvCodes.SUCCESS || bizCode == KvCodes.NOT_FOUND;
            case Commands.DTKV_MKDIR:
            case Commands.DTKV_MAKE_TEMP_DIR:
                return bizCode == KvCodes.SUCCESS || bizCode == KvCodes.DIR_EXISTS;
            case Commands.DTKV_LIST:
            case Commands.DTKV_BATCH_PUT:
            case Commands.DTKV_BATCH_GET:
            case Commands.DTKV_BATCH_REMOVE:
            case Commands.DTKV_UPDATE_TTL:
                return bizCode == KvCodes.SUCCESS;
            case Commands.DTKV_CAS:
                return true;
            default:
                log.error("unknown cmd: {}", cmd);
                return false;
        }
    }

    final void checkStatus() {
        if (getStatus() != STATUS_RUNNING) {
            throw new IllegalStateException("KvClient is not running");
        }
    }

    protected <T> void sendAsync(int groupId, int cmd, KvReq req, FutureCallback<T> c,
                                 Function<ReadPacket<KvResp>, T> mapper) {
        checkStatus();
        DtTime timeout = raftClient.createDefaultTimeout();
        EncodableBodyWritePacket wf = new EncodableBodyWritePacket(cmd, req);
        raftClient.sendRequest(groupId, wf, DECODER, timeout, (result, ex) ->
                asyncCallback(cmd, c, mapper, result, ex));
    }

    // package-private for testing
    <T> void asyncCallback(int cmd, FutureCallback<T> c, Function<ReadPacket<KvResp>, T> mapper,
                           ReadPacket<KvResp> result, Throwable ex) {
        if (ex != null) {
            FutureCallback.callFail(c, ex);
        } else {
            int bc = result.bizCode;
            if (isSuccess(cmd, bc)) {
                FutureCallback.callSuccess(c, mapper.apply(result));
            } else {
                FutureCallback.callFail(c, new KvException(bc));
            }
        }
    }

    protected ReadPacket<KvResp> sendSync(int groupId, int cmd, KvReq req) {
        checkStatus();
        DtTime timeout = raftClient.createDefaultTimeout();
        EncodableBodyWritePacket wf = new EncodableBodyWritePacket(cmd, req);
        ReadPacket<KvResp> p = raftClient.sendRequest(groupId, wf, DECODER, timeout);
        if (isSuccess(cmd, p.bizCode)) {
            return p;
        }
        // fill stack trace in caller's thread
        throw new KvException(p.bizCode);
    }

    private void notNullOrEmpty(byte[] key, String fieldName) {
        Objects.requireNonNull(key, fieldName + " must not be null");
        if (key.length == 0) {
            throw new IllegalArgumentException(fieldName + " must not be empty");
        }
    }

    public static int checkKey(byte[] bs, int maxKeySize, boolean allowEmpty, boolean fullCheck) {
        if (bs == null || bs.length == 0) {
            if (allowEmpty) {
                return KvCodes.SUCCESS;
            } else {
                return KvCodes.INVALID_KEY;
            }
        }
        if (bs.length > maxKeySize) {
            return KvCodes.KEY_TOO_LONG;
        }
        if (bs[0] == KvClientConfig.SEPARATOR || bs[bs.length - 1] == KvClientConfig.SEPARATOR) {
            return KvCodes.INVALID_KEY;
        }
        if (fullCheck) {
            int lastSep = -1;
            for (int len = bs.length, i = 0; i < len; i++) {
                if (bs[i] == ' ') {
                    return KvCodes.INVALID_KEY;
                }
                if (bs[i] == KvClientConfig.SEPARATOR) {
                    if (lastSep == i - 1) {
                        return KvCodes.INVALID_KEY;
                    }
                    lastSep = i;
                }
            }
        }
        return KvCodes.SUCCESS;
    }

    private void checkKey(byte[] key, boolean allowEmpty) {
        int c = checkKey(key, KvClientConfig.MAX_KEY_SIZE, allowEmpty, true);
        if (c != KvCodes.SUCCESS) {
            throw new IllegalArgumentException("invalid key: " + KvCodes.toStr(c));
        }
    }

    /**
     * Synchronously put a key-value pair into the kv store.
     *
     * @param groupId the raft group id
     * @param key     not null or empty, use '.' as path separator
     * @param value   not null or empty
     * @throws KvException  If K/V node already exists with a tll, throws KvException with code IS_TEMP_NODE;
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public void put(int groupId, byte[] key, byte[] value) throws KvException, NetException {
        checkKey(key, false);
        notNullOrEmpty(value, "value");
        KvReq r = new KvReq(groupId, key, value);
        sendSync(groupId, Commands.DTKV_PUT, r);
    }

    /**
     * Asynchronously put a key-value pair into the kv store.
     * If K/V node already exists with a tll, the callback will complete with a KvException with code IS_TEMP_NODE.
     *
     * @param groupId  the raft group id
     * @param key      not null or empty, use '.' as path separator
     * @param value    not null or empty
     * @param callback completion callback
     */
    public void put(int groupId, byte[] key, byte[] value, FutureCallback<Void> callback) {
        checkKey(key, false);
        notNullOrEmpty(value, "value");
        KvReq r = new KvReq(groupId, key, value);
        sendAsync(groupId, Commands.DTKV_PUT, r, callback, v -> null);
    }

    /**
     * Synchronously put a key-value pair into the kv store, with a ttl.
     * If K/V node already exists with a tll, it will be overwritten and ttl will be updated.
     * Only the client who created the temporary K/V node can update or remove it.
     *
     * @param groupId the raft group id
     * @param key     not null or empty, use '.' as path separator
     * @param value   not null or empty
     * @throws KvException  If K/V node already exists without a tll, throws KvException with code NOT_TEMP_NODE;
     *                      If try to update K/V node created by another client, throws KvException with code NOT_OWNER.
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public void putTemp(int groupId, byte[] key, byte[] value, long ttlMillis) throws KvException, NetException {
        DtUtil.checkPositive(ttlMillis, "ttlMillis");
        checkKey(key, false);
        notNullOrEmpty(value, "value");

        KvReq r = new KvReq(groupId, key, value, ttlMillis);
        sendSync(groupId, Commands.DTKV_PUT_TEMP_NODE, r);
    }

    /**
     * Asynchronously put a key-value pair into the kv store, with a ttl.
     * Only the client who created the temporary K/V node can update or remove it.
     * If K/V node already exists with a tll, it will be overwritten and ttl will be updated.
     * If K/V node already exists without a tll, the callback will complete with a KvException with code NOT_TEMP_NODE.
     * If try to update K/V node created by another client, the callback will complete with a KvException with code NOT_OWNER.
     *
     * @param groupId   the raft group id
     * @param key       not null or empty, use '.' as path separator
     * @param value     not null or empty
     * @param ttlMillis time to live in milliseconds, must be positive
     * @param callback  completion callback
     */
    public void putTemp(int groupId, byte[] key, byte[] value, long ttlMillis, FutureCallback<Void> callback) {
        DtUtil.checkPositive(ttlMillis, "ttlMillis");
        checkKey(key, false);
        notNullOrEmpty(value, "value");

        KvReq r = new KvReq(groupId, key, value, ttlMillis);
        sendAsync(groupId, Commands.DTKV_PUT_TEMP_NODE, r, callback, v -> null);
    }

    /**
     * synchronously get operation from the kv store.
     *
     * @param groupId the raft group id
     * @param key     use '.' as path separator, null or empty indicates the root node
     * @return the KvNode contains value and meta information, return null if not found
     * @throws KvException  any biz exception
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public KvNode get(int groupId, byte[] key) throws KvException, NetException {
        checkKey(key, true);
        KvReq r = new KvReq(groupId, key, null);
        return mapToKvNode(sendSync(groupId, Commands.DTKV_GET, r));
    }

    /**
     * asynchronously get operation from the kv store.
     *
     * @param groupId  the raft group id
     * @param key      use '.' as path separator, null or empty indicates the root node
     * @param callback receives the node, or null if not found
     */
    public void get(int groupId, byte[] key, FutureCallback<KvNode> callback) {
        checkKey(key, true);
        KvReq req = new KvReq(groupId, key, null);
        sendAsync(groupId, Commands.DTKV_GET, req, callback, KvClient::mapToKvNode);
    }

    private static KvNode mapToKvNode(ReadPacket<KvResp> p) {
        KvResp resp = p.getBody();
        if (resp == null || resp.results.isEmpty()) {
            return null;
        } else {
            return resp.results.get(0).getNode();
        }
    }

    /**
     * Synchronously list up to {@code limit} children of a directory.
     *
     * @param groupId the raft group id
     * @param key     use '.' as path separator, null or empty indicates the root node
     * @param limit   maximum number of entries, from 1 to {@value KvClientConfig#MAX_BATCH_ITEMS}
     * @return the first entries in the directory, or an empty list if it has no children
     * @throws KvException  PARENT_NOT_DIR if the key is not a directory, or RESP_TOO_LARGE if the encoded
     *                      response exceeds {@value KvClientConfig#MAX_BATCH_SIZE} bytes
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public List<KvResult> list(int groupId, byte[] key, int limit) throws KvException, NetException {
        KvReq r = createListReq(groupId, key, limit);
        return mapToKvResultList(sendSync(groupId, Commands.DTKV_LIST, r));
    }

    /**
     * Asynchronously list up to {@code limit} children of a directory.
     * The callback receives the same errors as {@link #list(int, byte[], int)}.
     *
     * @param groupId  the raft group id
     * @param key      use '.' as path separator, null or empty indicates the root node
     * @param limit    maximum number of entries, from 1 to {@value KvClientConfig#MAX_BATCH_ITEMS}
     * @param callback receives the directory entries
     */
    public void list(int groupId, byte[] key, int limit, FutureCallback<List<KvResult>> callback) {
        KvReq r = createListReq(groupId, key, limit);
        sendAsync(groupId, Commands.DTKV_LIST, r, callback, KvClient::mapToKvResultList);
    }

    private KvReq createListReq(int groupId, byte[] key, int limit) {
        checkKey(key, true);
        if (limit <= 0 || limit > KvClientConfig.MAX_BATCH_ITEMS) {
            throw new IllegalArgumentException("limit must be between 1 and " + KvClientConfig.MAX_BATCH_ITEMS);
        }
        return new KvReq(groupId, key, null, limit);
    }

    private static List<KvResult> mapToKvResultList(ReadPacket<KvResp> p) {
        KvResp resp = p.getBody();
        if (resp == null) {
            return Collections.emptyList();
        } else {
            return resp.results;
        }
    }

    /**
     * Synchronously remove a key from the kv store.
     * This method can be used to remove a K/V node which is temporary or permanent. However, a client can only remove
     * a temporary K/V node created by itself, otherwise it will throw a KvException with code NOT_OWNER.
     * If the key is a directory, it will only be removed if it is empty.
     * If the K/V node is not exists, do nothing.
     *
     * @param groupId the raft group id
     * @param key     not null or empty, use '.' as path separator
     * @throws KvException  if the K/V node is temporary but created by another client, throws KvException with code NOT_OWNER.
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public void remove(int groupId, byte[] key) throws KvException, NetException {
        checkKey(key, false);
        KvReq r = new KvReq(groupId, key, null);
        sendSync(groupId, Commands.DTKV_REMOVE, r);
    }

    /**
     * asynchronously remove a key from the kv store.
     * This method can be used to remove a K/V node which is temporary or permanent. However, a client can only remove
     * a temporary K/V node created by itself, otherwise the callback will complete with a KvException with code NOT_OWNER.
     * If the K/V node is not exists, do nothing.
     *
     * @param groupId  the raft group id
     * @param key      not null or empty, use '.' as path separator
     * @param callback completion callback
     */
    public void remove(int groupId, byte[] key, FutureCallback<Void> callback) {
        checkKey(key, false);

        KvReq r = new KvReq(groupId, key, null);
        sendAsync(groupId, Commands.DTKV_REMOVE, r, callback, v -> null);
    }

    /**
     * synchronously create a directory. If the directory already exists, do nothing.
     *
     * @param groupId the raft group id
     * @param key     not null or empty, use '.' as path separator
     * @throws KvException  if the exists K/V node is temporary, throws KvException with code IS_TEMP_NODE;
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public void mkdir(int groupId, byte[] key) throws KvException, NetException {
        checkKey(key, false);

        KvReq r = new KvReq(groupId, key, null);
        sendSync(groupId, Commands.DTKV_MKDIR, r);
    }

    /**
     * asynchronously create a directory. If the directory already exists, do nothing.
     *
     * @param groupId  the raft group id
     * @param key      not null or empty, use '.' as path separator
     * @param callback completion callback
     */
    public void mkdir(int groupId, byte[] key, FutureCallback<Void> callback) {
        checkKey(key, false);
        KvReq r = new KvReq(groupId, key, null);
        sendAsync(groupId, Commands.DTKV_MKDIR, r, callback, v -> null);
    }

    /**
     * Synchronously create a temporary directory with a ttl.
     * <p>
     * Only the client who created the temporary directory can update ttl or remove it. Temporary directory can
     * contain normal nodes (anyone can write) or temporary nodes, all sub-nodes will be removed when the temporary
     * dir expired.
     * <p>
     * If this client already owns the temporary directory, update its ttl.
     *
     * @param groupId   the raft group id
     * @param key       not null or empty, use '.' as path separator
     * @param ttlMillis time to live in milliseconds, must be positive
     * @throws KvException  If the exists K/V node is not temporary, throws KvException with code NOT_TEMP_NODE;
     *                      If try to update K/V node created by another client, throws KvException with code NOT_OWNER.
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public void makeTempDir(int groupId, byte[] key, long ttlMillis) throws KvException, NetException {
        DtUtil.checkPositive(ttlMillis, "ttlMillis");
        checkKey(key, false);
        KvReq r = new KvReq(groupId, key, null, ttlMillis);
        sendSync(groupId, Commands.DTKV_MAKE_TEMP_DIR, r);
    }

    /**
     * Asynchronously create a temporary directory with a ttl.
     * <p>
     * Only the client who created the temporary directory can update ttl or remove it. Temporary directory can
     * contain normal nodes (anyone can write) or temporary nodes, all sub-nodes will be removed when the temporary
     * dir expired.
     * <p>
     * If this client already owns the temporary directory, update its ttl.
     *
     * @param groupId   the raft group id
     * @param key       not null or empty, use '.' as path separator
     * @param ttlMillis time to live in milliseconds, must be positive
     * @param callback  completion callback
     */
    public void makeTempDir(int groupId, byte[] key, long ttlMillis, FutureCallback<Void> callback) {
        DtUtil.checkPositive(ttlMillis, "ttlMillis");
        checkKey(key, false);
        KvReq r = new KvReq(groupId, key, null, ttlMillis);
        sendAsync(groupId, Commands.DTKV_MAKE_TEMP_DIR, r, callback, v -> null);
    }

    /**
     * synchronously batch put operation.
     *
     * @param groupId the raft group id
     * @param keys    1 to {@value KvClientConfig#MAX_BATCH_ITEMS} keys, use '.' as path separator
     * @param values  same size as keys, not null or empty; total bytes of keys and values must not exceed
     *                {@value KvClientConfig#MAX_BATCH_SIZE}
     * @return list of KvResult, you may check bizCode of each KvResult
     * @throws KvException  any biz exception
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     * @see KvCodes
     */
    public List<KvResult> batchPut(int groupId, List<byte[]> keys, List<byte[]> values) throws KvException, NetException {
        checkBatchPut(keys, values);
        KvReq r = new KvReq(groupId, keys, values);
        return mapToKvResultList(sendSync(groupId, Commands.DTKV_BATCH_PUT, r));
    }

    /**
     * asynchronously batch put operation.
     *
     * @param groupId  the raft group id
     * @param keys     1 to {@value KvClientConfig#MAX_BATCH_ITEMS} keys, use '.' as path separator
     * @param values   same size as keys, not null or empty; total bytes of keys and values must not exceed
     *                 {@value KvClientConfig#MAX_BATCH_SIZE}
     * @param callback receives the result for each key
     * @see KvCodes
     */
    public void batchPut(int groupId, List<byte[]> keys, List<byte[]> values, FutureCallback<List<KvResult>> callback) {
        checkBatchPut(keys, values);
        KvReq r = new KvReq(groupId, keys, values);
        sendAsync(groupId, Commands.DTKV_BATCH_PUT, r, callback, KvClient::mapToKvResultList);
    }

    private void checkBatchPut(List<byte[]> keys, List<byte[]> values) {
        Objects.requireNonNull(keys);
        Objects.requireNonNull(values);
        if (keys.isEmpty() || keys.size() > KvClientConfig.MAX_BATCH_ITEMS) {
            throw new IllegalArgumentException("key count must be between 1 and " + KvClientConfig.MAX_BATCH_ITEMS);
        }
        if (keys.size() != values.size()) {
            throw new IllegalArgumentException("keys and values must be same size");
        }
        long bytes = 0;
        for (byte[] key : keys) {
            checkKey(key, false);
            bytes += key.length;
        }
        for (byte[] value : values) {
            notNullOrEmpty(value, "value");
            bytes += value.length;
        }
        if (bytes > KvClientConfig.MAX_BATCH_SIZE) {
            throw new IllegalArgumentException("batch size exceeds " + KvClientConfig.MAX_BATCH_SIZE);
        }
    }

    /**
     * Synchronously get a batch of nodes.
     *
     * @param groupId the raft group id
     * @param keys    1 to {@value KvClientConfig#MAX_BATCH_ITEMS} keys, use '.' as path separator
     * @return nodes in key order, with null for missing keys
     * @throws KvException  RESP_TOO_LARGE if the encoded response exceeds {@value KvClientConfig#MAX_BATCH_SIZE} bytes
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public List<KvNode> batchGet(int groupId, List<byte[]> keys) throws KvException, NetException {
        checkBatchKeys(keys);
        KvReq r = new KvReq(groupId, keys, null);
        return mapToKvNodeList(sendSync(groupId, Commands.DTKV_BATCH_GET, r));
    }

    /**
     * Asynchronously get a batch of nodes.
     * The callback receives the same errors as {@link #batchGet(int, List)}.
     *
     * @param groupId  the raft group id
     * @param keys     1 to {@value KvClientConfig#MAX_BATCH_ITEMS} keys, use '.' as path separator
     * @param callback receives the nodes in key order, with null for missing keys
     */
    public void batchGet(int groupId, List<byte[]> keys, FutureCallback<List<KvNode>> callback) {
        checkBatchKeys(keys);
        KvReq r = new KvReq(groupId, keys, null);
        sendAsync(groupId, Commands.DTKV_BATCH_GET, r, callback, KvClient::mapToKvNodeList);
    }

    private static List<KvNode> mapToKvNodeList(ReadPacket<KvResp> p) {
        KvResp kvResp = p.getBody();
        if (kvResp == null) {
            return Collections.emptyList();
        } else {
            return kvResp.results.stream().map(KvResult::getNode).collect(Collectors.toList());
        }
    }

    private void checkBatchKeys(List<byte[]> keys) {
        Objects.requireNonNull(keys);
        if (keys.isEmpty() || keys.size() > KvClientConfig.MAX_BATCH_ITEMS) {
            throw new IllegalArgumentException("key count must be between 1 and " + KvClientConfig.MAX_BATCH_ITEMS);
        }
        for (byte[] key : keys) {
            checkKey(key, false);
        }
    }

    /**
     * synchronously batch remove operation.
     *
     * @param groupId the raft group id
     * @param keys    1 to {@value KvClientConfig#MAX_BATCH_ITEMS} keys, use '.' as path separator
     * @return list of KvResult, you may check bizCode of each KvResult
     * @throws KvException  any biz exception
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     * @see KvCodes
     */
    public List<KvResult> batchRemove(int groupId, List<byte[]> keys) throws KvException, NetException {
        checkBatchKeys(keys);
        KvReq r = new KvReq(groupId, keys, null);
        return mapToKvResultList(sendSync(groupId, Commands.DTKV_BATCH_REMOVE, r));
    }

    /**
     * asynchronously batch remove operation.
     *
     * @param groupId  the raft group id
     * @param keys     1 to {@value KvClientConfig#MAX_BATCH_ITEMS} keys, use '.' as path separator
     * @param callback receives the result for each key
     * @see KvCodes
     */
    public void batchRemove(int groupId, List<byte[]> keys, FutureCallback<List<KvResult>> callback) {
        checkBatchKeys(keys);
        KvReq r = new KvReq(groupId, keys, null);
        sendAsync(groupId, Commands.DTKV_BATCH_REMOVE, r, callback, KvClient::mapToKvResultList);
    }

    /**
     * Synchronously compare and set operation.
     * This operation can't be used to create a directory or operate on a temporary node.
     *
     * @param groupId     the raft group id
     * @param key         not null or empty, use '.' as path separator
     * @param expectValue the expected value, null or empty indicates the key not exist
     * @param newValue    the new value, null or empty indicates delete the key
     * @return true if the operation is successful
     */
    public boolean compareAndSet(int groupId, byte[] key, byte[] expectValue, byte[] newValue) throws NetException {
        checkKey(key, false);
        if ((expectValue == null || expectValue.length == 0) && (newValue == null || newValue.length == 0)) {
            throw new IllegalArgumentException("expectValue and newValue can't both be null or empty");
        }
        KvReq r = new KvReq(groupId, key, newValue, expectValue);
        ReadPacket<KvResp> p = sendSync(groupId, Commands.DTKV_CAS, r);
        return isCasSuccess(p);
    }

    /**
     * Asynchronously compare and set operation.
     * This operation can't be used to create a directory or operate on a temporary node.
     *
     * @param groupId     the raft group id
     * @param key         not null or empty, use '.' as path separator
     * @param expectValue the expected value, null or empty indicates the key not exist
     * @param newValue    the new value, null or empty indicates delete the key
     * @param callback    receives whether the update succeeded
     */
    public void compareAndSet(int groupId, byte[] key, byte[] expectValue, byte[] newValue,
                              FutureCallback<Boolean> callback) {
        checkKey(key, false);
        if ((expectValue == null || expectValue.length == 0) && (newValue == null || newValue.length == 0)) {
            throw new IllegalArgumentException("expectValue and newValue can't both be null or empty");
        }
        KvReq r = new KvReq(groupId, key, newValue, expectValue);
        sendAsync(groupId, Commands.DTKV_CAS, r, callback, KvClient::isCasSuccess);
    }

    private static boolean isCasSuccess(ReadPacket<KvResp> p) {
        return p.bizCode == KvCodes.SUCCESS;
    }

    /**
     * Synchronously update the ttl of a temporary node.
     *
     * @param groupId   the raft group id
     * @param key       not null or empty, use '.' as path separator
     * @param ttlMillis time to live in milliseconds, must be positive
     * @throws KvException  If the key is not a temporary node, throws KvException with code NOT_TEMP_NODE;
     *                      If try to update K/V node created by another client, throws KvException with code NOT_OWNER.
     * @throws NetException any other exception such as network error, timeout, interrupted, etc.
     */
    public void updateTtl(int groupId, byte[] key, long ttlMillis) throws KvException, NetException {
        checkKey(key, false);
        DtUtil.checkPositive(ttlMillis, "ttlMillis");
        KvReq r = new KvReq(groupId, key, null, ttlMillis);
        sendSync(groupId, Commands.DTKV_UPDATE_TTL, r);
    }

    /**
     * Asynchronously update the ttl of a temporary node.
     *
     * @param groupId   the raft group id
     * @param key       not null or empty, use '.' as path separator
     * @param ttlMillis time to live in milliseconds, must be positive
     * @param callback  completion callback
     */
    public void updateTtl(int groupId, byte[] key, long ttlMillis, FutureCallback<Void> callback) {
        checkKey(key, false);
        DtUtil.checkPositive(ttlMillis, "ttlMillis");
        KvReq r = new KvReq(groupId, key, null, ttlMillis);
        sendAsync(groupId, Commands.DTKV_UPDATE_TTL, r, callback, v -> null);
    }

    /**
     * Create a distributed lock with the given key in the specified raft group.
     * Call close() method of the returned object will remove it from the KvClient.
     *
     * @param groupId the raft group id
     * @param key     not null or empty, use '.' as path separator
     * @return the DistributedLock instance
     * @throws IllegalStateException if a lock already exists for this key in the group
     */
    public DistributedLock createLock(int groupId, byte[] key) throws IllegalStateException {
        return createLock(groupId, key, null);
    }

    /**
     * Create a distributed lock with the given key in the specified raft group.
     * Call close() method of the returned object will remove it from the KvClient.
     *
     * @param groupId        the raft group id
     * @param key            not null or empty, use '.' as path separator
     * @param expireListener The listener which will be called when the lock expires (unlock will not be called).
     *                       It runs serially with the lock's async callbacks on the client biz executor.
     * @return the DistributedLock instance
     * @throws IllegalStateException if a lock already exists for this key in the group
     */
    public DistributedLock createLock(int groupId, byte[] key, Runnable expireListener) throws IllegalStateException {
        checkKey(key, false);
        return lockManager.createLock(groupId, key, expireListener);
    }

    /**
     * Create an automatically renewing distributed lock with the given key in the specified raft group.
     * Call start() to begin acquisition and renewal, and stop() to release and remove the lock.
     *
     * @param groupId     the raft group id
     * @param key         not null or empty, use '.' as path separator
     * @param leaseMillis lease time in milliseconds, must be greater than 1. If you don't know how to set it,
     *                    60000 (60 seconds) may be a good default value.
     * @param listener    Non-null listener. Events run serially on the client biz executor without delaying renewal.
     * @return the AutoRenewalLock instance
     * @throws IllegalStateException if a lock already exists for this key in the group
     */
    public AutoRenewalLock createAutoRenewalLock(int groupId, byte[] key, long leaseMillis,
                                                 AutoRenewalLockListener listener) throws IllegalStateException {
        Objects.requireNonNull(listener);
        DtUtil.checkPositive(leaseMillis, "leaseMillis");
        checkKey(key, false);
        return lockManager.createAutoRenewLock(groupId, key, leaseMillis, listener);
    }

    @Override
    protected void doStart() {
        if (ownRaftClient) {
            raftClient.start();
        } else if (raftClient.getStatus() != STATUS_RUNNING) {
            throw new IllegalStateException("the shared RaftClient should be started before KvClient");
        }
    }

    @Override
    protected void doStop(DtTime timeout, boolean force) {
        watchManager.unregisterListeners();
        lockManager.removeAllLock();
        watchManager.removeAllWatch();
        if (ownRaftClient) {
            raftClient.stop(timeout);
        }
    }

    public RaftClient getRaftClient() {
        return raftClient;
    }

    public WatchManager getWatchManager() {
        return watchManager;
    }

    private class WatchNotifyProcessor extends ReqProcessor<WatchNotifyReq> {
        @Override
        public DecoderCallback<WatchNotifyReq> createDecoderCallback(int command, DecodeContext context) {
            return context.toDecoderCallback(new WatchNotifyReq.Callback());
        }

        @Override
        public WritePacket process(ReadPacket<WatchNotifyReq> packet, ReqContext reqContext) {
            if (status >= STATUS_PREPARE_STOP) {
                return packet.packetType == PacketType.TYPE_ONE_WAY ? null : new EmptyBodyRespPacket(CmdCodes.STOPPING);
            }
            return watchManager.processNotify(packet.getBody());
        }
    }

    private class LockPushProcessor extends ReqProcessor<KvReq> {
        @Override
        public DecoderCallback<KvReq> createDecoderCallback(int command, DecodeContext context) {
            return context.toDecoderCallback(new KvReq.KvReqCallback());
        }

        @Override
        public WritePacket process(ReadPacket<KvReq> packet, ReqContext reqContext) {
            if (status >= STATUS_PREPARE_STOP) {
                return packet.packetType == PacketType.TYPE_ONE_WAY ? null : new EmptyBodyRespPacket(CmdCodes.STOPPING);
            }
            KvReq req = packet.getBody();
            lockManager.processLockPush(req.groupId, req, packet.bizCode);
            // currently, lock push is always one-way,
            // but we keep the code in case it changes in the future
            return packet.packetType == PacketType.TYPE_ONE_WAY ? null : new EmptyBodyRespPacket(CmdCodes.SUCCESS);
        }
    }
}
