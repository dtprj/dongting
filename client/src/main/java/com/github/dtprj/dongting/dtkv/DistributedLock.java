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

import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.net.NetException;

/**
 * Distributed lock for dtkv.
 *
 * <p>
 * Unlike local lock, the distributed lock has lease time, the lock's ownership will be lost after the lease time.
 * Use isHeldByCurrentClient() method to check whether the current client is the owner of the lock.
 * If specified expire listener when create the lock in KvClient, it will be called when the lease expires.
 * <p>
 * Async callbacks and the expire listener run serially on the client biz executor for each lock.
 * Synchronous operations do not wait for these callbacks.
 * <p>
 * Same-client operations are protected by a lock version: old unlock, renew or tryLock requests cannot
 * change a newer lease. A normal wait timeout returns false without canceling; a later confirmed grant
 * is released best-effort once. An RPC failure leaves the remote state unknown, reclaimed by server TTL.
 *
 * @author huangli
 */
public interface DistributedLock {

    /**
     * Tries to acquire the lock synchronously. A positive wait timeout includes leader lookup and queuing.
     *
     * <p>
     * NOTICE: not forget check the return value, if false, means acquire lock failed.
     *
     * @param leaseMillis           The lease time of the lock, should be positive. If you don't know how to set it,
     *                              60000 (60 seconds) may be a good default value. The lease time starts when this
     *                              method invoked, that is, measured from the client side, not the server side.
     * @param waitLockTimeoutMillis max wait time to acquire the lock, none-negative, should be less or equal than
     *                              leaseMillis. If 0, return false immediately if the server tells the lock is held
     *                              by others. If positive, wait up to waitLockTimeoutMillis to acquire the lock,
     *                              return false if timeout.
     * @return whether acquire the lock successfully
     * @throws IllegalStateException if the lock is closed, or is already held by current client, or another
     *                               tryLock/unlock/renew operation is in progress.
     * @throws KvException           any biz exception
     * @throws NetException          any other exception such as network error, timeout, interrupted, etc.
     */
    boolean tryLock(long leaseMillis, long waitLockTimeoutMillis)
            throws IllegalStateException, KvException, NetException;

    /**
     * Tries to acquire the lock asynchronously. A positive wait timeout includes leader lookup and queuing,
     * but not callback delivery.
     *
     * <p>
     * NOTICE: not forget check the return value in the callback, if false, means acquire lock failed.
     *
     * @param leaseMillis           The lease time of the lock, should be positive. If you don't know how to set it,
     *                              60000 (60 seconds) may be a good default value. The lease time starts when this
     *                              method invoked, that is, measured from the client side, not the server side.
     * @param waitLockTimeoutMillis max wait time to acquire the lock, none-negative, should be less or equal than
     *                              leaseMillis. If 0, return false immediately if the server tells the lock is held
     *                              by others. If positive, wait up to waitLockTimeoutMillis to acquire the lock,
     *                              complete the callback with false if timeout.
     * @param callback              the async callback
     */
    void tryLock(long leaseMillis, long waitLockTimeoutMillis, FutureCallback<Boolean> callback);

    /**
     * Releases the lock synchronously and cancels any pending operation locally at once.
     * If a tryLock request is still in flight, waits for its result and sends an unlock only if the server
     * confirms ownership or a place in the queue.
     *
     * @throws IllegalStateException if the lock is closed
     * @throws KvException           any biz exception
     * @throws NetException          any other exception such as network error, timeout, interrupted, etc.
     */
    void unlock() throws IllegalStateException, KvException, NetException;

    /**
     * Asynchronous version of {@link #unlock()}.
     *
     * @param callback the async callback
     */
    void unlock(FutureCallback<Void> callback);

    /**
     * Asynchronously releases the lock or cancels a pending acquisition.
     *
     * @param callback the async callback
     * @param force if true, target this instance's latest acquisition attempt even if the client believes
     *              it does not hold the lock. A pending tryLock still follows the ordering in {@link #unlock()}.
     *              If this instance has never attempted to acquire the lock, no request is sent.
     */
    void unlock(FutureCallback<Void> callback, boolean force);

    /**
     * Renews the lock synchronously for the duration specified by the successful {@link #tryLock(long, long)}.
     * The new lease runs from the start of this request, not from the previous expiry or the response.
     * The client extends its lease only if it receives confirmation before the current lease expires.
     *
     * @throws IllegalStateException if the lock is closed, not held by this client, or already expired,
     *                               or another operation is in progress
     * @throws KvException           any biz exception
     * @throws NetException          any other exception such as network error, timeout, interrupted, etc.
     */
    void renew() throws IllegalStateException, KvException, NetException;

    /**
     * Asynchronous version of {@link #renew()}. A successful renewal takes effect before callback delivery.
     *
     * @param callback the async callback
     */
    void renew(FutureCallback<Void> callback);

    /**
     * Detect whether the current client is the owner of the lock. This method returns immediately and will not
     * throw any exception.
     *
     * <p>
     * NOTICE: return false does not mean the lock is not held by current client, because the network error may
     * cause the remote status is unknown to the client.
     *
     * @return True if and only if the current client is guaranteed to be the owner of the lock
     * AND the lease has not expired. False means either the client is not the owner of the lock,
     * or the ownership status cannot be determined (e.g., due to a network error).
     */
    boolean isHeldByCurrentClient();

    /**
     * Get the remaining lease time in milliseconds, return 0 if the lease has expired or the current client is not
     * the owner of the lock or the ownership status cannot be determined (e.g., due to a network error).
     *
     * @return the remaining lease time in milliseconds
     */
    long getLeaseRestMillis();

    /**
     * Safely close the lock, and remove it from KvClient.
     * After close, call createLock() in KvClient will get a new created instance.
     * After close, any method (except isHeldByCurrentClient and getLeaseRestMillis) invoked on this
     * instance will throw IllegalStateException.
     * Cancels a pending acquisition locally and attempts to release a confirmed lease or queue entry,
     * even after a failed unlock or a late confirmation. An unlock in flight is not duplicated.
     *
     * <p>
     * This method will not throw any exception, and do not block caller thread.
     */
    void close();
}
