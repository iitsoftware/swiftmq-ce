/*
 * Copyright 2026 IIT Software GmbH
 *
 * IIT Software GmbH licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package com.swiftmq.impl.topic.standard;

import java.util.BitSet;
import java.util.concurrent.locks.Lock;

/**
 * Reference-counted broker subscriber id. The id is the index of a subscription's slot in
 * TopicTransaction.subscriberTransactions. The subscription holds one reference, every
 * TopicTransaction slot filled with one of its subscriber transactions holds another one.
 * The id's bit in the owning BitSet is cleared only when the last reference is released, so an
 * id is never reassigned while an open transaction still routes into its slot.
 * <p>
 * All BitSet mutations and reference count changes are guarded by the owning broker's id lock,
 * a leaf lock separate from the TopicBroker lock, so correctness does not depend on whether the
 * caller holds the TopicBroker lock. No foreign code (logging, tracing) runs while it is held.
 */
public class BrokerSubscriberId {
    final int value;
    private final BitSet owner;
    private final Lock lock;
    private final TopicManagerContext ctx;
    private int refCount;

    private BrokerSubscriberId(TopicManagerContext ctx, BitSet owner, Lock lock, int value) {
        this.ctx = ctx;
        this.owner = owner;
        this.lock = lock;
        this.value = value;
        this.refCount = 1;
    }

    /**
     * Allocates the lowest free id of the BitSet. The returned id has a reference count of 1,
     * the hold of the subscription it is allocated for. The lock must guard every access to the
     * BitSet and is shared by all ids allocated from it.
     */
    static BrokerSubscriberId allocate(TopicManagerContext ctx, BitSet owner, Lock lock) {
        lock.lock();
        try {
            int value = owner.nextClearBit(0);
            owner.set(value);
            return new BrokerSubscriberId(ctx, owner, lock, value);
        } finally {
            lock.unlock();
        }
    }

    public int getValue() {
        return value;
    }

    int getRefCount() {
        lock.lock();
        try {
            return refCount;
        } finally {
            lock.unlock();
        }
    }

    void acquire() {
        String error = null;
        lock.lock();
        try {
            if (refCount <= 0) {
                // Already freed (and possibly reassigned); a new reference must not revive it
                error = "acquire on released " + this;
            } else
                refCount++;
        } finally {
            lock.unlock();
        }
        if (error != null)
            logError(error);
    }

    void release() {
        String error = null;
        lock.lock();
        try {
            if (refCount <= 0) {
                // Over-release: the bit may belong to a new subscription by now, never clear it
                error = "release on released " + this;
            } else {
                refCount--;
                if (refCount == 0)
                    owner.clear(value);
            }
        } finally {
            lock.unlock();
        }
        if (error != null)
            logError(error);
    }

    // Called only with the lock not held
    private void logError(String message) {
        String msg = "BrokerSubscriberId: " + message;
        if (ctx != null && ctx.logSwiftlet != null)
            ctx.logSwiftlet.logError("sys$topicmanager", msg);
        else if (ctx != null && ctx.traceSpace != null && ctx.traceSpace.enabled)
            ctx.traceSpace.trace("sys$topicmanager", msg);
    }

    public String toString() {
        return "[BrokerSubscriberId, value=" + value + ", refCount=" + refCount + "]";
    }
}
