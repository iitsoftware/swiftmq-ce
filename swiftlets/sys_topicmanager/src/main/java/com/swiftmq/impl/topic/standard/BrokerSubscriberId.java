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

/**
 * Reference-counted broker subscriber id. The id is the index of a subscription's slot in
 * TopicTransaction.subscriberTransactions. The subscription holds one reference, every
 * TopicTransaction slot filled with one of its subscriber transactions holds another one.
 * The id's bit in the owning BitSet is cleared only when the last reference is released, so an
 * id is never reassigned while an open transaction still routes into its slot.
 * <p>
 * All BitSet mutations and reference count changes synchronize on the owning BitSet, so
 * correctness does not depend on whether the caller holds the TopicBroker lock.
 */
public class BrokerSubscriberId {
    final int value;
    private final BitSet owner;
    private final TopicManagerContext ctx;
    private int refCount;

    private BrokerSubscriberId(TopicManagerContext ctx, BitSet owner, int value) {
        this.ctx = ctx;
        this.owner = owner;
        this.value = value;
        this.refCount = 1;
    }

    /**
     * Allocates the lowest free id of the BitSet. The returned id has a reference count of 1,
     * the hold of the subscription it is allocated for.
     */
    static BrokerSubscriberId allocate(TopicManagerContext ctx, BitSet owner) {
        synchronized (owner) {
            int value = owner.nextClearBit(0);
            owner.set(value);
            return new BrokerSubscriberId(ctx, owner, value);
        }
    }

    public int getValue() {
        return value;
    }

    int getRefCount() {
        synchronized (owner) {
            return refCount;
        }
    }

    void acquire() {
        synchronized (owner) {
            if (refCount <= 0) {
                // Already freed (and possibly reassigned); a new reference must not revive it
                logError("acquire on released " + this);
                return;
            }
            refCount++;
        }
    }

    void release() {
        synchronized (owner) {
            if (refCount <= 0) {
                // Over-release: the bit may belong to a new subscription by now, never clear it
                logError("release on released " + this);
                return;
            }
            refCount--;
            if (refCount == 0)
                owner.clear(value);
        }
    }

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
