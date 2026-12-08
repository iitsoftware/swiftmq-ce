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

import com.swiftmq.swiftlet.log.LogSwiftlet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.BitSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class BrokerSubscriberIdTest {
    TopicManagerContext ctx;
    BitSet ids;
    ReentrantLock lock;

    @BeforeEach
    void setUp() {
        ctx = new TopicManagerContext();
        ctx.logSwiftlet = mock(LogSwiftlet.class);
        ids = new BitSet();
        lock = new ReentrantLock();
    }

    @Test
    void allocatesLowestFreeIdWithSubscriptionHold() {
        BrokerSubscriberId a = BrokerSubscriberId.allocate(ctx, ids, lock);
        BrokerSubscriberId b = BrokerSubscriberId.allocate(ctx, ids, lock);
        assertEquals(0, a.getValue());
        assertEquals(1, b.getValue());
        assertEquals(1, a.getRefCount());
        assertTrue(ids.get(0));
        assertTrue(ids.get(1));

        a.release();
        assertFalse(ids.get(0));
        assertEquals(0, BrokerSubscriberId.allocate(ctx, ids, lock).getValue(), "freed id is the lowest free one");
    }

    @Test
    void bitIsClearedOnlyWhenCountReachesZero() {
        BrokerSubscriberId id = BrokerSubscriberId.allocate(ctx, ids, lock);
        id.acquire();
        id.acquire();
        assertEquals(3, id.getRefCount());

        id.release();
        assertTrue(ids.get(id.getValue()));
        id.release();
        assertTrue(ids.get(id.getValue()));
        assertEquals(1, id.getRefCount());
        id.release();
        assertFalse(ids.get(id.getValue()));
        assertEquals(0, id.getRefCount());
        verifyNoInteractions(ctx.logSwiftlet);
    }

    @Test
    void overReleaseDoesNotClearReallocatedBit() {
        BrokerSubscriberId old = BrokerSubscriberId.allocate(ctx, ids, lock);
        old.release();
        BrokerSubscriberId reused = BrokerSubscriberId.allocate(ctx, ids, lock);
        assertEquals(old.getValue(), reused.getValue());

        old.release();
        assertTrue(ids.get(reused.getValue()), "over-release must not free the new owner's id");
        assertEquals(0, old.getRefCount());
        assertEquals(1, reused.getRefCount());
        verify(ctx.logSwiftlet).logError(eq("sys$topicmanager"), anyString());
    }

    @Test
    void acquireOnReleasedIdIsRejected() {
        BrokerSubscriberId id = BrokerSubscriberId.allocate(ctx, ids, lock);
        id.release();
        id.acquire();
        assertEquals(0, id.getRefCount());
        assertFalse(ids.get(id.getValue()));
        verify(ctx.logSwiftlet).logError(eq("sys$topicmanager"), anyString());
    }

    @Test
    void overReleaseWithoutLogSwiftletIsGuarded() {
        BrokerSubscriberId id = BrokerSubscriberId.allocate(new TopicManagerContext(), ids, lock);
        id.release();
        id.release();
        assertEquals(0, id.getRefCount());
        assertFalse(ids.get(id.getValue()));
    }

    @Test
    void concurrentAcquireReleaseKeepsCount() throws Exception {
        BrokerSubscriberId id = BrokerSubscriberId.allocate(ctx, ids, lock);
        int threads = 4;
        int rounds = 10000;
        CountDownLatch start = new CountDownLatch(1);
        Thread[] workers = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            workers[t] = new Thread(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    return;
                }
                for (int i = 0; i < rounds; i++) {
                    id.acquire();
                    BrokerSubscriberId other = BrokerSubscriberId.allocate(ctx, ids, lock);
                    assertNotEquals(id.getValue(), other.getValue());
                    other.release();
                    id.release();
                }
            });
            workers[t].start();
        }
        start.countDown();
        for (Thread w : workers)
            w.join();
        assertEquals(1, id.getRefCount());
        assertTrue(ids.get(id.getValue()));
        assertEquals(1, ids.cardinality());
        verifyNoInteractions(ctx.logSwiftlet);
    }

    // Logging is foreign code: it must run with the id lock released
    @Test
    void overReleaseLogsWithLockNotHeld() {
        AtomicInteger logged = new AtomicInteger();
        doAnswer(inv -> {
            assertFalse(lock.isLocked(), "id lock must not be held while logging");
            logged.incrementAndGet();
            return null;
        }).when(ctx.logSwiftlet).logError(anyString(), anyString());
        BrokerSubscriberId id = BrokerSubscriberId.allocate(ctx, ids, lock);
        id.release();
        id.release();
        id.acquire();
        assertEquals(2, logged.get());
        assertEquals(0, id.getRefCount());
        assertFalse(ids.get(id.getValue()));
        assertFalse(lock.isLocked());
    }
}
