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

import com.swiftmq.jms.XidImpl;
import com.swiftmq.swiftlet.queue.QueuePushTransaction;
import com.swiftmq.swiftlet.store.CompositeStoreTransaction;
import com.swiftmq.tools.concurrent.AsyncCompletionCallback;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.BitSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class TopicTransactionTest {
    TopicManagerContext ctx;
    BitSet ids;
    ReentrantLock lock;
    TopicTransaction transaction;
    TopicSubscription remoteSub;
    TopicSubscription durableSub;

    interface Close {
        void close(TopicTransaction transaction) throws Exception;
    }

    @BeforeEach
    void setUp() {
        ctx = new TopicManagerContext();
        ids = new BitSet();
        lock = new ReentrantLock();
        transaction = new TopicTransaction(ctx);
        remoteSub = subscription(true);
        durableSub = subscription(false);
    }

    // A subscription holding a freshly allocated id (refCount 1 = the subscription's hold)
    private TopicSubscription subscription(boolean remote) {
        BrokerSubscriberId id = BrokerSubscriberId.allocate(ctx, ids, lock);
        TopicSubscription sub = mock(TopicSubscription.class);
        when(sub.getBrokerSubscriberIdHandle()).thenReturn(id);
        when(sub.getBrokerSubscriberId()).thenReturn(id.getValue());
        when(sub.isRemote()).thenReturn(remote);
        when(sub.isDurable()).thenReturn(!remote);
        return sub;
    }

    private static TopicSubscriberTransaction subscriberTransaction(TopicSubscription sub) {
        TopicSubscriberTransaction subTx = mock(TopicSubscriberTransaction.class);
        when(subTx.getTopicSubscription()).thenReturn(sub);
        when(subTx.getTransaction()).thenReturn(mock(QueuePushTransaction.class));
        when(subTx.isPersistentMessageIncluded()).thenReturn(true);
        doAnswer(inv -> {
            ((AsyncCompletionCallback) inv.getArgument(0)).notifyCallbackStack(true);
            return null;
        }).when(subTx).commit(any(AsyncCompletionCallback.class));
        doAnswer(inv -> {
            ((AsyncCompletionCallback) inv.getArgument(0)).notifyCallbackStack(true);
            return null;
        }).when(subTx).rollback(any(AsyncCompletionCallback.class));
        return subTx;
    }

    // Same lookup/create sequence as TopicBroker.publishToNode
    private TopicSubscriberTransaction publish(TopicSubscription sub) {
        TopicSubscriberTransaction subTx = transaction.getTopicSubscriberTransaction(sub.getBrokerSubscriberId());
        if (subTx == null) {
            subTx = subscriberTransaction(sub);
            transaction.setTopicSubscriberTransaction(sub.getBrokerSubscriberId(), subTx);
        }
        return subTx;
    }

    private static BrokerSubscriberId id(TopicSubscription sub) {
        return sub.getBrokerSubscriberIdHandle();
    }

    // The subscription leaves its PredicateNode
    private static void removeSubscription(TopicSubscription sub) {
        id(sub).release();
    }

    private boolean reserved(TopicSubscription sub) {
        return ids.get(sub.getBrokerSubscriberId());
    }

    private static AsyncCompletionCallback countingCallback(AtomicInteger successes) {
        return new AsyncCompletionCallback() {
            public void done(boolean success) {
                if (success)
                    successes.incrementAndGet();
            }
        };
    }

    static Stream<Arguments> closeOperations() {
        XidImpl xid = new XidImpl();
        return Stream.of(
                Arguments.of("commit()", (Close) TopicTransaction::commit),
                Arguments.of("commit(xid)", (Close) t -> t.commit(xid)),
                Arguments.of("commit(callback)", (Close) t -> {
                    AtomicInteger successes = new AtomicInteger();
                    t.commit(countingCallback(successes));
                    assertEquals(1, successes.get());
                }),
                Arguments.of("rollback()", (Close) TopicTransaction::rollback),
                Arguments.of("rollback(xid)", (Close) t -> t.rollback(xid)),
                Arguments.of("rollback(callback)", (Close) t -> {
                    AtomicInteger successes = new AtomicInteger();
                    t.rollback(countingCallback(successes));
                    assertEquals(1, successes.get());
                }),
                Arguments.of("unlockQueues", (Close) TopicTransaction::unlockQueues),
                Arguments.of("prepare->commit(xid)", (Close) t -> {
                    t.prepare(xid);
                    assertNotNull(t.subscriberTransactions, "prepare keeps the slots");
                    t.commit(xid);
                }),
                Arguments.of("prepare->rollback(xid)", (Close) t -> {
                    t.prepare(xid);
                    assertNotNull(t.subscriberTransactions, "prepare keeps the slots");
                    t.rollback(xid);
                })
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("closeOperations")
    void slotKeepsIdReservedUntilTransactionCloses(String name, Close close) throws Exception {
        publish(remoteSub);
        publish(durableSub);
        assertEquals(2, id(remoteSub).getRefCount());
        assertEquals(2, id(durableSub).getRefCount());

        removeSubscription(remoteSub);
        removeSubscription(durableSub);
        assertTrue(reserved(remoteSub), "open transaction keeps the id reserved");
        assertTrue(reserved(durableSub), "open transaction keeps the id reserved");
        BrokerSubscriberId next = BrokerSubscriberId.allocate(ctx, ids, lock);
        assertNotEquals(remoteSub.getBrokerSubscriberId(), next.getValue());
        assertNotEquals(durableSub.getBrokerSubscriberId(), next.getValue());

        close.close(transaction);

        assertNull(transaction.subscriberTransactions);
        assertFalse(reserved(remoteSub), name + " frees the id");
        assertFalse(reserved(durableSub), name + " frees the id");
        assertEquals(0, id(remoteSub).getRefCount());
        assertEquals(0, id(durableSub).getRefCount());
        assertTrue(ids.get(next.getValue()), "unrelated id stays reserved");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("closeOperations")
    void closeLeavesLiveSubscriptionHold(String name, Close close) throws Exception {
        publish(remoteSub);
        close.close(transaction);
        assertEquals(1, id(remoteSub).getRefCount(), name + " releases the slot reference only");
        assertTrue(reserved(remoteSub));
    }

    @Test
    void closingTwiceReleasesOnce() throws Exception {
        publish(remoteSub);
        transaction.commit();
        transaction.rollback();
        transaction.unlockQueues();
        assertEquals(1, id(remoteSub).getRefCount());
    }

    @Test
    void parentTxCommitKeepsSlotsUntilUnlockQueues() throws Exception {
        publish(remoteSub);
        removeSubscription(remoteSub);
        transaction.setParentTx(mock(CompositeStoreTransaction.class));
        transaction.lockQueues();
        transaction.commit();
        assertNotNull(transaction.subscriberTransactions);
        assertTrue(reserved(remoteSub), "parent tx commit does not close the slots");

        transaction.unlockQueues();
        assertNull(transaction.subscriberTransactions);
        assertFalse(reserved(remoteSub));
    }

    @Test
    void closedSubscriberTransactionSlotResetReleasesReference() {
        publish(remoteSub);
        assertEquals(2, id(remoteSub).getRefCount());

        // publishToNode on QueueTransactionClosedException
        transaction.setTopicSubscriberTransaction(remoteSub.getBrokerSubscriberId(), null);
        assertNull(transaction.getTopicSubscriberTransaction(remoteSub.getBrokerSubscriberId()));
        assertEquals(1, id(remoteSub).getRefCount());

        removeSubscription(remoteSub);
        assertFalse(reserved(remoteSub));

        // resetting an empty slot again is a no-op
        transaction.setTopicSubscriberTransaction(remoteSub.getBrokerSubscriberId(), null);
        assertEquals(0, id(remoteSub).getRefCount());
    }

    @Test
    void sameSubscriptionPublishingTwiceAcquiresOnce() throws Exception {
        TopicSubscriberTransaction first = publish(remoteSub);
        assertSame(first, publish(remoteSub));
        // Setting the same subscriber transaction into its slot again does not count twice
        transaction.setTopicSubscriberTransaction(remoteSub.getBrokerSubscriberId(), first);
        assertEquals(2, id(remoteSub).getRefCount());

        transaction.commit();
        verify(first, times(1)).commit();
        assertEquals(1, id(remoteSub).getRefCount());
    }

    @Test
    void replacingSlotReleasesPreviousAndAcquiresNew() {
        TopicSubscription other = subscription(true);
        TopicSubscriberTransaction first = publish(remoteSub);
        int slot = remoteSub.getBrokerSubscriberId();

        // a different subscriber transaction of the same subscription: count unchanged
        transaction.setTopicSubscriberTransaction(slot, subscriberTransaction(remoteSub));
        assertNotSame(first, transaction.getTopicSubscriberTransaction(slot));
        assertEquals(2, id(remoteSub).getRefCount());

        // a subscriber transaction of another subscription moves the slot reference
        transaction.setTopicSubscriberTransaction(slot, subscriberTransaction(other));
        assertEquals(1, id(remoteSub).getRefCount());
        assertEquals(2, id(other).getRefCount());
    }

    @Test
    void subscriptionWithoutIdHandleIsIgnored() throws Exception {
        TopicSubscription lookup = mock(TopicSubscription.class);
        when(lookup.isRemote()).thenReturn(true);
        transaction.setTopicSubscriberTransaction(0, subscriberTransaction(lookup));
        transaction.commit();
        assertNull(transaction.subscriberTransactions);
    }
}
