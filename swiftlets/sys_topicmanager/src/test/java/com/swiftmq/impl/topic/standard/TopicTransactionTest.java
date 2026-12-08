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
import com.swiftmq.tools.concurrent.AsyncCompletionCallback;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class TopicTransactionTest {
    static final int ID = 3;

    TopicTransaction transaction;
    TopicSubscription subA;
    TopicSubscription subB;

    @BeforeEach
    void createTransaction() {
        transaction = new TopicTransaction(new TopicManagerContext());
        subA = subscription(ID);
        subB = subscription(ID);
    }

    private static TopicSubscription subscription(int brokerSubscriberId) {
        TopicSubscription sub = mock(TopicSubscription.class);
        when(sub.getBrokerSubscriberId()).thenReturn(brokerSubscriberId);
        when(sub.isRemote()).thenReturn(true);
        return sub;
    }

    private static TopicSubscriberTransaction subscriberTransaction(TopicSubscription sub) {
        TopicSubscriberTransaction subTx = mock(TopicSubscriberTransaction.class);
        when(subTx.getTopicSubscription()).thenReturn(sub);
        when(subTx.getTransaction()).thenReturn(mock(QueuePushTransaction.class));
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
        TopicSubscriberTransaction subTx = transaction.getTopicSubscriberTransaction(sub);
        if (subTx == null) {
            subTx = subscriberTransaction(sub);
            transaction.setTopicSubscriberTransaction(sub.getBrokerSubscriberId(), subTx);
        }
        return subTx;
    }

    private static AsyncCompletionCallback countingCallback(AtomicInteger successes) {
        return new AsyncCompletionCallback() {
            public void done(boolean success) {
                if (success)
                    successes.incrementAndGet();
            }
        };
    }

    private void assertEmpty() {
        assertNull(transaction.subscriberTransactions);
        assertNull(transaction.displacedTransactions);
    }

    // (a) same subscription, same id: the subscriber transaction is reused
    @Test
    void sameSubscriptionReusesSubscriberTransaction() throws Exception {
        TopicSubscriberTransaction first = publish(subA);
        assertSame(first, publish(subA));
        assertSame(first, transaction.getTopicSubscriberTransaction(subA));
        assertNull(transaction.displacedTransactions);

        transaction.commit();
        verify(first, times(1)).commit();
        assertEmpty();
    }

    @Test
    void differentIdsGetOwnSubscriberTransactions() throws Exception {
        TopicSubscription other = subscription(ID + 1);
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txOther = publish(other);
        assertNotSame(txA, txOther);
        assertNull(transaction.displacedTransactions);

        transaction.rollback();
        verify(txA, times(1)).rollback();
        verify(txOther, times(1)).rollback();
        assertEmpty();
    }

    // (b) id reused by a different subscription within one transaction
    @Test
    void reusedIdGetsNewSubscriberTransaction() {
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);
        assertNotSame(txA, txB);
        assertSame(subB, txB.getTopicSubscription());
        assertSame(txB, transaction.getTopicSubscriberTransaction(subB));
        assertEquals(1, transaction.displacedTransactions.size());
        assertSame(txA, transaction.displacedTransactions.get(0));
        // Further publishes to B stay in B's transaction, A's is not displaced twice
        assertSame(txB, publish(subB));
        assertEquals(1, transaction.displacedTransactions.size());
    }

    @Test
    void idReusedTwiceKeepsAllDisplacedTransactions() throws Exception {
        TopicSubscription subC = subscription(ID);
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);
        TopicSubscriberTransaction txC = publish(subC);
        assertNotSame(txB, txC);

        transaction.commit();
        verify(txA, times(1)).commit();
        verify(txB, times(1)).commit();
        verify(txC, times(1)).commit();
        assertEmpty();
    }

    @Test
    void commitCompletesDisplacedAndNewOnce() throws Exception {
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);

        transaction.commit();
        verify(txA, times(1)).commit();
        verify(txB, times(1)).commit();
        verify(txA, never()).rollback();
        verify(txB, never()).rollback();
        assertEmpty();
    }

    @Test
    void rollbackCompletesDisplacedAndNewOnce() throws Exception {
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);

        transaction.rollback();
        verify(txA, times(1)).rollback();
        verify(txB, times(1)).rollback();
        verify(txA, never()).commit();
        verify(txB, never()).commit();
        assertEmpty();
    }

    @Test
    void xaCommitAndRollbackCompleteDisplacedAndNewOnce() throws Exception {
        XidImpl xid = new XidImpl();
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);
        transaction.commit(xid);
        verify(txA, times(1)).commit(xid);
        verify(txB, times(1)).commit(xid);
        assertEmpty();

        TopicSubscriberTransaction txA2 = publish(subA);
        TopicSubscriberTransaction txB2 = publish(subB);
        transaction.rollback(xid);
        verify(txA2, times(1)).rollback(xid);
        verify(txB2, times(1)).rollback(xid);
        assertEmpty();
    }

    @Test
    void asyncCommitAndRollbackCompleteDisplacedAndNewOnce() {
        AtomicInteger successes = new AtomicInteger();
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);
        transaction.commit(countingCallback(successes));
        verify(txA, times(1)).commit(any(AsyncCompletionCallback.class));
        verify(txB, times(1)).commit(any(AsyncCompletionCallback.class));
        assertEquals(1, successes.get(), "final callback fires once after both subscriber commits");
        assertEmpty();

        TopicSubscriberTransaction txA2 = publish(subA);
        TopicSubscriberTransaction txB2 = publish(subB);
        transaction.rollback(countingCallback(successes));
        verify(txA2, times(1)).rollback(any(AsyncCompletionCallback.class));
        verify(txB2, times(1)).rollback(any(AsyncCompletionCallback.class));
        assertEquals(2, successes.get(), "final callback fires once after both subscriber rollbacks");
        assertEmpty();
    }

    // (c) prepare, lockQueues and unlockQueues include displaced transactions
    @Test
    void prepareIncludesDisplaced() throws Exception {
        XidImpl xid = new XidImpl();
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);
        transaction.prepare(xid);
        verify(txA, times(1)).prepare(xid);
        verify(txB, times(1)).prepare(xid);
        // prepare keeps the transactions for the following commit
        assertSame(txB, transaction.getTopicSubscriberTransaction(subB));
        assertEquals(1, transaction.displacedTransactions.size());
    }

    @Test
    void lockAndUnlockQueuesIncludeDisplaced() {
        TopicSubscriberTransaction txA = publish(subA);
        TopicSubscriberTransaction txB = publish(subB);
        transaction.lockQueues();
        verify(txA.getTransaction(), times(1)).lockQueue();
        verify(txB.getTransaction(), times(1)).lockQueue();

        transaction.unlockQueues();
        verify(txA.getTransaction(), times(1)).unlockQueue(false);
        verify(txB.getTransaction(), times(1)).unlockQueue(false);
        assertEmpty();
    }

    // (d) after commit/rollback the transaction holds nothing and is reusable
    @Test
    void transactionIsReusableAfterCommitAndRollback() throws Exception {
        publish(subA);
        publish(subB);
        transaction.commit();
        assertEmpty();

        // B now owns the id from the start: no displacement
        TopicSubscriberTransaction txB = publish(subB);
        assertNull(transaction.displacedTransactions);
        assertSame(txB, publish(subB));
        transaction.rollback();
        verify(txB, times(1)).rollback();
        assertEmpty();
    }

    @Test
    void closedSubscriberTransactionCanBeReplacedAfterDisplacement() throws Exception {
        TopicSubscriberTransaction txA = publish(subA);
        publish(subB);
        // publishToNode on QueueTransactionClosedException frees the slot of B
        transaction.setTopicSubscriberTransaction(ID, null);
        TopicSubscriberTransaction txB2 = publish(subB);
        assertSame(txB2, transaction.getTopicSubscriberTransaction(subB));
        assertEquals(1, transaction.displacedTransactions.size());

        transaction.commit();
        verify(txA, times(1)).commit();
        verify(txB2, times(1)).commit();
        assertEmpty();
    }
}
