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

package com.swiftmq.impl.queue.standard.queue;

import com.swiftmq.impl.queue.standard.QueueManagerImpl;
import com.swiftmq.impl.queue.standard.SwiftletContext;
import com.swiftmq.jms.MessageImpl;
import com.swiftmq.jms.XidImpl;
import com.swiftmq.swiftlet.log.LogSwiftlet;
import com.swiftmq.swiftlet.queue.AbstractQueue;
import com.swiftmq.swiftlet.queue.MessageEntry;
import com.swiftmq.swiftlet.queue.QueueException;
import com.swiftmq.swiftlet.store.*;
import com.swiftmq.swiftlet.trace.TraceSpace;
import com.swiftmq.tools.concurrent.AsyncCompletionCallback;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.jms.DeliveryMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.*;

/**
 * A MessageQueue must abort every store transaction it created itself when an operation fails before the
 * transaction was committed. Otherwise the store keeps its txId counted, the next checkpoint never completes and
 * every later send and ack blocks forever (SWIF-381). The queue's in-memory state must match the store afterwards.
 */
class MessageQueueStoreTxLeakTest {
    PersistentStore pStore;
    CacheImpl cache;
    MessageQueue queue;
    List<StoreWriteTransaction> writeTxs = new ArrayList<>();
    List<StoreReadTransaction> readTxs = new ArrayList<>();
    Map<Object, MessageImpl> stored = new HashMap<>();
    int inserts = 0;
    int failInsertAt = -1;
    int removes = 0;
    int failRemoveAt = -1;
    boolean failCommit = false;
    boolean failPrepare = false;

    static class Callback extends AsyncCompletionCallback {
        Boolean success = null;

        public void done(boolean success) {
            this.success = success;
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        SwiftletContext ctx = mock(SwiftletContext.class);
        ctx.queueSpace = mock(TraceSpace.class);
        ctx.logSwiftlet = mock(LogSwiftlet.class);
        ctx.queueManager = mock(QueueManagerImpl.class);
        ctx.storeSwiftlet = mock(StoreSwiftlet.class);
        pStore = mock(PersistentStore.class);
        when(pStore.getStoreEntries()).thenReturn(new ArrayList());
        when(pStore.createWriteTransaction()).thenAnswer(inv -> {
            StoreWriteTransaction tx = mock(StoreWriteTransaction.class);
            doAnswer(i -> {
                if (++inserts == failInsertAt)
                    throw new StoreException("insert failed");
                StoreEntry se = i.getArgument(0);
                se.key = "key-" + inserts;
                stored.put(se.key, se.message);
                return null;
            }).when(tx).insert(any(StoreEntry.class));
            stubCompletion(tx);
            writeTxs.add(tx);
            return tx;
        });
        // a message dropped from the cache is reloaded from the store
        when(pStore.get(any())).thenAnswer(inv -> {
            StoreEntry se = new StoreEntry();
            se.key = inv.getArgument(0);
            se.message = stored.get(se.key);
            return se;
        });
        when(pStore.createReadTransaction(anyBoolean())).thenAnswer(inv -> {
            StoreReadTransaction tx = mock(StoreReadTransaction.class);
            doAnswer(i -> {
                if (++removes == failRemoveAt)
                    throw new StoreException("remove failed");
                return null;
            }).when(tx).remove(any());
            stubCompletion(tx);
            readTxs.add(tx);
            return tx;
        });
        NonPersistentStore nStore = mock(NonPersistentStore.class);
        cache = new CacheImpl(100, -1, pStore, nStore);
        cache.setCacheTable(new HashMap());
        queue = new MessageQueue(ctx, cache, pStore, nStore, 0);
        queue.setQueueName("testqueue");
        queue.setPersistenceMode(AbstractQueue.AS_MESSAGE);
        queue.startQueue();
    }

    private void stubCompletion(StoreTransaction tx) throws StoreException {
        doAnswer(i -> {
            if (failCommit)
                throw new StoreException("commit failed");
            return null;
        }).when(tx).commit();
        doAnswer(i -> {
            AsyncCompletionCallback cb = i.getArgument(0);
            if (failCommit)
                cb.setException(new StoreException("commit failed"));
            cb.notifyCallbackStack(!failCommit);
            return null;
        }).when(tx).commit(any(AsyncCompletionCallback.class));
        doAnswer(i -> {
            if (failPrepare)
                throw new StoreException("prepare failed");
            return null;
        }).when(tx).prepare(any());
    }

    private static MessageImpl message(int i) throws Exception {
        MessageImpl message = new MessageImpl();
        message.setJMSDeliveryMode(DeliveryMode.PERSISTENT);
        message.setJMSMessageID("ID:msg-" + i);
        return message;
    }

    private Object pushTx(int from, int n) throws Exception {
        Object tx = queue.createPushTransaction();
        for (int i = from; i < from + n; i++)
            queue.putMessage(tx, message(i));
        return tx;
    }

    private Object pullTx(int n) throws Exception {
        Object tx = queue.createPullTransaction();
        for (int i = 0; i < n; i++)
            assertNotNull(queue.getMessage(tx, null, -1, 0));
        return tx;
    }

    private void fill(int n) throws Exception {
        queue.commit(pushTx(100, n));
        writeTxs.clear();
    }

    private long size() throws Exception {
        return assertTimeoutPreemptively(Duration.ofSeconds(5), () -> queue.getNumberQueueMessages(), "queue still async active");
    }

    private void assertQueueStillUsable(long expectedSize) throws Exception {
        failInsertAt = -1;
        failRemoveAt = -1;
        failCommit = false;
        failPrepare = false;
        writeTxs.clear();
        queue.commit(pushTx(200, 2));
        assertEquals(1, writeTxs.size());
        verify(writeTxs.get(0)).commit();
        verify(writeTxs.get(0), never()).abort();
        assertEquals(expectedSize + 2, size());
    }

    @Test
    void pushCommitSuccessCommitsAndNeverAborts() throws Exception {
        queue.commit(pushTx(0, 3));
        assertEquals(1, writeTxs.size());
        verify(writeTxs.get(0), times(3)).insert(any());
        verify(writeTxs.get(0)).commit();
        verify(writeTxs.get(0), never()).abort();
        assertEquals(3, size());
        assertEquals(3, cache.getCurrentMessages());
    }

    @Test
    void pushCommitInsertFailureAbortsAndUndoesInserts() throws Exception {
        failInsertAt = 2;
        assertThrows(QueueException.class, () -> queue.commit(pushTx(0, 3)));
        assertEquals(1, writeTxs.size());
        verify(writeTxs.get(0), times(1)).abort();
        verify(writeTxs.get(0), never()).commit();
        assertEquals(0, size());
        assertEquals(0, cache.getCurrentMessages());
        assertFalse(queue.duplicateBacklog.contains("ID:msg-0"), "undone message left in the duplicate backlog");
        assertQueueStillUsable(0);
    }

    @Test
    void pushCommitFirstInsertFailureAbortsTransactionCreatedByInsert() throws Exception {
        failInsertAt = 1;
        assertThrows(QueueException.class, () -> queue.commit(pushTx(0, 2)));
        assertEquals(1, writeTxs.size());
        verify(writeTxs.get(0), times(1)).abort();
        assertEquals(0, size());
        assertQueueStillUsable(0);
    }

    @Test
    void pushCommitStoreCommitFailureAbortsAndUndoesInserts() throws Exception {
        failCommit = true;
        assertThrows(QueueException.class, () -> queue.commit(pushTx(0, 2)));
        verify(writeTxs.get(0), times(1)).abort();
        assertEquals(0, size());
        assertEquals(0, cache.getCurrentMessages());
        assertQueueStillUsable(0);
    }

    @Test
    void asyncPushCommitInsertFailureAbortsAndReportsException() throws Exception {
        fill(1);
        failInsertAt = 2;
        Callback callback = new Callback();
        queue.commit(pushTx(0, 3), callback);
        assertEquals(Boolean.FALSE, callback.success);
        // the async commit hands the original exception to the callback, unchanged
        assertInstanceOf(StoreException.class, callback.getException());
        assertEquals("insert failed", callback.getException().getMessage());
        assertEquals(1, writeTxs.size());
        verify(writeTxs.get(0), times(1)).abort();
        verify(writeTxs.get(0), never()).commit(any(AsyncCompletionCallback.class));
        assertEquals(1, size());
        assertEquals(1, cache.getCurrentMessages());

        failInsertAt = -1;
        writeTxs.clear();
        Callback ok = new Callback();
        queue.commit(pushTx(10, 2), ok);
        assertEquals(Boolean.TRUE, ok.success);
        verify(writeTxs.get(0)).commit(any(AsyncCompletionCallback.class));
        verify(writeTxs.get(0), never()).abort();
        assertEquals(3, size());
    }

    @Test
    void pushCommitWithCompositeTransactionDoesNotAbortIt() throws Exception {
        CompositeStoreTransaction composite = mock(CompositeStoreTransaction.class);
        doAnswer(i -> {
            if (++inserts == 2)
                throw new StoreException("insert failed");
            return null;
        }).when(composite).insert(any(StoreEntry.class));
        queue.setCompositeStoreTransaction(null, composite);
        assertThrows(QueueException.class, () -> queue.commit(pushTx(0, 3)));
        verify(composite, never()).abort();
        verify(composite, never()).commit();
        verify(pStore, never()).createWriteTransaction();
        assertEquals(0, size());
        assertEquals(0, cache.getCurrentMessages());

        queue.setCompositeStoreTransaction(null, null);
        assertQueueStillUsable(0);
    }

    @Test
    void pullCommitStoreCommitFailureAbortsAndKeepsMessages() throws Exception {
        fill(2);
        Object tx = pullTx(2);
        failCommit = true;
        assertThrows(QueueException.class, () -> queue.commit(tx));
        assertEquals(1, readTxs.size());
        verify(readTxs.get(0), times(1)).abort();
        assertEquals(2, size(), "messages still in the store must stay in the queue");

        // the rollback unlocks them, they are delivered again
        failCommit = false;
        queue.rollback(tx, false);
        readTxs.clear();
        queue.commit(pullTx(2));
        verify(readTxs.get(0)).commit();
        verify(readTxs.get(0), never()).abort();
        assertEquals(0, size());
        assertQueueStillUsable(0);
    }

    @Test
    void pullCommitRemoveFailureAbortsAndKeepsMessages() throws Exception {
        fill(3);
        Object tx = pullTx(3);
        failRemoveAt = 2;
        assertThrows(QueueException.class, () -> queue.commit(tx));
        assertEquals(1, readTxs.size());
        verify(readTxs.get(0), times(1)).abort();
        verify(readTxs.get(0), never()).commit();
        assertEquals(3, size());
        queue.rollback(tx, false);
        assertQueueStillUsable(3);
    }

    @Test
    void asyncPullCommitRemoveFailureAbortsAndReportsException() throws Exception {
        fill(2);
        Object tx = pullTx(2);
        failRemoveAt = 2;
        Callback callback = new Callback();
        queue.commit(tx, callback);
        assertEquals(Boolean.FALSE, callback.success);
        assertNotNull(callback.getException());
        verify(readTxs.get(0), times(1)).abort();
        verify(readTxs.get(0), never()).commit(any(AsyncCompletionCallback.class));
        assertEquals(2, size());
        assertQueueStillUsable(2);
    }

    @Test
    void xaPreparePushInsertFailureAbortsAndUndoesInserts() throws Exception {
        failInsertAt = 2;
        Object tx = pushTx(0, 3);
        assertThrows(QueueException.class, () -> queue.prepare(tx, mock(XidImpl.class)));
        assertEquals(1, writeTxs.size());
        verify(writeTxs.get(0), times(1)).abort();
        verify(writeTxs.get(0), never()).prepare(any());
        assertEquals(0, size());
        assertQueueStillUsable(0);
    }

    @Test
    void xaPreparePushStoreFailureAbortsAndUndoesInserts() throws Exception {
        failPrepare = true;
        Object tx = pushTx(0, 2);
        assertThrows(QueueException.class, () -> queue.prepare(tx, mock(XidImpl.class)));
        verify(writeTxs.get(0), times(1)).abort();
        assertEquals(0, size());
        assertQueueStillUsable(0);
    }

    @Test
    void xaPreparePullStoreFailureAbortsAndRollbackReleasesMessages() throws Exception {
        fill(2);
        Object tx = pullTx(2);
        failPrepare = true;
        XidImpl xid = mock(XidImpl.class);
        assertThrows(QueueException.class, () -> queue.prepare(tx, xid));
        verify(readTxs.get(0), times(1)).abort();
        // the pulled messages are still in the transaction, the rollback unlocks them
        queue.rollback(tx, xid, false);
        failPrepare = false;
        assertNotNull(queue.getMessage(queue.createPullTransaction(), null, -1, 0));
        assertEquals(2, size());
    }

    @Test
    void xaPrepareAndCommitSuccessNeverAborts() throws Exception {
        XidImpl xid = mock(XidImpl.class);
        Object tx = pushTx(0, 2);
        queue.prepare(tx, xid);
        queue.commit(tx, xid);
        verify(writeTxs.get(0)).prepare(xid);
        verify(writeTxs.get(0)).commit(xid);
        verify(writeTxs.get(0), never()).abort();
        assertEquals(2, size());
    }

    @Test
    void acknowledgeFailureAbortsAndKeepsMessageLocked() throws Exception {
        fill(1);
        Object tx = queue.createPullTransaction();
        MessageEntry me = queue.getMessage(tx, null, -1, 0);
        failCommit = true;
        assertThrows(QueueException.class, () -> queue.acknowledgeMessage(tx, me.getMessageIndex()));
        verify(readTxs.get(0), times(1)).abort();
        assertEquals(1, size());
        assertNull(queue.getMessage(queue.createPullTransaction(), null, -1, 0), "message must stay locked by its transaction");
        queue.rollback(tx, false);
        assertQueueStillUsable(1);
    }

    @Test
    void removeMessageByIndexFailureAbortsAndKeepsMessage() throws Exception {
        fill(1);
        failCommit = true;
        StoreId storeId = (StoreId) queue.getQueueIndex().first();
        assertThrows(QueueException.class, () -> queue.removeMessageByIndex(storeId));
        verify(readTxs.get(0), times(1)).abort();
        assertEquals(1, size());
        assertNotNull(queue.getMessageByIndex(storeId));
        assertQueueStillUsable(1);
    }
}
