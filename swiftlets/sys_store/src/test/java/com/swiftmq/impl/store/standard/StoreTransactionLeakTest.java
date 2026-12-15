package com.swiftmq.impl.store.standard;

import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.index.PageDbFixture;
import com.swiftmq.impl.store.standard.index.QueueIndex;
import com.swiftmq.impl.store.standard.index.QueueIndexEntry;
import com.swiftmq.impl.store.standard.log.LogRecord;
import com.swiftmq.impl.store.standard.log.SyncLogOperation;
import com.swiftmq.impl.store.standard.recover.RecoveryManager;
import com.swiftmq.impl.store.standard.transaction.TransactionManager;
import com.swiftmq.impl.store.standard.xa.PreparedLog;
import com.swiftmq.impl.store.standard.xa.PrepareLogRecordImpl;
import com.swiftmq.jms.TextMessageImpl;
import com.swiftmq.jms.XidImpl;
import com.swiftmq.swiftlet.store.StoreEntry;
import com.swiftmq.swiftlet.store.StoreException;
import com.swiftmq.swiftlet.threadpool.EventLoop;
import com.swiftmq.tools.concurrent.AsyncCompletionCallback;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataOutput;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.*;

/**
 * SWIF-381: a failed store transaction must not leak its txId (a leaked txId keeps the checkpoint from completing
 * and blocks every createTxId), and its partial changes must be undone. Real TransactionManager, RecoveryManager,
 * cache and queue index; the log manager event loop is emulated synchronously.
 */
class StoreTransactionLeakTest {
    static final String QUEUE = "q1";
    static final int QUEUE_HEAD = 1;
    static final int N_MESSAGES = 3;

    @TempDir
    File dir;
    StoreContext ctx;
    QueueIndex queueIndex;
    final List<LogRecord> logRecords = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        File storeDir = new File(dir, "store");
        StoreContext fixture = TestStores.createContext(storeDir, 4);
        PageDbFixture.build(fixture.stableStore, N_MESSAGES);
        fixture.cacheManager.close();
        // reopen: the free page list is built from page.db, so new pages do not reuse the fixture's pages
        ctx = TestStores.createContext(storeDir, 4);
        ctx.logManagerEventLoop = mock(EventLoop.class);
        doAnswer(inv -> {
            processLogOperation(inv.getArgument(0));
            return null;
        }).when(ctx.logManagerEventLoop).submit(any());
        ctx.transactionManager = new TransactionManager(ctx);
        ctx.recoveryManager = new RecoveryManager(ctx);
        ctx.preparedLog = mock(PreparedLog.class);
        queueIndex = new QueueIndex(ctx, QUEUE_HEAD);
    }

    @AfterEach
    void tearDown() throws Exception {
        ctx.cacheManager.close();
    }

    /**
     * What LogManagerEventProcessor does once a log record is written.
     */
    private void processLogOperation(Object operation) {
        if (!(operation instanceof LogRecord))
            return;
        LogRecord record = (LogRecord) operation;
        logRecords.add(record);
        if (record.getCacheReleaseListener() != null)
            record.getCacheReleaseListener().releaseCache();
        if (record.getSemaphore() != null)
            record.getSemaphore().notifySingleWaiter();
        if (record.getCallback() != null)
            record.getCallback().notifyCallbackStack(true);
    }

    private long logged(int logType) {
        return logRecords.stream().filter(r -> r.getLogType() == logType).count();
    }

    private record PageState(int pageNo, boolean empty, byte[] data) {
    }

    private List<PageState> snapshot() throws Exception {
        List<PageState> pages = new ArrayList<>();
        for (int pageNo = 0; pageNo < ctx.stableStore.getNumberPages(); pageNo++) {
            Page page = ctx.cacheManager.fetchAndPin(pageNo);
            pages.add(new PageState(pageNo, page.empty, page.empty ? null : page.data.clone()));
            ctx.cacheManager.unpin(pageNo);
        }
        return pages;
    }

    private void assertPagesEqual(List<PageState> before) throws Exception {
        List<PageState> after = snapshot();
        for (int i = 0; i < after.size(); i++) {
            PageState a = after.get(i);
            if (i >= before.size()) {
                assertTrue(a.empty(), "page " + a.pageNo() + " allocated by the failed transaction must be free again");
                continue;
            }
            PageState b = before.get(i);
            assertEquals(b.empty(), a.empty(), "empty flag of page " + a.pageNo());
            if (!b.empty())
                assertArrayEquals(b.data(), a.data(), "content of page " + a.pageNo());
        }
    }

    private List<QueueIndexEntry> entries() throws Exception {
        List<QueueIndexEntry> list = new ArrayList<>();
        for (Object o : queueIndex.getEntries())
            list.add((QueueIndexEntry) o);
        queueIndex.unloadPages();
        return list;
    }

    private static QueueIndexEntry missingKey() {
        QueueIndexEntry entry = new QueueIndexEntry();
        entry.setKey(99L);
        entry.setRootPageNo(QUEUE_HEAD + 1);
        entry.setValid(true);
        return entry;
    }

    /**
     * Removes an existing key, then fails on a key that is not in the index.
     */
    private StoreReadTransactionImpl failingReadTransaction() throws Exception {
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, QUEUE, queueIndex, false);
        tx.remove(entries().get(0));
        tx.remove(missingKey());
        return tx;
    }

    private void assertNoActiveTransactionAndCheckpointCompletes() {
        TransactionManager tm = ctx.transactionManager;
        assertEquals(0, tm.getActiveTransactions(), "txId leaked or released twice");
        tm.lockForCheckPoint();
        verify(ctx.logManagerEventLoop).submit(isA(SyncLogOperation.class));
        tm.checkPointDone();
        assertFalse(tm.isCheckPointInProgress());
    }

    static class RecordingCallback extends AsyncCompletionCallback {
        int calls = 0;
        Boolean success = null;
        Exception exception = null;

        public void done(boolean success) {
            calls++;
            this.success = success;
            this.exception = getException();
        }
    }

    @Test
    void readCommitFailureUndoesRemovalsAndReleasesTxId() throws Exception {
        List<PageState> before = snapshot();
        StoreReadTransactionImpl tx = failingReadTransaction();

        StoreException e = assertThrows(StoreException.class, tx::commit);
        assertTrue(e.getMessage().contains("not found"), e.getMessage());
        assertTrue(tx.closed.get());
        assertEquals(1, logged(LogRecord.ABORT), "the partial removal must be undone through an abort record");
        assertEquals(0, logged(LogRecord.COMMIT));
        assertPagesEqual(before);
        assertEquals(N_MESSAGES, entries().size());
        verify(ctx.logSwiftlet).logError(eq("sys$store"), contains("queue=" + QUEUE));

        // the caller aborts after any failure: no exception, no second release
        assertDoesNotThrow(() -> tx.abort());
        assertDoesNotThrow(() -> tx.abort());
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void readCommitAsyncFailureUndoesRemovalsAndReportsTheException() throws Exception {
        List<PageState> before = snapshot();
        StoreReadTransactionImpl tx = failingReadTransaction();

        RecordingCallback callback = new RecordingCallback();
        tx.commit(callback);
        assertEquals(1, callback.calls);
        assertEquals(Boolean.FALSE, callback.success);
        assertInstanceOf(StoreException.class, callback.exception);
        assertTrue(callback.exception.getMessage().contains("not found"), callback.exception.getMessage());
        assertTrue(tx.closed.get());
        assertEquals(1, logged(LogRecord.ABORT));
        assertPagesEqual(before);
        assertEquals(N_MESSAGES, entries().size());

        RecordingCallback abortCallback = new RecordingCallback();
        tx.abort(abortCallback);
        assertEquals(Boolean.TRUE, abortCallback.success);
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void readCommitXaFailureUndoesRemovalsAndReleasesTxId() throws Exception {
        List<PageState> before = snapshot();
        StoreReadTransactionImpl tx = failingReadTransaction();
        XidImpl xid = mock(XidImpl.class);
        tx.prepare(xid);
        verify(ctx.preparedLog).add(any(PrepareLogRecordImpl.class));

        assertThrows(StoreException.class, () -> tx.commit(xid));
        verify(ctx.preparedLog, times(1)).remove(any(PrepareLogRecordImpl.class));
        assertPagesEqual(before);

        assertDoesNotThrow(() -> tx.abort(xid));
        verify(ctx.preparedLog, times(1)).remove(any(PrepareLogRecordImpl.class));
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void readCommitSuccessIsUnchanged() throws Exception {
        List<QueueIndexEntry> entries = entries();
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, QUEUE, queueIndex, false);
        tx.remove(entries.get(0));
        tx.commit();
        assertEquals(1, logged(LogRecord.COMMIT));
        assertEquals(0, logged(LogRecord.ABORT));
        assertEquals(N_MESSAGES - 1, entries().size());
        assertTrue(ctx.cacheManager.fetchAndPin(entries.get(0).getRootPageNo()).empty, "message page deleted");
        ctx.cacheManager.unpin(entries.get(0).getRootPageNo());
        assertDoesNotThrow(() -> tx.abort());
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void readAbortAfterFailedCommitAllowsANewCommitOfTheSameKey() throws Exception {
        failingReadTransactionCommitted();
        QueueIndexEntry first = entries().get(0);
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, QUEUE, queueIndex, false);
        tx.remove(first);
        tx.commit();
        assertEquals(N_MESSAGES - 1, entries().size());
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    private void failingReadTransactionCommitted() throws Exception {
        StoreReadTransactionImpl tx = failingReadTransaction();
        assertThrows(StoreException.class, tx::commit);
    }

    @Test
    void abortWithCallbackAndEmptyJournalReleasesTxId() throws Exception {
        StoreWriteTransactionImpl tx = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        assertEquals(1, ctx.transactionManager.getActiveTransactions());
        RecordingCallback callback = new RecordingCallback();
        tx.abort(callback);
        assertEquals(Boolean.TRUE, callback.success);
        assertTrue(tx.closed.get());
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void readAbortWithCallbackDoesNotReleaseAForeignTxId() throws Exception {
        // a read transaction holds no txId before commit: its abort must not decrement the counter
        StoreWriteTransactionImpl other = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, QUEUE, queueIndex, false);
        RecordingCallback callback = new RecordingCallback();
        tx.abort(callback);
        assertEquals(Boolean.TRUE, callback.success);
        assertEquals(1, ctx.transactionManager.getActiveTransactions());
        other.abort();
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void doubleAbortNeitherThrowsNorReleasesTwice() throws Exception {
        StoreWriteTransactionImpl tx = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        tx.abort();
        assertDoesNotThrow(() -> tx.abort());
        RecordingCallback callback = new RecordingCallback();
        tx.abort(callback);
        assertEquals(Boolean.TRUE, callback.success);
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    /**
     * Writes more than a page, then fails: the insert leaves allocated message pages in the journal.
     */
    static class FailingMessage extends TextMessageImpl {
        public void writeContent(DataOutput out) throws IOException {
            byte[] chunk = new byte[512];
            for (int i = 0; i < 2 * TestStores.PAGE_SIZE / chunk.length; i++)
                out.write(chunk);
            throw new IOException();
        }
    }

    private static StoreEntry storeEntry(TextMessageImpl message) {
        StoreEntry storeEntry = new StoreEntry();
        storeEntry.message = message;
        storeEntry.priority = 4;
        storeEntry.deliveryCount = 1;
        storeEntry.expirationTime = -1;
        return storeEntry;
    }

    @Test
    void failedInsertThenAbortRestoresThePagesAndReleasesTxId() throws Exception {
        List<PageState> before = snapshot();
        StoreWriteTransactionImpl tx = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        StoreException e = assertThrows(StoreException.class, () -> tx.insert(storeEntry(new FailingMessage())));
        assertEquals(IOException.class.getName(), e.getMessage(), "no message: the exception class is reported");
        assertFalse(tx.journal.isEmpty(), "the insert allocated message pages");
        verify(ctx.logSwiftlet).logError(eq("sys$store"), contains("queue=" + QUEUE));

        tx.abort();
        assertTrue(tx.closed.get());
        assertEquals(1, logged(LogRecord.ABORT));
        assertPagesEqual(before);
        assertEquals(N_MESSAGES, entries().size());
        assertDoesNotThrow(() -> tx.abort());
        assertNoActiveTransactionAndCheckpointCompletes();

        // the next insert starts a new message instead of continuing on the undone pages
        TextMessageImpl message = new TextMessageImpl();
        message.setText("after");
        StoreWriteTransactionImpl next = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        next.insert(storeEntry(message));
        next.commit();
        List<QueueIndexEntry> entries = entries();
        assertEquals(N_MESSAGES + 1, entries.size());
        StoreEntry read = queueIndex.get(entries.get(N_MESSAGES));
        queueIndex.unloadPages();
        assertEquals("after", ((TextMessageImpl) read.message).getText());
        assertEquals(0, ctx.transactionManager.getActiveTransactions());
    }

    @Test
    void failedPrepareUndoesTheInsertsAndReleasesTxId() throws Exception {
        List<PageState> before = snapshot();
        TextMessageImpl message = new TextMessageImpl();
        message.setText("prepared");
        StoreWriteTransactionImpl tx = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        tx.insert(storeEntry(message));
        doThrow(new IOException("prepared log full")).when(ctx.preparedLog).add(any());

        StoreException e = assertThrows(StoreException.class, () -> tx.prepare(mock(XidImpl.class)));
        assertEquals("prepared log full", e.getMessage());
        verify(ctx.preparedLog, never()).remove(any());
        assertTrue(tx.closed.get());
        assertPagesEqual(before);
        assertEquals(N_MESSAGES, entries().size());
        assertDoesNotThrow(() -> tx.abort());
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void preparedWriteTransactionReleasesEachTxIdOnce() throws Exception {
        TextMessageImpl message = new TextMessageImpl();
        message.setText("xa");
        XidImpl xid = mock(XidImpl.class);
        StoreWriteTransactionImpl tx = new StoreWriteTransactionImpl(ctx, QUEUE, queueIndex);
        tx.insert(storeEntry(message));
        tx.prepare(xid);
        assertEquals(0, ctx.transactionManager.getActiveTransactions(), "prepare releases its txId");
        tx.abort(xid);
        assertEquals(N_MESSAGES, entries().size());
        verify(ctx.preparedLog).remove(any(PrepareLogRecordImpl.class));
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void compositeAbortWithCallbackAfterFailedInsertReleasesTxId() throws Exception {
        PersistentStoreImpl store = mock(PersistentStoreImpl.class);
        when(store.getQueueIndex()).thenReturn(queueIndex);
        CompositeStoreTransactionImpl tx = new CompositeStoreTransactionImpl(ctx);
        tx.setPersistentStore(store);
        TextMessageImpl message = new TextMessageImpl() {
            public void writeContent(DataOutput out) throws IOException {
                throw new IOException("no page written");
            }
        };
        assertThrows(StoreException.class, () -> tx.insert(storeEntry(message)));
        assertEquals(1, ctx.transactionManager.getActiveTransactions());
        RecordingCallback callback = new RecordingCallback();
        tx.abortTransaction(callback);
        assertEquals(Boolean.TRUE, callback.success);
        assertEquals(0, ctx.transactionManager.getActiveTransactions(), "the async abort releases the txId");
        assertDoesNotThrow(() -> tx.abortTransaction());
        assertNoActiveTransactionAndCheckpointCompletes();
    }

    @Test
    void compositeAbortAfterFailedInsertRestoresThePages() throws Exception {
        List<PageState> before = snapshot();
        PersistentStoreImpl store = mock(PersistentStoreImpl.class);
        when(store.getQueueIndex()).thenReturn(queueIndex);
        CompositeStoreTransactionImpl tx = new CompositeStoreTransactionImpl(ctx);
        tx.setPersistentStore(store);
        assertThrows(StoreException.class, () -> tx.insert(storeEntry(new FailingMessage())));
        tx.abortTransaction();
        assertPagesEqual(before);
        assertDoesNotThrow(() -> tx.abortTransaction());
        assertNoActiveTransactionAndCheckpointCompletes();
    }
}
