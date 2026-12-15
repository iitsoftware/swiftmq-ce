package com.swiftmq.impl.store.standard;

import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.index.IndexAnalyzer;
import com.swiftmq.impl.store.standard.index.MessagePageReference;
import com.swiftmq.impl.store.standard.index.PageDbFixture;
import com.swiftmq.impl.store.standard.index.QueueIndex;
import com.swiftmq.impl.store.standard.index.QueueIndexEntry;
import com.swiftmq.impl.store.standard.index.ReferenceMap;
import com.swiftmq.impl.store.standard.index.ReferenceMaps;
import com.swiftmq.impl.store.standard.index.ReferenceMaps.Counts;
import com.swiftmq.impl.store.standard.index.RootIndex;
import com.swiftmq.impl.store.standard.log.LogRecord;
import com.swiftmq.impl.store.standard.recover.RecoveryManager;
import com.swiftmq.impl.store.standard.transaction.TransactionManager;
import com.swiftmq.impl.store.standard.xa.PreparedLog;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * SWIF-381: the undo of a failed or aborted store transaction reverts exactly its ReferenceMap changes. A shared
 * message whose removal was undone must neither block the next removal forever (refCount too low, activeRefs left
 * above 0) nor be deleted while another queue still references it. Real store fixture with two queues, real
 * TransactionManager, RecoveryManager, cache and indexes; the log manager event loop is emulated synchronously,
 * including the unMarkActive of a written commit record.
 */
class StoreTransactionRefUndoTest {
    static final int N_MESSAGES = 3;
    static final Duration NO_BLOCK = Duration.ofSeconds(10);

    @TempDir
    File dir;
    StoreContext ctx;
    RootIndex rootIndex;
    QueueIndex queueA;
    QueueIndex queueB;
    PersistentStoreImpl storeA;
    PersistentStoreImpl storeB;
    int[] fixturePages;
    int sharedPage;
    final List<LogRecord> logRecords = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        File storeDir = new File(dir, "store");
        StoreContext fixture = TestStores.createContext(storeDir, 4);
        fixturePages = PageDbFixture.build(fixture.stableStore, N_MESSAGES);
        fixture.cacheManager.close();
        ctx = TestStores.createContext(storeDir, 4);
        ctx.logManagerEventLoop = mock(EventLoop.class);
        doAnswer(inv -> {
            processLogOperation(inv.getArgument(0));
            return null;
        }).when(ctx.logManagerEventLoop).submit(any());
        ctx.transactionManager = new TransactionManager(ctx);
        ctx.recoveryManager = new RecoveryManager(ctx);
        ctx.preparedLog = mock(PreparedLog.class);
        rootIndex = new RootIndex(ctx, 0);
        queueA = rootIndex.getQueueIndex("q1");
        queueB = rootIndex.getQueueIndex("q2");
        storeA = store(queueA);
        storeB = store(queueB);

        // one message referenced by both queues
        TextMessageImpl shared = message("shared");
        CompositeStoreTransactionImpl tx = new CompositeStoreTransactionImpl(ctx);
        tx.setPersistentStore(storeA);
        tx.insert(storeEntry(shared));
        tx.setPersistentStore(storeB);
        tx.insert(storeEntry(shared));
        tx.commitTransaction();
        sharedPage = (Integer) shared.getPersistentKey();

        // the map as built at startup
        new IndexAnalyzer(ctx).buildReferences();
        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertEquals(new Counts(1, 0), counts(fixturePages[0]));
        logRecords.clear();
    }

    @AfterEach
    void tearDown() throws Exception {
        ctx.cacheManager.close();
    }

    /**
     * What LogManagerEventProcessor does once a log record is written.
     */
    @SuppressWarnings("unchecked")
    private void processLogOperation(Object operation) {
        if (!(operation instanceof LogRecord))
            return;
        LogRecord record = (LogRecord) operation;
        logRecords.add(record);
        if (record.getCacheReleaseListener() != null)
            record.getCacheReleaseListener().releaseCache();
        List<MessagePageReference> messagePageRefs = record.getMessagePageRefs();
        if (messagePageRefs != null)
            messagePageRefs.forEach(MessagePageReference::unMarkActive);
        if (record.getSemaphore() != null)
            record.getSemaphore().notifySingleWaiter();
        if (record.getCallback() != null)
            record.getCallback().notifyCallbackStack(true);
    }

    private static PersistentStoreImpl store(QueueIndex queueIndex) {
        PersistentStoreImpl store = mock(PersistentStoreImpl.class);
        when(store.getQueueIndex()).thenReturn(queueIndex);
        return store;
    }

    private static TextMessageImpl message(String text) throws Exception {
        TextMessageImpl message = new TextMessageImpl();
        message.setText(text);
        return message;
    }

    private static StoreEntry storeEntry(TextMessageImpl message) {
        StoreEntry storeEntry = new StoreEntry();
        storeEntry.message = message;
        storeEntry.priority = 4;
        storeEntry.deliveryCount = 1;
        storeEntry.expirationTime = -1;
        return storeEntry;
    }

    /**
     * Writes more than a page, then fails.
     */
    static class FailingMessage extends TextMessageImpl {
        public void writeContent(DataOutput out) throws IOException {
            out.write(new byte[2 * TestStores.PAGE_SIZE]);
            throw new IOException("write failed");
        }
    }

    private Counts counts(int pageNo) {
        return ReferenceMaps.counts(ctx.referenceMap.getReference(pageNo, false));
    }

    private boolean pageEmpty(int pageNo) throws Exception {
        Page page = ctx.cacheManager.fetchAndPin(pageNo);
        boolean empty = page.empty;
        ctx.cacheManager.unpin(pageNo);
        return empty;
    }

    private static List<QueueIndexEntry> entries(QueueIndex queueIndex) throws Exception {
        List<QueueIndexEntry> list = new ArrayList<>();
        for (Object o : queueIndex.getEntries())
            list.add((QueueIndexEntry) o);
        queueIndex.unloadPages();
        return list;
    }

    private static QueueIndexEntry entry(QueueIndex queueIndex, int rootPageNo) throws Exception {
        return entries(queueIndex).stream().filter(e -> e.getRootPageNo() == rootPageNo).findFirst().orElseThrow();
    }

    private static QueueIndexEntry missingKey() {
        QueueIndexEntry entry = new QueueIndexEntry();
        entry.setKey(99L);
        entry.setRootPageNo(2);
        entry.setValid(true);
        return entry;
    }

    /**
     * A read transaction on queue A that removes the entries of the given messages and then fails on a key that
     * is not in the index.
     */
    private StoreReadTransactionImpl failingRead(int... rootPages) throws Exception {
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, "q1", queueA, false);
        for (int rootPage : rootPages)
            tx.remove(entry(queueA, rootPage));
        tx.remove(missingKey());
        return tx;
    }

    private void removeAndCommit(QueueIndex queueIndex, int rootPageNo) throws Exception {
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, "q", queueIndex, false);
        tx.remove(entry(queueIndex, rootPageNo));
        tx.commit();
    }

    /**
     * The ReferenceMap equals a fresh buildReferences of the store as it is now, and nothing is left active.
     */
    private void assertReferenceMapMatchesIndex() throws Exception {
        Map<Integer, Counts> live = ReferenceMaps.snapshot(ctx.referenceMap);
        ReferenceMap liveMap = ctx.referenceMap;
        ctx.referenceMap = new ReferenceMap(ctx);
        try {
            new IndexAnalyzer(ctx).buildReferences();
            assertEquals(ReferenceMaps.snapshot(ctx.referenceMap), live, "ReferenceMap differs from a rebuilt one");
        } finally {
            ctx.referenceMap = liveMap;
        }
    }

    /**
     * Removing the shared message from queue B and then from queue A does not block, and only the last removal
     * frees the message pages.
     */
    private void assertSharedMessageRemovableFromBothQueues() {
        assertTimeoutPreemptively(NO_BLOCK, () -> {
            removeAndCommit(queueB, sharedPage);
            assertFalse(pageEmpty(sharedPage), "queue A still references the message");
            assertEquals(new Counts(1, 0), counts(sharedPage));
            removeAndCommit(queueA, sharedPage);
            assertTrue(pageEmpty(sharedPage), "the last removal frees the message pages");
            assertNull(counts(sharedPage));
        }, "a removal blocked on a reference left active by an undone transaction");
        assertEquals(0, ctx.transactionManager.getActiveTransactions());
    }

    static class RecordingCallback extends AsyncCompletionCallback {
        Boolean success = null;

        public void done(boolean success) {
            this.success = success;
        }
    }

    @Test
    void readCommitFailureRestoresTheSharedReference() throws Exception {
        StoreReadTransactionImpl tx = failingRead(sharedPage);
        assertThrows(StoreException.class, tx::commit);

        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertReferenceMapMatchesIndex();
        assertSharedMessageRemovableFromBothQueues();
    }

    @Test
    void readAsyncCommitFailureRestoresTheSharedReference() throws Exception {
        StoreReadTransactionImpl tx = failingRead(sharedPage);
        RecordingCallback callback = new RecordingCallback();
        tx.commit(callback);
        assertEquals(Boolean.FALSE, callback.success);

        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertReferenceMapMatchesIndex();
        assertSharedMessageRemovableFromBothQueues();
    }

    @Test
    void preparedXaReadFailureThenAbortRestoresTheSharedReference() throws Exception {
        StoreReadTransactionImpl tx = failingRead(sharedPage);
        XidImpl xid = mock(XidImpl.class);
        tx.prepare(xid);
        assertThrows(StoreException.class, () -> tx.commit(xid));
        tx.abort(xid);

        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertReferenceMapMatchesIndex();
        assertSharedMessageRemovableFromBothQueues();
    }

    @Test
    void undoneRemovalOfTheLastReferencePutsTheReferenceBack() throws Exception {
        int unshared = fixturePages[0];
        StoreReadTransactionImpl tx = failingRead(unshared);
        assertThrows(StoreException.class, tx::commit);

        assertEquals(new Counts(1, 0), counts(unshared));
        assertFalse(pageEmpty(unshared));
        assertReferenceMapMatchesIndex();

        assertTimeoutPreemptively(NO_BLOCK, () -> removeAndCommit(queueA, unshared));
        assertTrue(pageEmpty(unshared));
        assertNull(counts(unshared));
        assertReferenceMapMatchesIndex();
    }

    @Test
    void compositeInsertFailureRevertsCreatedAndIncrementedReferences() throws Exception {
        TextMessageImpl message = message("new");
        CompositeStoreTransactionImpl tx = new CompositeStoreTransactionImpl(ctx);
        tx.setPersistentStore(storeA);
        tx.insert(storeEntry(message)); // new pages and a new reference
        int newPage = (Integer) message.getPersistentKey();
        tx.setPersistentStore(storeB);
        tx.insert(storeEntry(message)); // incRefCount
        assertEquals(new Counts(2, 0), counts(newPage));
        assertThrows(StoreException.class, () -> tx.insert(storeEntry(new FailingMessage())));
        tx.abortTransaction();

        assertNull(message.getPersistentKey(), "the message must not keep a key to freed pages");
        assertNull(counts(newPage), "no stale reference for the freed pages");
        assertTrue(pageEmpty(newPage));
        assertReferenceMapMatchesIndex();
        assertEquals(N_MESSAGES + 1, entries(queueA).size());
        assertEquals(1, entries(queueB).size());

        // a new message on the freed pages starts with refCount 1
        TextMessageImpl reusing = message("reusing");
        CompositeStoreTransactionImpl next = new CompositeStoreTransactionImpl(ctx);
        next.setPersistentStore(storeA);
        next.insert(storeEntry(reusing));
        next.commitTransaction();
        assertEquals(newPage, reusing.getPersistentKey(), "the freed root page is reused");
        assertEquals(new Counts(1, 0), counts(newPage));
        assertReferenceMapMatchesIndex();
        assertEquals(0, ctx.transactionManager.getActiveTransactions());
    }

    /**
     * Inserts a new message into both queues, removes the shared message and an unshared one from queue A and
     * then fails on a missing key in queue B.
     */
    private CompositeStoreTransactionImpl failingComposite(TextMessageImpl message) throws Exception {
        CompositeStoreTransactionImpl tx = new CompositeStoreTransactionImpl(ctx);
        tx.setPersistentStore(storeA);
        tx.insert(storeEntry(message));
        tx.remove(entry(queueA, sharedPage));
        tx.remove(entry(queueA, fixturePages[0]));
        tx.setPersistentStore(storeB);
        tx.insert(storeEntry(message));
        tx.remove(missingKey());
        return tx;
    }

    private void assertCompositeUndone(TextMessageImpl message, int newPage) throws Exception {
        assertNull(message.getPersistentKey());
        assertNull(counts(newPage));
        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertEquals(new Counts(1, 0), counts(fixturePages[0]));
        assertFalse(pageEmpty(fixturePages[0]));
        assertEquals(N_MESSAGES + 1, entries(queueA).size());
        assertEquals(1, entries(queueB).size());
        assertReferenceMapMatchesIndex();
        assertSharedMessageRemovableFromBothQueues();
    }

    @Test
    void compositeCommitFailureAcrossTwoQueuesThenAbortRevertsAllReferences() throws Exception {
        TextMessageImpl message = message("new");
        CompositeStoreTransactionImpl tx = failingComposite(message);
        int newPage = (Integer) message.getPersistentKey();
        assertThrows(StoreException.class, tx::commitTransaction);
        tx.abortTransaction();
        assertCompositeUndone(message, newPage);
    }

    @Test
    void compositeAsyncCommitFailureRevertsAllReferences() throws Exception {
        TextMessageImpl message = message("new");
        CompositeStoreTransactionImpl tx = failingComposite(message);
        int newPage = (Integer) message.getPersistentKey();
        RecordingCallback callback = new RecordingCallback();
        tx.commitTransaction(callback);
        assertEquals(Boolean.FALSE, callback.success);
        tx.abortTransaction();
        assertCompositeUndone(message, newPage);
    }

    @Test
    void compositeAsyncAbortRevertsAllReferences() throws Exception {
        TextMessageImpl message = message("new");
        CompositeStoreTransactionImpl tx = failingComposite(message);
        int newPage = (Integer) message.getPersistentKey();
        assertThrows(StoreException.class, tx::commitTransaction);
        RecordingCallback callback = new RecordingCallback();
        tx.abortTransaction(callback);
        assertEquals(Boolean.TRUE, callback.success);
        assertCompositeUndone(message, newPage);
    }

    @Test
    void writeTransactionAbortRestoresTheClearedPersistentKey() throws Exception {
        TextMessageImpl message = message("keyed");
        message.setPersistentKey(sharedPage);
        StoreWriteTransactionImpl tx = new StoreWriteTransactionImpl(ctx, "q1", queueA);
        tx.insert(storeEntry(message)); // not referencable: writes a copy and clears the key
        assertNull(message.getPersistentKey());
        tx.abort();

        assertEquals(sharedPage, message.getPersistentKey());
        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertReferenceMapMatchesIndex();
    }

    @Test
    void doubleAbortRevertsNothingTwice() throws Exception {
        StoreReadTransactionImpl read = failingRead(sharedPage);
        assertThrows(StoreException.class, read::commit);
        read.abort();
        read.abort();
        read.abort(new RecordingCallback());
        read.undoReferences(); // even without the closed check
        assertTrue(read.referenceUndoLog.isEmpty());
        assertEquals(new Counts(2, 0), counts(sharedPage));

        TextMessageImpl message = message("new");
        CompositeStoreTransactionImpl composite = failingComposite(message);
        assertThrows(StoreException.class, composite::commitTransaction);
        composite.abortTransaction();
        composite.abortTransaction();
        composite.abortTransaction(new RecordingCallback());
        composite.referenceUndoLog.undo();
        assertEquals(new Counts(2, 0), counts(sharedPage));
        assertEquals(new Counts(1, 0), counts(fixturePages[0]));
        assertReferenceMapMatchesIndex();
        assertSharedMessageRemovableFromBothQueues();
    }

    @Test
    void successfulCommitUnmarksThroughTheLogRecord() throws Exception {
        MessagePageReference ref = ctx.referenceMap.getReference(sharedPage, false);
        StoreReadTransactionImpl tx = new StoreReadTransactionImpl(ctx, "q1", queueA, false);
        tx.remove(entry(queueA, sharedPage));
        tx.commit();

        assertEquals(1, logRecords.size());
        assertEquals(LogRecord.COMMIT, logRecords.get(0).getLogType());
        assertEquals(List.of(ref), logRecords.get(0).getMessagePageRefs(), "the log record unmarks the reference");
        assertEquals(new Counts(1, 0), counts(sharedPage));
        assertTrue(tx.referenceUndoLog.isEmpty(), "committed changes are not undone");
        tx.abort();
        assertEquals(new Counts(1, 0), counts(sharedPage));
        assertFalse(pageEmpty(sharedPage));
        assertReferenceMapMatchesIndex();

        // referencable inserts count as before
        TextMessageImpl message = message("new");
        CompositeStoreTransactionImpl composite = new CompositeStoreTransactionImpl(ctx);
        composite.setPersistentStore(storeA);
        composite.insert(storeEntry(message));
        composite.setPersistentStore(storeB);
        composite.insert(storeEntry(message));
        composite.commitTransaction();
        composite.abortTransaction();
        assertEquals(new Counts(2, 0), counts((Integer) message.getPersistentKey()));
        assertReferenceMapMatchesIndex();
        assertEquals(0, ctx.transactionManager.getActiveTransactions());
    }

    @Test
    void waitingRemovalContinuesWhenTheActiveRemovalIsUndone() throws Exception {
        MessagePageReference ref = new MessagePageReference(ctx, 42, 2);
        assertSame(ref, ref.decRefCountAndMarkActive());
        assertEquals(new Counts(1, 1), ReferenceMaps.counts(ref));

        AtomicReference<MessagePageReference> result = new AtomicReference<>();
        Thread remover = new Thread(() -> result.set(ref.decRefCountAndMarkActive()));
        remover.start();
        while (remover.getState() != Thread.State.WAITING)
            Thread.sleep(1);

        ref.undoDecRefCountAndMarkActive();
        remover.join(NO_BLOCK.toMillis());
        assertFalse(remover.isAlive());
        assertSame(ref, result.get(), "after the undo the waiting removal is no longer the last one");
        assertEquals(new Counts(1, 1), ReferenceMaps.counts(ref));
        ref.unMarkActive();
        assertEquals(new Counts(1, 0), ReferenceMaps.counts(ref));
    }
}
