/*
 * Copyright 2019 IIT Software GmbH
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

package com.swiftmq.impl.store.standard;

import com.swiftmq.impl.store.standard.cache.CacheReleaseListener;
import com.swiftmq.impl.store.standard.index.MessagePageReference;
import com.swiftmq.impl.store.standard.index.QueueIndex;
import com.swiftmq.impl.store.standard.index.ReferenceUndoLog;
import com.swiftmq.impl.store.standard.log.AbortLogRecord;
import com.swiftmq.impl.store.standard.log.CommitLogRecord;
import com.swiftmq.impl.store.standard.xa.PrepareLogRecordImpl;
import com.swiftmq.swiftlet.store.StoreException;
import com.swiftmq.swiftlet.store.StoreTransaction;
import com.swiftmq.tools.concurrent.AsyncCompletionCallback;
import com.swiftmq.tools.concurrent.Semaphore;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class StoreTransactionImpl implements StoreTransaction, CacheReleaseListener {
    StoreContext ctx = null;
    String queueName = null;
    QueueIndex queueIndex = null;
    Semaphore sem = null;
    List journal = null;
    List<Object> keys = null;
    List<MessagePageReference> messagePageRefs = null;
    final ReferenceUndoLog referenceUndoLog = new ReferenceUndoLog();
    final AtomicBoolean closed = new AtomicBoolean(false);
    final AtomicBoolean txIdActive = new AtomicBoolean(false);
    PrepareLogRecordImpl prepareLogRecord = null;
    long txId = -1;

    public StoreTransactionImpl(StoreContext ctx, String queueName, QueueIndex queueIndex) {
        this.ctx = ctx;
        this.queueName = queueName;
        this.queueIndex = queueIndex;
        sem = new Semaphore();
        keys = new ArrayList();
    }

    /**
     * Creates the txId of the next store operation. Every acquired txId must be released exactly once by
     * releaseTxId(): a leaked txId keeps the next checkpoint from completing, and every createTxId waits for it.
     */
    protected void acquireTxId() {
        releaseTxId(); // never overwrite (and so leak) an active txId
        txId = ctx.transactionManager.createTxId();
        txIdActive.set(true);
    }

    /**
     * Releases the txId acquired by acquireTxId(). No-op if there is none or it is already released.
     */
    protected void releaseTxId() {
        if (txIdActive.compareAndSet(true, false))
            ctx.transactionManager.removeTxId(txId);
    }

    protected void addMessagePageReference(MessagePageReference ref) {
        if (ref != null) {
            if (messagePageRefs == null)
                messagePageRefs = new ArrayList<>();
            messagePageRefs.add(ref);
        }
    }

    /**
     * The commit record is submitted: the reference changes are final, LogManagerEventProcessor unmarks the
     * active references once it is written.
     */
    protected void referencesCommitted() {
        referenceUndoLog.forget();
    }

    /**
     * Reverts the ReferenceMap changes of the journal before the journal itself is undone. A second call reverts
     * nothing.
     */
    protected void undoReferences() {
        referenceUndoLog.undo();
        messagePageRefs = null; // reverted, never to be unmarked by a commit record
    }

    protected boolean checkClosedAsync(AsyncCompletionCallback callback) {
        if (closed.get()) {
            callback.setException(new StoreException("Transaction is closed"));
            callback.notifyCallbackStack(false);
        }
        return closed.get();
    }

    protected AsyncCompletionCallback createLocalCallback(AsyncCompletionCallback callback) {
        return new AsyncCompletionCallback(callback) {
            public void done(boolean success) {
                releaseTxId();
                close();
                if (!success)
                    next.setException(getException());
            }
        };
    }

    /**
     * Logs a failed store operation and returns the StoreException to report. Keeps the message of the cause,
     * or its class if there is no message.
     */
    protected StoreException failure(String operation, Exception e) {
        ctx.logSwiftlet.logError("sys$store", toString() + "/" + operation + " failed, queue=" + queueName + ", exception=" + e);
        return new StoreException(e.getMessage() != null ? e.getMessage() : e.toString());
    }

    /**
     * A commit failed before its log record was written. Undoes the journal (abort semantics), releases the txId
     * and closes the transaction, so a later abort() is a no-op.
     *
     * @return the failure to throw
     */
    protected StoreException rollbackFailedCommit(String operation, Exception e) {
        StoreException failure = failure(operation, e);
        try {
            undoReferences();
            if (journal != null && journal.size() > 0) {
                Semaphore undone = new Semaphore();
                ctx.recoveryManager.abort(new AbortLogRecord(txId, undone, journal, this, null));
                undone.waitHere();
            }
        } catch (Exception ae) {
            failure(operation + ", undo", ae);
        } finally {
            releaseTxId();
            close();
        }
        return failure;
    }

    /**
     * Async variant of rollbackFailedCommit: the failure is reported through localCallback (which releases the
     * txId and closes the transaction) once the undo is logged.
     */
    protected void rollbackFailedCommit(String operation, Exception e, AsyncCompletionCallback localCallback) {
        localCallback.setException(failure(operation, e));
        undoReferences();
        if (journal != null && journal.size() > 0) {
            try {
                ctx.recoveryManager.abort(new AbortLogRecord(txId, null, journal, this, new AsyncCompletionCallback() {
                    public void done(boolean success) {
                        localCallback.notifyCallbackStack(false);
                    }
                }));
                return;
            } catch (Exception ae) {
                failure(operation + ", undo", ae);
            }
        }
        localCallback.notifyCallbackStack(false);
    }

    public void releaseCache() {
        try {
            queueIndex.unloadPages();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public void commit()
            throws StoreException {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/commit...");
        if (closed.get())
            throw new StoreException("Transaction is closed");
        try {
            if (journal != null && journal.size() > 0) {
                ctx.recoveryManager.commit(new CommitLogRecord(txId, sem, journal, this, null, messagePageRefs));
                referencesCommitted();
                sem.waitHere();
            }
        } catch (Exception e) {
            throw rollbackFailedCommit("commit", e);
        }
        releaseTxId();
        close();
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/commit...done.");
    }

    public void commit(AsyncCompletionCallback callback) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/commit (callback) ...");
        AsyncCompletionCallback localCallback = createLocalCallback(callback);
        if (checkClosedAsync(localCallback))
            return;
        commitJournal(localCallback);
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/commit (callback) ... done.");
    }

    protected void commitJournal(AsyncCompletionCallback localCallback) {
        if (journal != null && journal.size() > 0) {
            try {
                ctx.recoveryManager.commit(new CommitLogRecord(txId, null, journal, this, localCallback, messagePageRefs));
                referencesCommitted();
            } catch (Exception e) {
                rollbackFailedCommit("commit", e, localCallback);
            }
        } else
            localCallback.notifyCallbackStack(true);
    }

    /**
     * Undoes the journal, releases the txId and closes the transaction. A closed transaction (committed, aborted,
     * or closed by a failed commit) has nothing left to undo: abort returns quietly, so callers may abort after
     * any failure.
     */
    public void abort()
            throws StoreException {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/abort...");
        if (closed.get()) {
            if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/abort, already closed");
            return;
        }
        try {
            undoReferences();
            if (journal != null && journal.size() > 0) {
                ctx.recoveryManager.abort(new AbortLogRecord(txId, sem, journal, this, null));
                sem.waitHere();
            }
        } catch (Exception e) {
            throw failure("abort", e);
        } finally {
            releaseTxId();
            close();
        }
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/abort...done.");
    }

    public void abort(AsyncCompletionCallback callback) {
        if (closed.get()) {
            if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/abort (callback), already closed");
            callback.notifyCallbackStack(true);
            return;
        }
        AsyncCompletionCallback localCallback = createLocalCallback(callback);
        undoReferences();
        if (journal != null && journal.size() > 0) {
            try {
                ctx.recoveryManager.abort(new AbortLogRecord(txId, null, journal, this, localCallback));
            } catch (Exception e) {
                localCallback.setException(failure("abort", e));
                localCallback.notifyCallbackStack(false);
            }
        } else
            localCallback.notifyCallbackStack(true);
    }

    protected void close() {
        if (journal != null)
            journal.clear(); // GC
        if (keys != null)
            keys.clear();
        closed.set(true);
    }

    public String toString() {
        return "queueIndex=" + queueIndex;
    }
}
