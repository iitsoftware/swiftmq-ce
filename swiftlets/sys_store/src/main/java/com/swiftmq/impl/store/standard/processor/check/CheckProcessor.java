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

package com.swiftmq.impl.store.standard.processor.check;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.cache.CacheManager;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.impl.store.standard.index.StoreVerifier;
import com.swiftmq.impl.store.standard.log.CheckPointFinishedListener;
import com.swiftmq.impl.store.standard.processor.check.po.Close;
import com.swiftmq.impl.store.standard.processor.check.po.EventVisitor;
import com.swiftmq.impl.store.standard.processor.check.po.RunCheck;
import com.swiftmq.impl.store.standard.processor.check.po.StartCheck;
import com.swiftmq.impl.store.standard.recover.RecoveryManager;
import com.swiftmq.mgmt.Entity;
import com.swiftmq.swiftlet.threadpool.EventLoop;
import com.swiftmq.tools.concurrent.Semaphore;
import com.swiftmq.tools.pipeline.POObject;

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Online store check ('check' command): verifies a copy of page.db with the structural {@link StoreVerifier},
 * read-only.
 * <p>
 * A check checks the free disk space, initiates a checkpoint and only copies page.db to {@value #TMP_DIR} next to it
 * in {@link #checkpointFinished()}, so the store is frozen for the copy only. The verification runs afterwards on its
 * own event loop with an offline StableStore and a private CacheManager on the copy; it never touches the live store
 * (stable store, cache, reference map). The result goes to the log Swiftlet and to the usage entity 'check'; the copy
 * is always deleted, also on failure and on router shutdown.
 * <p>
 * A check with findings writes the marker {@value RecoveryManager#CHECK_REQUIRED_FILENAME} next to page.db. It forces
 * the consistency check with repair at the next router start, which otherwise only runs after a crash.
 * <p>
 * Thread model: StartCheck and Close run on the control loop "sys$store.check", the copy on the log manager thread
 * (checkpoint), RunCheck on "sys$store.check.verify". The verification has its own loop so that the control loop can
 * reject a second check while one is running.
 */
public class CheckProcessor implements EventVisitor, CheckPointFinishedListener {
    public static final String TMP_DIR = "check-tmp";
    public static final String STATUS_OK = "ok";
    public static final String STATUS_INCONSISTENT = "inconsistent";
    public static final String STATUS_FAILED = "failed";
    static final String USAGE_ENTITY = "latest";
    static final String PROGRESS_LABEL = "store check";
    // Free space required on top of the size of page.db, the copy is at most as large as page.db
    static final long DEFAULT_SPACE_MARGIN = 64L * 1024L * 1024L;
    static final long CLOSE_TIMEOUT = 30000;
    private static final String NAME = "sys$store";
    private static final int CACHE_MIN_SIZE = 64;
    private static final int CACHE_MAX_SIZE = 256;
    private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    enum State {
        IDLE,
        CHECKPOINT, // accepted, waiting for the checkpoint
        COPY,       // copying page.db during the checkpoint
        VERIFY      // verifying the copy
    }

    private final StoreContext ctx;
    private final File pageDbFile;
    private final File tmpDir;
    private final File checkRequiredMarker;
    private final EventLoop eventLoop;
    private final EventLoop verifyLoop;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition stateChanged = lock.newCondition();
    private State state = State.IDLE;     // guarded by lock
    private boolean closed = false;       // guarded by lock
    private StableStore copyStore = null; // guarded by lock, closed on shutdown to abort the verification
    private long startTime = 0;
    long spaceMargin = DEFAULT_SPACE_MARGIN;
    PrintStream progressStream = System.out;

    public CheckProcessor(StoreContext ctx) {
        this.ctx = ctx;
        pageDbFile = new File(ctx.stableStore.getFilename()).getAbsoluteFile();
        tmpDir = new File(pageDbFile.getParentFile(), TMP_DIR);
        checkRequiredMarker = RecoveryManager.checkRequiredMarker(pageDbFile.getPath());
        // Left over if the router was killed during a check
        deleteTmpDir();
        eventLoop = ctx.threadpoolSwiftlet.createEventLoop("sys$store.check", list -> list.forEach(e -> ((POObject) e).accept(CheckProcessor.this)));
        verifyLoop = ctx.threadpoolSwiftlet.createEventLoop("sys$store.check.verify", list -> list.forEach(e -> ((POObject) e).accept(CheckProcessor.this)));
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/created");
    }

    /**
     * Overridden by tests.
     */
    protected StoreVerifier createVerifier(StoreContext checkCtx) {
        return new StoreVerifier(checkCtx);
    }

    File getTmpDir() {
        return tmpDir;
    }

    File getCheckRequiredMarker() {
        return checkRequiredMarker;
    }

    State getState() {
        lock.lock();
        try {
            return state;
        } finally {
            lock.unlock();
        }
    }

    private void setState(State newState) {
        lock.lock();
        try {
            state = newState;
            stateChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public void enqueue(POObject po) {
        eventLoop.submit(po);
    }

    public void visit(StartCheck po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/" + po + " ...");
        String error = null;
        if (getState() != State.IDLE)
            error = "Can't start check: another check is active right now!";
        else {
            // Only this loop leaves IDLE, so the state can't change until it is set below
            File dir = pageDbFile.getParentFile();
            long size = pageDbFile.length();
            long usable = dir.getUsableSpace();
            if (usable - size < spaceMargin)
                error = "Can't start check: insufficient disk space in " + dir + " to copy page.db (size " + size + " bytes + margin " + spaceMargin + " bytes, usable " + usable + " bytes)";
        }
        if (error != null) {
            ctx.logSwiftlet.logError(NAME, toString() + "/" + error);
            po.setException(error);
            po.setSuccess(false);
        } else {
            setState(State.CHECKPOINT);
            startTime = System.currentTimeMillis();
            deleteTmpDir();
            ctx.logSwiftlet.logInformation(NAME, toString() + "/Store check started, page.db is copied to " + tmpDir + " during the next checkpoint");
            ctx.transactionManager.initiateCheckPoint(this);
            po.setSuccess(true);
        }
        Semaphore sem = po.getSemaphore();
        if (sem != null)
            sem.notifySingleWaiter();
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/" + po + " done");
    }

    // Called from the LogManager after a Checkpoint has been performed and before the Transaction Manager
    // is restarted. Only copies page.db; must not throw, other checkpoint listeners are called after it.
    public void checkpointFinished() {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/checkpointFinished ...");
        boolean pending;
        boolean copy;
        lock.lock();
        try {
            pending = state == State.CHECKPOINT;
            copy = pending && !closed;
            if (pending) {
                state = copy ? State.COPY : State.IDLE;
                stateChanged.signalAll();
            }
        } finally {
            lock.unlock();
        }
        if (!copy) {
            // Router shutdown before the checkpoint
            if (pending)
                deleteTmpDir();
            return;
        }
        Exception copyException = null;
        try {
            if (!tmpDir.mkdirs() && !tmpDir.isDirectory())
                throw new IOException("unable to create directory " + tmpDir);
            ctx.stableStore.copy(tmpDir.getPath());
        } catch (Exception e) {
            copyException = e;
        }
        boolean submit;
        lock.lock();
        try {
            submit = !closed;
            state = submit ? State.VERIFY : State.IDLE;
            stateChanged.signalAll();
        } finally {
            lock.unlock();
        }
        if (submit)
            verifyLoop.submit(new RunCheck(copyException));
        else
            deleteTmpDir();
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/checkpointFinished done");
    }

    public void visit(RunCheck po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/" + po + " ...");
        StoreVerifier.Result result = null;
        String failure = null;
        CacheManager cache = null;
        StableStore store = null;
        try {
            if (po.getCopyException() != null)
                throw new Exception("copy of page.db failed: " + po.getCopyException());
            StoreContext checkCtx = new StoreContext(ctx);
            store = new StableStore(checkCtx, tmpDir.getPath(), 0, true, false);
            checkCtx.stableStore = store;
            boolean aborted;
            lock.lock();
            try {
                aborted = closed;
                if (!aborted)
                    copyStore = store;
            } finally {
                lock.unlock();
            }
            if (aborted)
                throw new Exception("aborted by router shutdown");
            cache = new CacheManager(checkCtx, store, CACHE_MIN_SIZE, CACHE_MAX_SIZE);
            checkCtx.cacheManager = cache;
            StoreVerifier verifier = createVerifier(checkCtx);
            verifier.setProgressStream(progressStream);
            verifier.setProgressLabel(PROGRESS_LABEL);
            result = verifier.run(false);
        } catch (Exception e) {
            failure = e.toString();
            if (isClosed())
                failure = "aborted by router shutdown (" + failure + ")";
        } finally {
            lock.lock();
            try {
                copyStore = null;
            } finally {
                lock.unlock();
            }
            closeQuietly(cache, store);
            deleteTmpDir();
        }
        report(result, failure);
        setState(State.IDLE);
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/" + po + " done");
    }

    private boolean isClosed() {
        lock.lock();
        try {
            return closed;
        } finally {
            lock.unlock();
        }
    }

    private void closeQuietly(CacheManager cache, StableStore store) {
        try {
            if (cache != null)
                cache.close(); // closes the store
            else if (store != null)
                store.close();
        } catch (Exception e) {
            if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/close of the copy failed: " + e);
        }
    }

    private void report(StoreVerifier.Result result, String failure) {
        long duration = System.currentTimeMillis() - startTime;
        String status;
        int nPages = 0;
        int nFindings = 0;
        String detail;
        if (result == null) {
            status = STATUS_FAILED;
            detail = failure;
            ctx.logSwiftlet.logError(NAME, toString() + "/Store check failed: " + failure);
        } else {
            nPages = result.getNumberPages();
            nFindings = result.getFindings().size();
            for (StoreVerifier.Finding finding : result.getFindings())
                ctx.logSwiftlet.logWarning(NAME, toString() + "/Store check finding: " + finding);
            // Any finding forces the consistency check at the next router start: it repairs the store and frees
            // orphaned pages (leaked space only)
            boolean requested = nFindings > 0 && requestCheckAtNextStart(nFindings);
            String notRequested = ", unable to request the consistency check, start the router with -D" + RecoveryManager.PROP_ANALYZE + "=true to run it";
            if (result.hasInconsistency()) {
                status = STATUS_INCONSISTENT;
                detail = nFindings + " findings in " + nPages + " pages" + (requested ? ", the store is repaired at the next router start" : notRequested);
                ctx.logSwiftlet.logError(NAME, toString() + "/Store check: page.db is inconsistent, " + detail);
            } else {
                status = STATUS_OK;
                if (nFindings == 0)
                    detail = "no findings in " + nPages + " pages";
                else
                    detail = nFindings + " findings (orphaned pages only) in " + nPages + " pages" + (requested ? ", they are freed at the next router start" : notRequested);
                ctx.logSwiftlet.logInformation(NAME, toString() + "/Store check: page.db is consistent, " + detail);
            }
        }
        ctx.logSwiftlet.logInformation(NAME, toString() + "/Store check finished, status=" + status + ", duration=" + duration + " ms");
        if (progressStream != null)
            progressStream.println("+++ " + PROGRESS_LABEL + ": done, status=" + status + ", " + detail);
        publish(status, nPages, nFindings, detail);
    }

    /**
     * Writes the check-required marker, never throws.
     *
     * @return true if the marker has been written
     */
    private boolean requestCheckAtNextStart(int nFindings) {
        try {
            Files.writeString(checkRequiredMarker.toPath(), "Store check at " + LocalDateTime.now().format(TIME_FORMAT) + ": " + nFindings + " findings\n");
            ctx.logSwiftlet.logInformation(NAME, toString() + "/Store check: " + checkRequiredMarker + " written, the consistency check will run at the next router start");
            return true;
        } catch (Exception e) {
            ctx.logSwiftlet.logError(NAME, toString() + "/Store check: unable to write " + checkRequiredMarker + ": " + e);
            return false;
        }
    }

    private void publish(String status, int nPages, int nFindings, String detail) {
        try {
            String[] names = ctx.checkList.getEntityNames();
            if (names != null) {
                for (String name : names)
                    ctx.checkList.removeEntity(ctx.checkList.getEntity(name));
            }
            Entity entity = ctx.checkList.createEntity();
            entity.setName(USAGE_ENTITY);
            entity.createCommands();
            entity.getProperty("check-time").setValue(LocalDateTime.now().format(TIME_FORMAT));
            entity.getProperty("status").setValue(status);
            entity.getProperty("number-pages").setValue(nPages);
            entity.getProperty("number-findings").setValue(nFindings);
            entity.getProperty("detail").setValue(detail);
            ctx.checkList.addEntity(entity);
        } catch (Exception e) {
            ctx.logSwiftlet.logError(NAME, toString() + "/unable to publish the store check result: " + e);
        }
    }

    private void deleteTmpDir() {
        File[] files = tmpDir.listFiles();
        if (files != null) {
            for (File file : files) {
                if (!file.delete())
                    ctx.logSwiftlet.logError(NAME, toString() + "/unable to delete " + file);
            }
        }
        if (tmpDir.exists() && !tmpDir.delete())
            ctx.logSwiftlet.logError(NAME, toString() + "/unable to delete " + tmpDir);
    }

    public void visit(Close po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/" + po + " ...");
        po.getSemaphore().notifySingleWaiter();
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/" + po + " done");
    }

    /**
     * Rejects nothing new after it, aborts a running verification, waits until the copy is deleted.
     */
    public void close() {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/close ...");
        Semaphore sem = new Semaphore();
        eventLoop.submit(new Close(sem));
        sem.waitHere();
        eventLoop.close();
        StableStore abortStore;
        lock.lock();
        try {
            closed = true;
            abortStore = copyStore;
        } finally {
            lock.unlock();
        }
        // Closing the copy makes the verifier fail fast with an I/O error
        if (abortStore != null) {
            try {
                abortStore.close();
            } catch (Exception e) {
                if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/abort: " + e);
            }
        }
        lock.lock();
        try {
            long remaining = TimeUnit.MILLISECONDS.toNanos(CLOSE_TIMEOUT);
            while ((state == State.COPY || state == State.VERIFY) && remaining > 0)
                remaining = stateChanged.awaitNanos(remaining);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            lock.unlock();
        }
        verifyLoop.close();
        deleteTmpDir();
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(NAME, toString() + "/close done");
    }

    public String toString() {
        return "CheckProcessor";
    }
}
