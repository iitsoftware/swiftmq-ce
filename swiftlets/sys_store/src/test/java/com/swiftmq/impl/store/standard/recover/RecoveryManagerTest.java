package com.swiftmq.impl.store.standard.recover;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.TestStores;
import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.index.IndexAnalyzer;
import com.swiftmq.impl.store.standard.log.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class RecoveryManagerTest {
    static final long MAGIC = 4711L;

    @TempDir
    File dir;
    StoreContext ctx;
    RandomAccessFile logFile;

    @BeforeEach
    void setUp() throws Exception {
        ctx = TestStores.createContext(new File(dir, "store"), 4);
        logFile = new RandomAccessFile(new File(dir, LogManager.FILENAME), "rw");
        ctx.logManager = mock(LogManager.class);
        when(ctx.logManager.getLogFile()).thenReturn(logFile);
    }

    @AfterEach
    void tearDown() throws Exception {
        logFile.close();
        ctx.cacheManager.close();
    }

    /**
     * Records the analyzer of the restart as a spy, optionally with a failing consistency check.
     */
    class SpyingRecoveryManager extends RecoveryManager {
        IndexAnalyzer analyzer;
        RuntimeException checkFailure;

        SpyingRecoveryManager() {
            super(RecoveryManagerTest.this.ctx);
        }

        protected IndexAnalyzer createIndexAnalyzer() {
            analyzer = spy(super.createIndexAnalyzer());
            if (checkFailure != null)
                doThrow(checkFailure).when(analyzer).checkConsistency(anyBoolean());
            return analyzer;
        }
    }

    private File marker() {
        return RecoveryManager.checkRequiredMarker(ctx.stableStore.getFilename());
    }

    private void writeMarker() throws Exception {
        Files.writeString(marker().toPath(), "Store check");
    }

    /**
     * A page referenced by nobody but not free: the consistency check frees it.
     */
    private int writeOrphan() throws Exception {
        int pageNo = 2;
        Page page = ctx.stableStore.createPage(pageNo);
        page.empty = false;
        ctx.stableStore.put(page);
        ctx.stableStore.sync();
        return pageNo;
    }

    private void writeLog(byte[] content) throws Exception {
        logFile.setLength(0);
        logFile.seek(0);
        logFile.write(content);
    }

    private static byte[] startRecord() throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bos);
        out.writeInt(LogRecord.START);
        new StartLogRecord(MAGIC).writeContent(out, true);
        return bos.toByteArray();
    }

    private static byte[] commitRecord(int pageNo) throws Exception {
        List<LogAction> journal = new ArrayList<>();
        journal.add(new InsertLogAction(pageNo));
        CommitLogRecord record = new CommitLogRecord(1, null, journal, null, null);
        record.setMagic(MAGIC);
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bos);
        out.writeInt(LogRecord.COMMIT);
        record.writeContent(out, true);
        return bos.toByteArray();
    }

    private static byte[] concat(byte[]... parts) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        for (byte[] part : parts)
            bos.write(part);
        return bos.toByteArray();
    }

    private static byte[] intBytes(int value) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        new DataOutputStream(bos).writeInt(value);
        return bos.toByteArray();
    }

    private void assertRestartedCleanly() throws Exception {
        verify(ctx.logManager, times(1)).initLogFile();
        assertTrue(ctx.stableStore.getNumberPages() > 0);
        assertNotNull(ctx.stableStore.get(0));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8, 9})
    void shortLogDoesNotThrow(int length) throws Exception {
        byte[] content = new byte[length];
        content[Math.min(3, length - 1)] = LogRecord.START; // starts like a START record, but is cut off
        writeLog(content);
        assertDoesNotThrow(() -> new RecoveryManager(ctx).restart(true));
        assertRestartedCleanly();
    }

    @Test
    void unknownFirstRecordTypeEndsTheLog() throws Exception {
        writeLog(concat(intBytes(99), new byte[20]));
        assertDoesNotThrow(() -> new RecoveryManager(ctx).restart(true));
        assertRestartedCleanly();
    }

    @Test
    void unknownRecordTypeAfterStartEndsTheLog() throws Exception {
        writeLog(concat(startRecord(), intBytes(99), new byte[20]));
        assertDoesNotThrow(() -> new RecoveryManager(ctx).restart(true));
        assertRestartedCleanly();
        verify(ctx.logSwiftlet).logInformation(anyString(), eq("RecoveryManager/restart, 0 transactions rolled forward"));
    }

    @Test
    void commitBeforeUnknownRecordIsReplayed() throws Exception {
        // Replay semantics unchanged: the complete commit record is rolled forward, the garbage behind it ends the log
        int pageNo = 6; // beyond the store: forceEnsure has to extend it during replay
        writeLog(concat(startRecord(), commitRecord(pageNo), intBytes(99)));
        new RecoveryManager(ctx).restart(true);
        verify(ctx.logSwiftlet).logInformation(anyString(), eq("RecoveryManager/restart, 1 transactions rolled forward"));
        assertRestartedCleanly();
        // The inserted page is referenced by nobody: the consistency check has freed it again
        assertTrue(ctx.stableStore.getNumberPages() > pageNo);
        assertTrue(ctx.stableStore.get(pageNo).empty);
    }

    @Test
    void emptyLogSkipsReplay() throws Exception {
        writeLog(new byte[0]);
        assertDoesNotThrow(() -> new RecoveryManager(ctx).restart(true));
        assertRestartedCleanly();
    }

    @Test
    void markerNextToPageDb() {
        assertEquals(new File(ctx.stableStore.getFilename()).getAbsoluteFile().getParentFile(), marker().getParentFile());
        assertEquals("page.db.check-required", marker().getName());
    }

    @Test
    void markerForcesTheConsistencyCheckAfterANormalShutdown() throws Exception {
        writeLog(startRecord());
        int orphan = writeOrphan();
        writeMarker();
        SpyingRecoveryManager rm = new SpyingRecoveryManager();
        rm.restart(true);
        verify(rm.analyzer).checkConsistency(true);
        assertTrue(ctx.stableStore.get(orphan).empty, "the requested check must free the orphaned page");
        assertFalse(marker().exists(), "the marker must be consumed by the completed check");
        verify(ctx.logSwiftlet).logInformation(anyString(), contains("consistency check requested by store check"));
        assertRestartedCleanly();
    }

    @Test
    void startOnlyLogWithoutMarkerRunsNoCheck() throws Exception {
        writeLog(startRecord());
        int orphan = writeOrphan();
        SpyingRecoveryManager rm = new SpyingRecoveryManager();
        rm.restart(true);
        verify(rm.analyzer, never()).checkConsistency(anyBoolean());
        assertFalse(ctx.stableStore.get(orphan).empty, "no check after a normal shutdown");
        assertFalse(marker().exists());
        assertRestartedCleanly();
    }

    @Test
    void markerIsKeptWhenTheConsistencyCheckThrows() throws Exception {
        writeLog(startRecord());
        writeMarker();
        SpyingRecoveryManager rm = new SpyingRecoveryManager();
        rm.checkFailure = new IllegalStateException("check failure");
        Exception e = assertThrows(IllegalStateException.class, () -> rm.restart(true));
        assertEquals("check failure", e.getMessage());
        assertTrue(marker().exists(), "the next start must check again");
        verify(ctx.logManager, never()).initLogFile();
    }

    @Test
    void startWithoutRecoveryAfterTheRecoveryStartChecksOnlyOnce() throws Exception {
        // StoreSwiftletImpl.startup: startStore(true), stopStore(), startStore(false)
        writeLog(startRecord());
        writeMarker();
        SpyingRecoveryManager first = new SpyingRecoveryManager();
        first.restart(true);
        verify(first.analyzer).checkConsistency(true);
        SpyingRecoveryManager second = new SpyingRecoveryManager();
        second.restart(false);
        verify(second.analyzer, never()).checkConsistency(anyBoolean());
        assertFalse(marker().exists());
    }

    @Test
    void startWithoutRecoveryDoesNotConsumeTheMarker() throws Exception {
        writeLog(startRecord());
        writeMarker();
        SpyingRecoveryManager rm = new SpyingRecoveryManager();
        rm.restart(false);
        verify(rm.analyzer, never()).checkConsistency(anyBoolean());
        assertTrue(marker().exists(), "only the recovery start checks with repair and consumes the marker");
    }

    @Test
    void analyzePropertyStillForcesTheCheck() throws Exception {
        writeLog(startRecord());
        int orphan = writeOrphan();
        System.setProperty(RecoveryManager.PROP_ANALYZE, "true");
        try {
            SpyingRecoveryManager rm = new SpyingRecoveryManager();
            rm.restart(true);
            verify(rm.analyzer).checkConsistency(true);
            assertTrue(ctx.stableStore.get(orphan).empty);
        } finally {
            System.clearProperty(RecoveryManager.PROP_ANALYZE);
            new File("rootindex.analyze").delete();
        }
    }
}
