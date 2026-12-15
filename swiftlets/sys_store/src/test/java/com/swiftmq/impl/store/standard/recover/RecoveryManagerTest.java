package com.swiftmq.impl.store.standard.recover;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.TestStores;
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
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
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
}
