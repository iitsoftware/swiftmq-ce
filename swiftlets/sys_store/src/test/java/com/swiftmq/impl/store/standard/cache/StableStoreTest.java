package com.swiftmq.impl.store.standard.cache;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.TestStores;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.File;
import java.io.RandomAccessFile;
import java.nio.file.Files;

import static org.junit.jupiter.api.Assertions.*;

class StableStoreTest {
    static final int INITIAL_PAGES = 4;

    @TempDir
    File dir;
    StoreContext ctx;
    StableStore store;

    @BeforeEach
    void setUp() throws Exception {
        ctx = TestStores.createContext(dir, INITIAL_PAGES);
        store = ctx.stableStore;
    }

    @AfterEach
    void tearDown() throws Exception {
        ctx.cacheManager.close();
    }

    private Page dataPage(int pageNo, byte value) {
        Page page = store.createPage(pageNo);
        page.empty = false;
        page.data[1] = value;
        return page;
    }

    @Test
    void getPutFreeRejectNumberPages() {
        int n = store.getNumberPages();
        assertEquals(INITIAL_PAGES, n);
        assertThrows(Exception.class, () -> store.get(n));
        assertThrows(Exception.class, () -> store.put(dataPage(n, (byte) 1)));
        assertThrows(Exception.class, () -> store.free(store.createPage(n)));
        assertEquals(n, store.getNumberPages(), "a rejected put must not extend the store");
        assertEquals((long) n * TestStores.PAGE_SIZE, new File(store.getFilename()).length());
    }

    @Test
    void getPutFreeRejectNegativePageNo() {
        assertThrows(Exception.class, () -> store.get(-1));
        assertThrows(Exception.class, () -> store.put(dataPage(-1, (byte) 1)));
        assertThrows(Exception.class, () -> store.free(store.createPage(-1)));
    }

    @Test
    void lastPageIsInRange() throws Exception {
        int last = store.getNumberPages() - 1;
        store.put(dataPage(last, (byte) 7));
        Page page = store.get(last);
        assertFalse(page.empty);
        assertEquals(7, page.data[1]);
        store.free(store.get(last));
        assertTrue(store.get(last).empty);
    }

    @Test
    void ensureExtendsTheStoreBeforeGet() throws Exception {
        // Replay relies on CacheManager.fetchAndPin with forceEnsure extending the file before the get
        int pageNo = INITIAL_PAGES + 3;
        assertThrows(Exception.class, () -> ctx.cacheManager.fetchAndPin(pageNo));
        ctx.cacheManager.setForceEnsure(true);
        Page page = ctx.cacheManager.fetchAndPin(pageNo);
        assertEquals(pageNo, page.pageNo);
        assertTrue(page.empty);
        assertEquals(pageNo + 1, store.getNumberPages());
        page.empty = false;
        page.dirty = true;
        page.data[1] = 3;
        ctx.cacheManager.unpin(pageNo);
        ctx.cacheManager.setForceEnsure(false);
        ctx.cacheManager.flush();
        assertEquals(3, store.get(pageNo).data[1]);
    }

    @Test
    void loadPageReadsFullyAndRecoversThePosition() throws Exception {
        store.put(dataPage(1, (byte) 5));
        // Cut the last page in half behind the store's back
        try (RandomAccessFile f = new RandomAccessFile(store.getFilename(), "rw")) {
            f.setLength((long) (INITIAL_PAGES - 1) * TestStores.PAGE_SIZE + TestStores.PAGE_SIZE / 2);
        }
        assertThrows(EOFException.class, () -> store.get(INITIAL_PAGES - 1));
        // The failed read must not leave a stale cached file position behind
        assertEquals(5, store.get(1).data[1]);
    }

    @Test
    void copyStillWorks() throws Exception {
        // BackupProcessor uses StableStore.copy
        store.put(dataPage(1, (byte) 9));
        File backup = new File(dir, "backup");
        assertTrue(backup.mkdirs());
        store.copy(backup.getPath());
        byte[] copied = Files.readAllBytes(new File(backup, StableStore.FILENAME).toPath());
        assertEquals(2L * TestStores.PAGE_SIZE, copied.length, "trailing empty pages are not copied");
        assertEquals(9, copied[TestStores.PAGE_SIZE + 1]);
    }
}
