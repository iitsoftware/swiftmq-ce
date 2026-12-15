package com.swiftmq.impl.store.standard.index;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.TestStores;
import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.swiftlet.store.StoreException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.*;

/**
 * SWIF-381: an index page whose header counts valid entries but holds none (nValid > 0, every entry invalid) is
 * inconsistent. Index.add, find and remove must report it with a StoreException naming the page, not fail with a
 * NullPointerException on its missing min/max key.
 */
class IndexAddCorruptPageTest {
    static final int ROOT = 1;
    static final int NEXT = 2;

    @TempDir
    File dir;
    StoreContext ctx;
    QueueIndex index;

    @BeforeEach
    void setUp() throws Exception {
        ctx = TestStores.createContext(new File(dir, "store"), 4);
    }

    /**
     * Root page chained to an intact page. Corrupt root: nEntries=1, nValid=1, but its only entry is invalid.
     */
    private void build(boolean rootValid) throws Exception {
        StableStore store = ctx.stableStore;
        store.ensure(NEXT + 1);
        writeIndexPage(store, ROOT, -1, NEXT, entry(1, rootValid));
        writeIndexPage(store, NEXT, ROOT, -1, entry(2, true));
        store.sync();
        index = new QueueIndex(ctx, ROOT);
        index.setJournal(new ArrayList());
    }

    @AfterEach
    void tearDown() throws Exception {
        ctx.cacheManager.close();
    }

    private static QueueIndexEntry entry(long key, boolean valid) {
        QueueIndexEntry entry = new QueueIndexEntry();
        entry.setKey(key);
        entry.setRootPageNo(3);
        entry.setPriority(4);
        entry.setDeliveryCount(1);
        entry.setExpirationTime(-1);
        entry.setValid(valid);
        return entry;
    }

    private static void writeIndexPage(StableStore store, int pageNo, int prev, int next, QueueIndexEntry entry) throws Exception {
        Page page = store.createPage(pageNo);
        page.empty = false;
        Util.writeInt(prev, page.data, IndexPage.POS_PREV_PAGE);
        Util.writeInt(next, page.data, IndexPage.POS_NEXT_PAGE);
        entry.writeContent(page.data, IndexPage.START_DATA);
        Util.writeInt(1, page.data, IndexPage.POS_NENTRIES);
        Util.writeInt(1, page.data, IndexPage.POS_NVALID);
        store.put(page);
    }

    private static void assertNamesThePage(StoreException e) {
        assertTrue(e.getMessage().contains("index page " + ROOT + " is inconsistent"), e.getMessage());
        assertTrue(e.getMessage().contains("rootPageNo=" + ROOT), e.getMessage());
        assertTrue(e.getMessage().contains("nValid=1"), e.getMessage());
    }

    @Test
    void addThrowsStoreExceptionNamingThePage() throws Exception {
        build(false);
        StoreException e = assertThrows(StoreException.class, () -> index.add(entry(5, true)));
        assertNamesThePage(e);
    }

    @Test
    void findThrowsStoreExceptionNamingThePage() throws Exception {
        build(false);
        StoreException e = assertThrows(StoreException.class, () -> index.find(5L));
        assertNamesThePage(e);
    }

    @Test
    void removeThrowsStoreExceptionNamingThePage() throws Exception {
        build(false);
        StoreException e = assertThrows(StoreException.class, () -> index.remove(Long.valueOf(2)));
        assertNamesThePage(e);
    }

    @Test
    void addToAnIntactIndexIsUnchanged() throws Exception {
        build(true);
        index.add(entry(5, true));
        assertNotNull(index.find(5L));
        assertEquals(3, index.getEntries().size());
    }
}
