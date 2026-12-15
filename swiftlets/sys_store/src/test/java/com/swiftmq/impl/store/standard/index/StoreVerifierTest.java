package com.swiftmq.impl.store.standard.index;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.TestStores;
import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.impl.store.standard.index.StoreVerifier.Finding;
import com.swiftmq.impl.store.standard.index.StoreVerifier.FindingType;
import com.swiftmq.impl.store.standard.index.StoreVerifier.Repair;
import com.swiftmq.impl.store.standard.index.StoreVerifier.Result;
import com.swiftmq.jms.TextMessageImpl;
import com.swiftmq.swiftlet.store.StoreEntry;
import com.swiftmq.tools.util.DataByteArrayOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.*;

class StoreVerifierTest {
    static final int PAGE_SIZE = TestStores.PAGE_SIZE;
    static final int Q3_MESSAGES = 70; // more than one queue index page (61 entries per page)

    @TempDir
    File dir;
    StoreContext ctx;
    StableStore store;
    Fixture fx;

    @BeforeEach
    void setUp() throws Exception {
        ctx = TestStores.createContext(dir, 1);
        store = ctx.stableStore;
        fx = new Fixture();
        fx.build();
    }

    @AfterEach
    void tearDown() throws Exception {
        ctx.cacheManager.close();
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Fixture: page 0 root index -> q1, q2, q3, q4
    //   q1: m1 (1 page), m2 (3 pages), m3 (shared root page S)
    //   q2: m4 (1 page), m5 (shared root page S)
    //   q3: 70 one-page messages on a 2-page queue index chain
    //   q4: empty queue
    // -----------------------------------------------------------------------------------------------------------------

    class Fixture {
        int nextPage = 1;
        int q1Head, q2Head, q3Head, q3Second, q4Head;
        int[] m1, m2, m4, shared;
        List<int[]> q3Messages = new ArrayList<>();

        int allocate() throws Exception {
            int pageNo = nextPage++;
            store.ensure(pageNo);
            return pageNo;
        }

        int[] writeMessage(String text) throws Exception {
            TextMessageImpl message = new TextMessageImpl();
            message.setJMSMessageID("ID:" + text.length() + ":" + text.hashCode());
            message.setText(text);
            DataByteArrayOutputStream dbos = new DataByteArrayOutputStream();
            message.writeContent(dbos);
            return writeMessageBytes(Arrays.copyOf(dbos.getBuffer(), dbos.getCount()));
        }

        int[] writeMessageBytes(byte[] content) throws Exception {
            int perPage = PAGE_SIZE - MessagePage.START_DATA;
            int nPages = Math.max(1, (content.length + perPage - 1) / perPage);
            int[] pages = new int[nPages];
            for (int i = 0; i < nPages; i++)
                pages[i] = allocate();
            for (int i = 0; i < nPages; i++) {
                Page page = store.createPage(pages[i]);
                page.empty = false;
                int len = Math.min(perPage, content.length - i * perPage);
                System.arraycopy(content, i * perPage, page.data, MessagePage.START_DATA, len);
                Util.writeInt(i == 0 ? -1 : pages[i - 1], page.data, MessagePage.POS_PREV_PAGE);
                Util.writeInt(i == nPages - 1 ? -1 : pages[i + 1], page.data, MessagePage.POS_NEXT_PAGE);
                Util.writeInt(len + MessagePage.START_DATA, page.data, MessagePage.POS_LENGTH);
                store.put(page);
            }
            return pages;
        }

        QueueIndexEntry queueEntry(long key, int rootPageNo) {
            QueueIndexEntry entry = new QueueIndexEntry();
            entry.setKey(key);
            entry.setRootPageNo(rootPageNo);
            entry.setPriority(4);
            entry.setDeliveryCount(1);
            entry.setExpirationTime(-1);
            entry.setValid(true);
            return entry;
        }

        RootIndexEntry rootEntry(String queueName, int headPageNo) {
            RootIndexEntry entry = new RootIndexEntry();
            entry.setKey(queueName);
            entry.setRootPageNo(headPageNo);
            entry.setValid(true);
            return entry;
        }

        void writeIndexPage(int pageNo, int prev, int next, List<? extends IndexEntry> entries) throws Exception {
            Page page = store.createPage(pageNo);
            page.empty = false;
            Util.writeInt(prev, page.data, IndexPage.POS_PREV_PAGE);
            Util.writeInt(next, page.data, IndexPage.POS_NEXT_PAGE);
            int pos = IndexPage.START_DATA;
            int nValid = 0;
            for (IndexEntry entry : entries) {
                entry.writeContent(page.data, pos);
                pos += entry.getLength();
                if (entry.isValid())
                    nValid++;
            }
            Util.writeInt(entries.size(), page.data, IndexPage.POS_NENTRIES);
            Util.writeInt(nValid, page.data, IndexPage.POS_NVALID);
            store.put(page);
        }

        void build() throws Exception {
            q1Head = allocate();
            q2Head = allocate();
            q3Head = allocate();
            q3Second = allocate();
            q4Head = allocate();
            m1 = writeMessage("m1");
            m2 = writeMessage("m2-" + "x".repeat(5000));
            shared = writeMessage("shared");
            m4 = writeMessage("m4");
            for (int i = 0; i < Q3_MESSAGES; i++)
                q3Messages.add(writeMessage("q3-" + i));
            writeIndexPage(q1Head, -1, -1, List.of(queueEntry(1, m1[0]), queueEntry(2, m2[0]), queueEntry(3, shared[0])));
            writeIndexPage(q2Head, -1, -1, List.of(queueEntry(1, m4[0]), queueEntry(2, shared[0])));
            List<QueueIndexEntry> q3Entries = new ArrayList<>();
            for (int i = 0; i < Q3_MESSAGES; i++)
                q3Entries.add(queueEntry(i + 1, q3Messages.get(i)[0]));
            int perPage = (PAGE_SIZE - IndexPage.START_DATA) / q3Entries.get(0).getLength();
            writeIndexPage(q3Head, -1, q3Second, q3Entries.subList(0, perPage));
            writeIndexPage(q3Second, q3Head, -1, q3Entries.subList(perPage, Q3_MESSAGES));
            writeIndexPage(q4Head, -1, -1, List.of());
            writeIndexPage(0, -1, -1, List.of(rootEntry("q1", q1Head), rootEntry("q2", q2Head), rootEntry("q3", q3Head), rootEntry("q4", q4Head)));
            store.sync();
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------------------------------------------------

    private StoreVerifier verifier() {
        StoreVerifier verifier = new StoreVerifier(ctx, false);
        verifier.setProgressStream(null);
        return verifier;
    }

    private byte[] pageDb() throws Exception {
        return Files.readAllBytes(new File(store.getFilename()).toPath());
    }

    private File corruptFile() {
        return new File(store.getFilename() + StoreVerifier.CORRUPT_SUFFIX);
    }

    private Page page(int pageNo) throws Exception {
        return store.get(pageNo);
    }

    private void setInt(int pageNo, int offset, int value) throws Exception {
        Page page = page(pageNo);
        Util.writeInt(value, page.data, offset);
        store.put(page);
    }

    /**
     * Message texts per queue, read with the runtime index classes.
     */
    private Map<String, List<String>> readQueues() throws Exception {
        Map<String, List<String>> queues = new TreeMap<>();
        RootIndex rootIndex = new RootIndex(ctx, 0);
        for (Object o : rootIndex.getEntries()) {
            RootIndexEntry rootEntry = (RootIndexEntry) o;
            QueueIndex queueIndex = new QueueIndex(ctx, rootEntry.getRootPageNo());
            List<String> texts = new ArrayList<>();
            for (Object e : queueIndex.getEntries()) {
                StoreEntry storeEntry = queueIndex.get((QueueIndexEntry) e);
                texts.add(((TextMessageImpl) storeEntry.message).getText());
            }
            queueIndex.unloadPages();
            queues.put((String) rootEntry.getKey(), texts);
        }
        rootIndex.unloadPages();
        return queues;
    }

    private Map<Integer, Integer> referenceCounts() throws Exception {
        new IndexAnalyzer(ctx).buildReferences();
        Map<Integer, Integer> counts = new TreeMap<>();
        for (Map.Entry<Integer, MessagePageReference> entry : ctx.referenceMap.map.entrySet())
            counts.put(entry.getKey(), entry.getValue().getRefCount());
        return counts;
    }

    private static Finding single(Result result, FindingType type) {
        List<Finding> findings = result.getFindings(type);
        assertEquals(1, findings.size(), () -> "expected one " + type + " in " + result.getFindings());
        return findings.get(0);
    }

    private void assertNoOtherFindings(Result result, FindingType... types) {
        Set<FindingType> allowed = new HashSet<>(Arrays.asList(types));
        for (Finding f : result.getFindings())
            assertTrue(allowed.contains(f.getType()), () -> "unexpected finding " + f + " in " + result.getFindings());
    }

    /**
     * Repair: copy written first, store consistent afterwards, intact data still readable.
     */
    private Result repairAndVerify(byte[] before) throws Exception {
        Result result = verifier().run(true);
        assertTrue(result.isModified());
        assertTrue(corruptFile().exists(), "page.db.corrupt must be written before the repair");
        assertArrayEquals(before, Files.readAllBytes(corruptFile().toPath()), "page.db.corrupt must hold the state before the repair");
        assertEquals(corruptFile().getPath(), result.getCorruptCopy());
        Result again = verifier().run(false);
        assertTrue(again.isConsistent(), () -> "store must be consistent after repair: " + again.getFindings());
        return result;
    }

    private void assertQ3Intact(Map<String, List<String>> queues) {
        List<String> q3 = queues.get("q3");
        assertEquals(Q3_MESSAGES, q3.size());
        for (int i = 0; i < Q3_MESSAGES; i++)
            assertEquals("q3-" + i, q3.get(i));
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Intact store
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void intactStoreHasNoFindingsAndIsNotModified() throws Exception {
        Map<Integer, Integer> refsBefore = referenceCounts();
        assertEquals(2, refsBefore.get(fx.shared[0]), "message root page shared by q1 and q2");
        byte[] before = pageDb();

        ByteArrayOutputStream progress = new ByteArrayOutputStream();
        StoreVerifier verifier = new StoreVerifier(ctx, false);
        verifier.setProgressStream(new PrintStream(progress, true));
        Result result = verifier.run(true);

        assertTrue(result.isConsistent(), () -> "findings: " + result.getFindings());
        assertFalse(result.isModified());
        assertFalse(result.isDataLost());
        assertFalse(corruptFile().exists());
        assertArrayEquals(before, pageDb());
        assertEquals(refsBefore, referenceCounts());
        String out = progress.toString();
        assertTrue(out.contains("+++ consistency check: 100% ..."), out);
        assertTrue(out.lines().count() <= 10, out);

        Map<String, List<String>> queues = readQueues();
        assertEquals(List.of("m1", "m2-" + "x".repeat(5000), "shared"), queues.get("q1"));
        assertEquals(List.of("m4", "shared"), queues.get("q2"));
        assertQ3Intact(queues);
        assertEquals(List.of(), queues.get("q4"));
    }

    @Test
    void deepCheckOfIntactStoreHasNoFindings() throws Exception {
        StoreVerifier verifier = new StoreVerifier(ctx, true);
        verifier.setProgressStream(null);
        Result result = verifier.run(true);
        assertTrue(result.isConsistent(), () -> "findings: " + result.getFindings());
        assertFalse(result.isModified());
    }

    @Test
    void checkConsistencyOfIntactStoreLogsNoErrors() throws Exception {
        byte[] before = pageDb();
        new IndexAnalyzer(ctx).checkConsistency(true);
        assertArrayEquals(before, pageDb());
        verify(ctx.logSwiftlet, never()).logError(anyString(), anyString());
    }

    // -----------------------------------------------------------------------------------------------------------------
    // (a) cycles
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void cycleInMessageChainRemovesOnlyThatEntry() throws Exception {
        setInt(fx.m2[2], MessagePage.POS_NEXT_PAGE, fx.m2[0]);
        byte[] before = pageDb();

        Result check = verifier().run(false);
        Finding cycle = single(check, FindingType.CYCLE);
        assertEquals("q1", cycle.getQueueName());
        assertArrayEquals(new int[]{fx.m2[2], fx.m2[0]}, cycle.getPageNos());
        assertEquals(Repair.ENTRY_REMOVED, cycle.getRepair());
        assertNoOtherFindings(check, FindingType.CYCLE);
        assertArrayEquals(before, pageDb(), "a check without repair must not modify the store");

        Result result = repairAndVerify(before);
        assertTrue(result.isDataLost());
        for (int pageNo : fx.m2)
            assertTrue(page(pageNo).empty, "pages of the removed message are freed: " + pageNo);
        Map<String, List<String>> queues = readQueues();
        assertEquals(List.of("m1", "shared"), queues.get("q1"));
        assertEquals(List.of("m4", "shared"), queues.get("q2"));
        assertQ3Intact(queues);
        assertEquals(1, referenceCounts().get(fx.m1[0]));
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void cycleOnSinglePageMessageTerminates() throws Exception {
        setInt(fx.m4[0], MessagePage.POS_NEXT_PAGE, fx.m4[0]);
        Result result = repairAndVerify(pageDb());
        assertEquals("q2", single(result, FindingType.CYCLE).getQueueName());
        assertEquals(List.of("shared"), readQueues().get("q2"));
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void cycleInQueueIndexChainIsCutOff() throws Exception {
        setInt(fx.q3Second, IndexPage.POS_NEXT_PAGE, fx.q3Head);
        Result result = repairAndVerify(pageDb());
        Finding cycle = single(result, FindingType.CYCLE);
        assertEquals("q3", cycle.getQueueName());
        assertEquals(Repair.CHAIN_TRUNCATED, cycle.getRepair());
        assertNoOtherFindings(result, FindingType.CYCLE);
        assertEquals(-1, Util.readInt(page(fx.q3Second).data, IndexPage.POS_NEXT_PAGE));
        Map<String, List<String>> queues = readQueues();
        assertQ3Intact(queues);
        assertEquals(3, queues.get("q1").size());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void cycleInRootIndexChainIsCutOff() throws Exception {
        setInt(0, IndexPage.POS_NEXT_PAGE, 0);
        Result result = repairAndVerify(pageDb());
        assertEquals(Repair.CHAIN_TRUNCATED, single(result, FindingType.CYCLE).getRepair());
        assertEquals(4, readQueues().size());
    }

    // -----------------------------------------------------------------------------------------------------------------
    // (b) page reached twice
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void messageRunningIntoAnotherMessageIsRemoved() throws Exception {
        // m4 (q2, checked after q1) continues into the second page of m2
        setInt(fx.m4[0], MessagePage.POS_NEXT_PAGE, fx.m2[1]);
        Result result = repairAndVerify(pageDb());
        Finding dup = single(result, FindingType.DUPLICATE_OWNER);
        assertEquals("q2", dup.getQueueName());
        assertArrayEquals(new int[]{fx.m4[0], fx.m2[1]}, dup.getPageNos());
        assertNoOtherFindings(result, FindingType.DUPLICATE_OWNER);
        assertTrue(page(fx.m4[0]).empty, "the exclusively owned page of the removed entry is freed");
        assertFalse(page(fx.m2[1]).empty, "the page of the first owner survives");
        Map<String, List<String>> queues = readQueues();
        assertEquals(List.of("m1", "m2-" + "x".repeat(5000), "shared"), queues.get("q1"));
        assertEquals(List.of("shared"), queues.get("q2"));
        assertEquals(2, referenceCounts().get(fx.shared[0]), "the shared message is untouched");
    }

    @Test
    void messageRootOnAnIndexPageIsRemoved() throws Exception {
        rewriteQ1(fx.queueEntry(1, fx.m1[0]), fx.queueEntry(2, fx.m2[0]), fx.queueEntry(3, fx.shared[0]), fx.queueEntry(4, fx.q4Head));
        Result result = repairAndVerify(pageDb());
        Finding dup = single(result, FindingType.DUPLICATE_OWNER);
        assertArrayEquals(new int[]{fx.q4Head}, dup.getPageNos());
        assertNoOtherFindings(result, FindingType.DUPLICATE_OWNER);
        Map<String, List<String>> queues = readQueues();
        assertEquals(3, queues.get("q1").size());
        assertEquals(List.of(), queues.get("q4"));
    }

    @Test
    void queueSharingAnIndexRootPageIsRemoved() throws Exception {
        fx.writeIndexPage(0, -1, -1, List.of(fx.rootEntry("q1", fx.q1Head), fx.rootEntry("q2", fx.q2Head), fx.rootEntry("q3", fx.q3Head), fx.rootEntry("q4", fx.q4Head), fx.rootEntry("q5", fx.q1Head)));
        Result result = repairAndVerify(pageDb());
        Finding dup = single(result, FindingType.DUPLICATE_OWNER);
        assertEquals("q5", dup.getQueueName());
        assertEquals(Repair.QUEUE_REMOVED, dup.getRepair());
        Map<String, List<String>> queues = readQueues();
        assertEquals(Set.of("q1", "q2", "q3", "q4"), queues.keySet());
        assertEquals(3, queues.get("q1").size());
    }

    private void rewriteQ1(QueueIndexEntry... entries) throws Exception {
        fx.writeIndexPage(fx.q1Head, -1, -1, Arrays.asList(entries));
    }

    // -----------------------------------------------------------------------------------------------------------------
    // (c) referenced page marked free
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void referencedFreeMessagePageRemovesOnlyThatEntry() throws Exception {
        store.free(page(fx.m2[1]));
        Result result = repairAndVerify(pageDb());
        Finding free = single(result, FindingType.REFERENCED_FREE_PAGE);
        assertEquals("q1", free.getQueueName());
        assertArrayEquals(new int[]{fx.m2[0], fx.m2[1]}, free.getPageNos());
        assertNoOtherFindings(result, FindingType.REFERENCED_FREE_PAGE, FindingType.ORPHANED_PAGES);
        // m2[2] is only reachable through the freed page: an orphan now
        assertArrayEquals(new int[]{fx.m2[2]}, single(result, FindingType.ORPHANED_PAGES).getPageNos());
        assertTrue(page(fx.m2[0]).empty);
        assertTrue(page(fx.m2[2]).empty);
        assertEquals(List.of("m1", "shared"), readQueues().get("q1"));
    }

    @Test
    void referencedFreeQueueIndexRootRemovesTheQueue() throws Exception {
        store.free(page(fx.q2Head));
        Result result = repairAndVerify(pageDb());
        Finding free = single(result, FindingType.REFERENCED_FREE_PAGE);
        assertEquals("q2", free.getQueueName());
        assertEquals(Repair.QUEUE_REMOVED, free.getRepair());
        // The index of q2 is gone, so m4 can't be told apart from any other unreferenced page
        assertArrayEquals(fx.m4, single(result, FindingType.ORPHANED_PAGES).getPageNos());
        assertNoOtherFindings(result, FindingType.REFERENCED_FREE_PAGE, FindingType.ORPHANED_PAGES);
        Map<String, List<String>> queues = readQueues();
        assertEquals(Set.of("q1", "q3", "q4"), queues.keySet());
        assertEquals(3, queues.get("q1").size());
        assertEquals(1, referenceCounts().get(fx.shared[0]));
    }

    @Test
    void referencedFreeSecondQueueIndexPageCutsTheChain() throws Exception {
        store.free(page(fx.q3Second));
        Result result = repairAndVerify(pageDb());
        assertEquals(Repair.CHAIN_TRUNCATED, single(result, FindingType.REFERENCED_FREE_PAGE).getRepair());
        int perPage = (PAGE_SIZE - IndexPage.START_DATA) / 33;
        assertEquals(Q3_MESSAGES - perPage, single(result, FindingType.ORPHANED_PAGES).getPageNos().length, "messages of the lost index page are orphans");
        assertEquals(perPage, readQueues().get("q3").size());
        assertEquals(3, readQueues().get("q1").size());
    }

    // -----------------------------------------------------------------------------------------------------------------
    // (d) back-links
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void wrongBackLinkIsFixedWithoutDataLoss() throws Exception {
        setInt(fx.q3Second, IndexPage.POS_PREV_PAGE, 999);
        Result result = repairAndVerify(pageDb());
        Finding backlink = single(result, FindingType.BACKLINK_MISMATCH);
        assertEquals("q3", backlink.getQueueName());
        assertArrayEquals(new int[]{fx.q3Head, fx.q3Second}, backlink.getPageNos());
        assertEquals(Repair.PAGE_REWRITTEN, backlink.getRepair());
        assertNoOtherFindings(result, FindingType.BACKLINK_MISMATCH);
        assertFalse(result.isDataLost());
        assertEquals(fx.q3Head, Util.readInt(page(fx.q3Second).data, IndexPage.POS_PREV_PAGE));
        assertQ3Intact(readQueues());
        verify(ctx.logSwiftlet).logWarning(anyString(), contains("BACKLINK_MISMATCH"));
    }

    // -----------------------------------------------------------------------------------------------------------------
    // (e) page numbers out of range
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void messageRootOutOfRangeRemovesOnlyThatEntry() throws Exception {
        int n = store.getNumberPages();
        rewriteQ1(fx.queueEntry(1, fx.m1[0]), fx.queueEntry(2, n), fx.queueEntry(3, fx.shared[0]));
        Result result = repairAndVerify(pageDb());
        Finding range = single(result, FindingType.PAGE_OUT_OF_RANGE);
        assertArrayEquals(new int[]{n}, range.getPageNos());
        assertEquals(Repair.ENTRY_REMOVED, range.getRepair());
        // m2 lost its index entry in the fixture rewrite: an orphan
        assertNoOtherFindings(result, FindingType.PAGE_OUT_OF_RANGE, FindingType.ORPHANED_PAGES);
        assertEquals(List.of("m1", "shared"), readQueues().get("q1"));
    }

    @Test
    void messageNextPageOutOfRangeRemovesOnlyThatEntry() throws Exception {
        setInt(fx.m2[1], MessagePage.POS_NEXT_PAGE, -7);
        Result result = repairAndVerify(pageDb());
        Finding range = single(result, FindingType.PAGE_OUT_OF_RANGE);
        assertArrayEquals(new int[]{fx.m2[1], -7}, range.getPageNos());
        assertNoOtherFindings(result, FindingType.PAGE_OUT_OF_RANGE, FindingType.ORPHANED_PAGES);
        assertTrue(page(fx.m2[0]).empty);
        assertTrue(page(fx.m2[1]).empty);
        assertEquals(List.of("m1", "shared"), readQueues().get("q1"));
    }

    @Test
    void queueIndexNextPageOutOfRangeCutsTheChain() throws Exception {
        setInt(fx.q3Second, IndexPage.POS_NEXT_PAGE, store.getNumberPages() + 100);
        Result result = repairAndVerify(pageDb());
        assertEquals(Repair.CHAIN_TRUNCATED, single(result, FindingType.PAGE_OUT_OF_RANGE).getRepair());
        assertQ3Intact(readQueues());
    }

    // -----------------------------------------------------------------------------------------------------------------
    // (f) orphans
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void orphanedPagesAreFreedWithoutDataLoss() throws Exception {
        int[] orphan = fx.writeMessage("orphan-" + "y".repeat(3000));
        store.sync();
        byte[] before = pageDb();

        Result check = verifier().run(false);
        assertArrayEquals(orphan, single(check, FindingType.ORPHANED_PAGES).getPageNos());
        assertFalse(check.hasInconsistency());
        assertArrayEquals(before, pageDb());

        Result result = repairAndVerify(before);
        assertFalse(result.isDataLost());
        for (int pageNo : orphan)
            assertTrue(page(pageNo).empty);
        assertEquals(3, readQueues().get("q1").size());
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Damaged pages, deep check, root index
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void messagePageWithInvalidLengthRemovesOnlyThatEntry() throws Exception {
        setInt(fx.m1[0], MessagePage.POS_LENGTH, PAGE_SIZE + 1);
        Result result = repairAndVerify(pageDb());
        assertEquals(Repair.ENTRY_REMOVED, single(result, FindingType.DAMAGED_PAGE).getRepair());
        assertNoOtherFindings(result, FindingType.DAMAGED_PAGE);
        assertTrue(page(fx.m1[0]).empty);
        assertEquals(List.of("m2-" + "x".repeat(5000), "shared"), readQueues().get("q1"));
    }

    @Test
    void inconsistentIndexHeaderIsRewritten() throws Exception {
        setInt(fx.q1Head, IndexPage.POS_NVALID, 1);
        Result result = repairAndVerify(pageDb());
        assertEquals(Repair.PAGE_REWRITTEN, single(result, FindingType.DAMAGED_PAGE).getRepair());
        assertFalse(result.isDataLost());
        assertEquals(3, Util.readInt(page(fx.q1Head).data, IndexPage.POS_NVALID));
        assertEquals(3, readQueues().get("q1").size());
    }

    @Test
    void unreadableMessageIsOnlyFoundByTheDeepCheck() throws Exception {
        int[] garbage = fx.writeMessageBytes(new byte[]{0x7f, 0x7f, 0x7f, 0x7f, 1, 2, 3});
        rewriteQ1(fx.queueEntry(1, fx.m1[0]), fx.queueEntry(2, fx.m2[0]), fx.queueEntry(3, fx.shared[0]), fx.queueEntry(4, garbage[0]));
        assertTrue(verifier().run(false).isConsistent(), "structurally fine");

        byte[] before = pageDb();
        StoreVerifier deep = new StoreVerifier(ctx, true);
        deep.setProgressStream(null);
        Result result = deep.run(true);
        assertEquals(Repair.ENTRY_REMOVED, single(result, FindingType.UNREADABLE_MESSAGE).getRepair());
        assertArrayEquals(before, Files.readAllBytes(corruptFile().toPath()));
        assertTrue(page(garbage[0]).empty);
        assertEquals(3, readQueues().get("q1").size());
    }

    @Test
    void unreadableRootIndexDeletesTheStore() throws Exception {
        setInt(0, IndexPage.POS_NENTRIES, 100000);
        byte[] before = pageDb();
        Result result = verifier().run(true);
        Finding root = single(result, FindingType.UNREADABLE_ROOT_INDEX);
        assertEquals(Repair.STORE_DELETED, root.getRepair());
        assertTrue(result.isStoreDeleted());
        assertTrue(result.isDataLost());
        assertArrayEquals(before, Files.readAllBytes(corruptFile().toPath()));
        assertEquals(0, Util.readInt(page(0).data, IndexPage.POS_PREV_PAGE), "a fresh, uninitialized store");
        verify(ctx.logSwiftlet).logError(anyString(), eq("Unrecoverable Error -- have to delete the whole persistent Store!"));
    }

    @Test
    void unreadableRootIndexWithoutRecoverKeepsTheStore() throws Exception {
        setInt(0, IndexPage.POS_NENTRIES, 100000);
        byte[] before = pageDb();
        Result result = verifier().run(false);
        single(result, FindingType.UNREADABLE_ROOT_INDEX);
        assertFalse(result.isModified());
        assertArrayEquals(before, pageDb());
    }

    @Test
    void repairWithoutDiskSpaceForTheCopy() throws Exception {
        setInt(fx.m2[2], MessagePage.POS_NEXT_PAGE, fx.m2[0]);
        StoreVerifier verifier = verifier();
        verifier.copyMargin = Long.MAX_VALUE / 2;
        Result result = verifier.run(true);
        assertTrue(result.isModified());
        assertNull(result.getCorruptCopy());
        assertFalse(corruptFile().exists());
        verify(ctx.logSwiftlet).logWarning(anyString(), contains("not enough disk space"));
        assertEquals(List.of("m1", "shared"), readQueues().get("q1"));
    }

    @Test
    void checkConsistencyRepairsAndLogsTheSummary() throws Exception {
        store.free(page(fx.m1[0]));
        new IndexAnalyzer(ctx).checkConsistency(true);
        verify(ctx.logSwiftlet).logError(anyString(), contains("REFERENCED_FREE_PAGE, queue=q1"));
        verify(ctx.logSwiftlet).logError(anyString(), eq("However, you might have lost persistent data."));
        assertTrue(corruptFile().exists());
        assertEquals(List.of("m2-" + "x".repeat(5000), "shared"), readQueues().get("q1"));
        Map<Integer, Integer> refs = referenceCounts();
        assertEquals(2, refs.get(fx.shared[0]));
        assertNull(refs.get(fx.m1[0]));
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void pageInputStreamEndsOnEmptyPageCycle() throws Exception {
        // A page without data pointing to itself made readFully spin forever
        setInt(fx.m2[0], MessagePage.POS_LENGTH, MessagePage.START_DATA);
        setInt(fx.m2[0], MessagePage.POS_NEXT_PAGE, fx.m2[0]);
        PageInputStream pis = new PageInputStream(ctx);
        pis.setRootPageNo(fx.m2[0]);
        IOException e = assertThrows(IOException.class, pis::readInt);
        assertTrue(e.getMessage().contains("cycle"), e.getMessage());
        pis.unloadPages();
    }

    @Test
    void pageInputStreamRejectsDanglingAndDamagedPages() throws Exception {
        setInt(fx.m2[1], MessagePage.POS_NEXT_PAGE, store.getNumberPages());
        PageInputStream pis = new PageInputStream(ctx);
        pis.setRootPageNo(fx.m2[0]);
        byte[] b = new byte[3 * PAGE_SIZE];
        assertThrows(IOException.class, () -> pis.readFully(b));
        pis.unloadPages();

        setInt(fx.m1[0], MessagePage.POS_LENGTH, -5);
        assertThrows(IOException.class, () -> pis.setRootPageNo(fx.m1[0]));
        pis.unloadPages();
    }

    @Test
    void freePageListIsRebuiltAfterRepair() throws Exception {
        setInt(fx.m2[2], MessagePage.POS_NEXT_PAGE, fx.m2[0]);
        verifier().run(true);
        // New pages must come from the freed pages of m2, not from the end of the store
        int n = store.getNumberPages();
        Set<Integer> created = new HashSet<>();
        for (int i = 0; i < fx.m2.length; i++) {
            Page page = ctx.cacheManager.createAndPin();
            created.add(page.pageNo);
        }
        assertEquals(n, store.getNumberPages());
        for (int pageNo : fx.m2)
            assertTrue(created.contains(pageNo), "freed page " + pageNo + " is reused, created=" + created);
    }
}
