package com.swiftmq.impl.store.standard.processor.check;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.TestStores;
import com.swiftmq.impl.store.standard.cache.CacheManager;
import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.impl.store.standard.index.PageDbFixture;
import com.swiftmq.impl.store.standard.index.ReferenceMap;
import com.swiftmq.impl.store.standard.index.StoreVerifier;
import com.swiftmq.impl.store.standard.log.CheckPointFinishedListener;
import com.swiftmq.impl.store.standard.processor.check.CheckProcessor.State;
import com.swiftmq.impl.store.standard.processor.check.po.StartCheck;
import com.swiftmq.impl.store.standard.recover.RecoveryManager;
import com.swiftmq.impl.store.standard.transaction.TransactionManager;
import com.swiftmq.mgmt.Entity;
import com.swiftmq.mgmt.EntityList;
import com.swiftmq.mgmt.Property;
import com.swiftmq.swiftlet.threadpool.EventLoop;
import com.swiftmq.swiftlet.threadpool.EventProcessor;
import com.swiftmq.swiftlet.threadpool.ThreadpoolSwiftlet;
import com.swiftmq.tools.concurrent.Semaphore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CheckProcessorTest {
    static final int MESSAGES = 30;

    @TempDir
    File dir;
    StoreContext ctx;
    StableStore liveStore;
    int[] messagePages;
    final List<CheckPointFinishedListener> checkpointListeners = new CopyOnWriteArrayList<>();
    final List<TestEventLoop> eventLoops = new ArrayList<>();
    final ByteArrayOutputStream progress = new ByteArrayOutputStream();
    CheckProcessor processor;
    // Replaces the verifier of the processor if set
    Function<StoreContext, StoreVerifier> verifierFactory = null;

    /**
     * Single-threaded event loop like the threadpool's.
     */
    static class TestEventLoop implements EventLoop {
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        final EventProcessor eventProcessor;

        TestEventLoop(EventProcessor eventProcessor) {
            this.eventProcessor = eventProcessor;
        }

        public void submit(Object event) {
            executor.execute(() -> {
                List<Object> list = new ArrayList<>();
                list.add(event);
                eventProcessor.process(list);
            });
        }

        public void close() {
            executor.shutdown();
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        ctx = TestStores.createContext(new File(dir, "db"), 1);
        liveStore = ctx.stableStore;
        messagePages = PageDbFixture.build(liveStore, MESSAGES);
        ctx.threadpoolSwiftlet = mock(ThreadpoolSwiftlet.class);
        when(ctx.threadpoolSwiftlet.createEventLoop(anyString(), any(EventProcessor.class))).thenAnswer(inv -> {
            TestEventLoop loop = new TestEventLoop(inv.getArgument(1));
            eventLoops.add(loop);
            return loop;
        });
        ctx.transactionManager = mock(TransactionManager.class);
        doAnswer(inv -> {
            checkpointListeners.add(inv.getArgument(0));
            return null;
        }).when(ctx.transactionManager).initiateCheckPoint(any());
        ctx.checkList = checkListFromConfig();
        processor = new CheckProcessor(ctx) {
            protected StoreVerifier createVerifier(StoreContext checkCtx) {
                return verifierFactory != null ? verifierFactory.apply(checkCtx) : super.createVerifier(checkCtx);
            }
        };
        processor.progressStream = new PrintStream(progress, true);
    }

    @AfterEach
    void tearDown() throws Exception {
        for (TestEventLoop loop : eventLoops) {
            loop.executor.shutdownNow();
            loop.executor.awaitTermination(10, TimeUnit.SECONDS);
        }
        liveStore.close();
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------------------------------------------------

    /**
     * The usage entity list 'check' with the template declared in config/config.xml, so the code is tested against
     * the property names and types of the meta config.
     */
    private static EntityList checkListFromConfig() throws Exception {
        Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File("config/config.xml"));
        NodeList lists = doc.getElementsByTagName("entitylist");
        Element checkList = null;
        for (int i = 0; i < lists.getLength(); i++) {
            Element e = (Element) lists.item(i);
            if (e.getAttribute("name").equals("check") && ((Element) e.getParentNode()).getAttribute("name").equals("usage"))
                checkList = e;
        }
        assertNotNull(checkList, "usage/check must be declared in config/config.xml");
        Element templateElement = (Element) checkList.getElementsByTagName("entitytemplate").item(0);
        Entity template = new Entity(templateElement.getAttribute("name"), templateElement.getAttribute("display"), templateElement.getAttribute("description"), null);
        NodeList properties = templateElement.getElementsByTagName("property");
        for (int i = 0; i < properties.getLength(); i++) {
            Element p = (Element) properties.item(i);
            Property property = new Property(p.getAttribute("name"));
            property.setType(Class.forName(p.getAttribute("type")));
            template.addProperty(p.getAttribute("name"), property);
        }
        return new EntityList("check", "Check Result", "Check Result", null, template);
    }

    private StartCheck start() {
        Semaphore sem = new Semaphore();
        StartCheck po = new StartCheck(sem);
        processor.enqueue(po);
        sem.waitHere();
        return po;
    }

    /**
     * What the LogManager does: calls the listeners of the checkpoint once.
     */
    private void checkpoint() {
        List<CheckPointFinishedListener> listeners = new ArrayList<>(checkpointListeners);
        checkpointListeners.clear();
        for (CheckPointFinishedListener l : listeners)
            l.checkpointFinished();
    }

    private void awaitIdle() throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (processor.getState() != State.IDLE) {
            assertTrue(System.currentTimeMillis() < deadline, "check did not finish, state=" + processor.getState());
            Thread.sleep(10);
        }
    }

    private Object usage(String name) {
        Entity entity = ctx.checkList.getEntity(CheckProcessor.USAGE_ENTITY);
        assertNotNull(entity, "usage/check/" + CheckProcessor.USAGE_ENTITY + " must be published");
        return entity.getProperty(name).getValue();
    }

    private byte[] livePageDb() throws Exception {
        return Files.readAllBytes(new File(liveStore.getFilename()).toPath());
    }

    private File copyFile() {
        return new File(processor.getTmpDir(), StableStore.FILENAME);
    }

    private void damageLiveStore() throws Exception {
        // A message root page referenced by the queue index but marked free
        Page page = liveStore.get(messagePages[3]);
        page.empty = true;
        liveStore.put(page);
        liveStore.sync();
    }

    /**
     * A page referenced by nobody but not free: leaked space only.
     */
    private void writeOrphan() throws Exception {
        int pageNo = liveStore.getNumberPages();
        liveStore.ensure(pageNo);
        Page page = liveStore.createPage(pageNo);
        page.empty = false;
        liveStore.put(page);
        liveStore.sync();
    }

    private void assertCheckRequested() {
        File marker = processor.getCheckRequiredMarker();
        assertEquals(new File(liveStore.getFilename()).getAbsoluteFile().getParentFile(), marker.getParentFile());
        assertEquals(RecoveryManager.CHECK_REQUIRED_FILENAME, marker.getName());
        assertTrue(marker.exists(), "findings must request the consistency check at the next router start");
        verify(ctx.logSwiftlet).logInformation(anyString(), contains("the consistency check will run at the next router start"));
    }

    private List<String> progressLines() {
        List<String> lines = new ArrayList<>();
        for (String line : progress.toString().split("\\R")) {
            if (!line.isEmpty())
                lines.add(line);
        }
        return lines;
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------------------------------------------------

    @Test
    void insufficientDiskSpaceIsRejectedWithoutCheckpointAndCopy() throws Exception {
        processor.spaceMargin = Long.MAX_VALUE;
        StartCheck po = start();
        assertFalse(po.isSuccess());
        assertTrue(po.getException().contains("insufficient disk space"), po.getException());
        verify(ctx.transactionManager, never()).initiateCheckPoint(any());
        verify(ctx.logSwiftlet).logError(anyString(), contains("insufficient disk space"));
        assertFalse(processor.getTmpDir().exists());
        assertEquals(State.IDLE, processor.getState());
        assertTrue(ctx.checkList.getEntityNames() == null || ctx.checkList.getEntityNames().length == 0, "nothing published for a rejected check");

        // Space is checked per request: with enough space the next check is accepted
        processor.spaceMargin = 0;
        assertTrue(start().isSuccess());
        verify(ctx.transactionManager, times(1)).initiateCheckPoint(processor);
    }

    @Test
    void secondCheckIsRejectedWhileRunning() throws Exception {
        CountDownLatch verifying = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        verifierFactory = checkCtx -> new StoreVerifier(checkCtx, false) {
            public Result run(boolean repair) throws Exception {
                verifying.countDown();
                assertTrue(release.await(20, TimeUnit.SECONDS));
                return super.run(repair);
            }
        };
        assertTrue(start().isSuccess());

        // Waiting for the checkpoint
        StartCheck second = start();
        assertFalse(second.isSuccess());
        assertTrue(second.getException().contains("another check is active"), second.getException());

        // Verifying (the control loop stays responsive)
        checkpoint();
        assertTrue(verifying.await(20, TimeUnit.SECONDS));
        StartCheck third = start();
        assertFalse(third.isSuccess());
        assertTrue(third.getException().contains("another check is active"), third.getException());
        verify(ctx.transactionManager, times(1)).initiateCheckPoint(any());

        release.countDown();
        awaitIdle();
        assertEquals(CheckProcessor.STATUS_OK, usage("status"));

        // Finished: accepted again
        verifierFactory = null;
        assertTrue(start().isSuccess());
        verify(ctx.transactionManager, times(2)).initiateCheckPoint(any());
    }

    @Test
    void intactCopyIsOk() throws Exception {
        byte[] before = livePageDb();
        assertTrue(start().isSuccess());
        assertFalse(copyFile().exists(), "page.db is only copied during the checkpoint");
        checkpoint();
        awaitIdle();

        assertEquals(CheckProcessor.STATUS_OK, usage("status"));
        assertEquals(0, usage("number-findings"));
        assertEquals(MESSAGES + 2, usage("number-pages"));
        assertNotNull(usage("check-time"));
        assertFalse(processor.getTmpDir().exists(), "the copy must be deleted");
        assertArrayEquals(before, livePageDb());
        assertFalse(processor.getCheckRequiredMarker().exists(), "a clean result must not request the consistency check");
        verify(ctx.logSwiftlet).logInformation(anyString(), contains("Store check started"));
        verify(ctx.logSwiftlet).logInformation(anyString(), contains("page.db is consistent"));
        verify(ctx.logSwiftlet).logInformation(anyString(), contains("Store check finished, status=ok"));

        // Percent lines: "+++ store check: NN% ...", at most every 10%, up to 100%
        List<String> lines = progressLines();
        Pattern percent = Pattern.compile("\\+\\+\\+ store check: (\\d+)% \\.\\.\\.");
        int last = 0;
        int nPercent = 0;
        for (String line : lines) {
            Matcher m = percent.matcher(line);
            if (m.matches()) {
                int p = Integer.parseInt(m.group(1));
                assertTrue(p >= last + 10 && p % 10 == 0, "progress step in " + lines);
                last = p;
                nPercent++;
            }
        }
        assertEquals(100, last, "progress must reach 100%: " + lines);
        assertTrue(nPercent <= 10);
        assertTrue(lines.get(lines.size() - 1).startsWith("+++ store check: done, status=ok"), lines.toString());
    }

    @Test
    void damagedCopyReportsFindingsAndLeavesTheLiveStoreUntouched() throws Exception {
        damageLiveStore();
        byte[] before = livePageDb();
        // The check must only use its private cache and reference map
        CacheManager liveCache = ctx.cacheManager;
        ctx.cacheManager = mock(CacheManager.class);
        ctx.referenceMap = mock(ReferenceMap.class);
        // Deep check: deserializes the messages through PageInputStream and the cache of the check context
        verifierFactory = checkCtx -> new StoreVerifier(checkCtx, true);

        assertTrue(start().isSuccess());
        checkpoint();
        awaitIdle();

        assertEquals(CheckProcessor.STATUS_INCONSISTENT, usage("status"));
        assertTrue((Integer) usage("number-findings") > 0);
        verify(ctx.logSwiftlet, atLeastOnce()).logWarning(anyString(), contains("Store check finding: REFERENCED_FREE_PAGE"));
        verify(ctx.logSwiftlet).logError(anyString(), contains("page.db is inconsistent"));
        assertArrayEquals(before, livePageDb(), "the live page.db must not be modified");
        assertFalse(new File(liveStore.getFilename() + StoreVerifier.CORRUPT_SUFFIX).exists());
        assertFalse(processor.getTmpDir().exists(), "the copy must be deleted");
        assertCheckRequested();
        assertTrue(((String) usage("detail")).endsWith(", the store is repaired at the next router start"), (String) usage("detail"));
        verifyNoInteractions(ctx.cacheManager, ctx.referenceMap);
        // Live store still open and readable
        assertFalse(liveStore.get(0).empty);
        ctx.cacheManager = liveCache;
    }

    @Test
    void copyIsDeletedWhenTheVerifierThrows() throws Exception {
        byte[] before = livePageDb();
        AtomicBoolean copyExisted = new AtomicBoolean(false);
        verifierFactory = checkCtx -> new StoreVerifier(checkCtx, false) {
            public Result run(boolean repair) throws Exception {
                copyExisted.set(copyFile().exists() && checkCtx.stableStore.getNumberPages() == MESSAGES + 2);
                throw new IllegalStateException("verifier failure");
            }
        };
        assertTrue(start().isSuccess());
        checkpoint();
        awaitIdle();

        assertTrue(copyExisted.get(), "the verifier must run on the copy");
        assertFalse(processor.getTmpDir().exists(), "the copy must be deleted after a failure");
        assertEquals(CheckProcessor.STATUS_FAILED, usage("status"));
        assertTrue(((String) usage("detail")).contains("verifier failure"));
        verify(ctx.logSwiftlet).logError(anyString(), contains("Store check failed"));
        assertFalse(processor.getCheckRequiredMarker().exists(), "a failed check must not request the consistency check");
        assertArrayEquals(before, livePageDb());

        // A failed check does not block the next one
        verifierFactory = null;
        assertTrue(start().isSuccess());
        checkpoint();
        awaitIdle();
        assertEquals(CheckProcessor.STATUS_OK, usage("status"));
        assertFalse(processor.getTmpDir().exists());
    }

    @Test
    void failedCopyDoesNotBreakOtherCheckpointListeners() throws Exception {
        assertTrue(start().isSuccess());
        // A file in place of the temp directory makes the copy fail
        assertTrue(processor.getTmpDir().createNewFile());
        CheckPointFinishedListener before = mock(CheckPointFinishedListener.class);
        CheckPointFinishedListener after = mock(CheckPointFinishedListener.class);
        // The real flush of the live cache calls every listener of the checkpoint (scan, backup, shrink, check)
        ctx.cacheManager.flush(List.of(before, processor, after));
        verify(before).checkpointFinished();
        verify(after).checkpointFinished();
        awaitIdle();

        assertEquals(CheckProcessor.STATUS_FAILED, usage("status"));
        assertTrue(((String) usage("detail")).contains("copy of page.db failed"), (String) usage("detail"));
        assertFalse(processor.getTmpDir().exists());
    }

    @Test
    void closeBeforeTheCheckpointSkipsTheCopy() throws Exception {
        assertTrue(start().isSuccess());
        processor.close();
        // The final checkpoint of the store shutdown
        checkpoint();
        assertFalse(processor.getTmpDir().exists());
        assertEquals(State.IDLE, processor.getState());
    }

    @Test
    void closeAbortsARunningVerificationAndDeletesTheCopy() throws Exception {
        CountDownLatch verifying = new CountDownLatch(1);
        verifierFactory = checkCtx -> new StoreVerifier(checkCtx, false) {
            public Result run(boolean repair) throws Exception {
                verifying.countDown();
                // Reads the copy until close() closes it
                long deadline = System.currentTimeMillis() + 20000;
                while (System.currentTimeMillis() < deadline) {
                    checkCtx.stableStore.get(0);
                    Thread.sleep(5);
                }
                return super.run(repair);
            }
        };
        assertTrue(start().isSuccess());
        checkpoint();
        assertTrue(verifying.await(20, TimeUnit.SECONDS));
        assertTrue(copyFile().exists());

        long t = System.currentTimeMillis();
        processor.close();
        assertTrue(System.currentTimeMillis() - t < CheckProcessor.CLOSE_TIMEOUT, "close must not wait for the timeout");
        assertEquals(State.IDLE, processor.getState());
        assertFalse(processor.getTmpDir().exists(), "the copy must be deleted on shutdown");
        assertEquals(CheckProcessor.STATUS_FAILED, usage("status"));
        assertTrue(((String) usage("detail")).contains("aborted by router shutdown"), (String) usage("detail"));
    }

    @Test
    void orphanedPagesOnlyRequestTheConsistencyCheck() throws Exception {
        writeOrphan();
        byte[] before = livePageDb();
        assertTrue(start().isSuccess());
        checkpoint();
        awaitIdle();

        assertEquals(CheckProcessor.STATUS_OK, usage("status"));
        assertEquals(1, usage("number-findings"));
        assertTrue(((String) usage("detail")).endsWith("(orphaned pages only) in " + (MESSAGES + 3) + " pages, they are freed at the next router start"), (String) usage("detail"));
        assertCheckRequested();
        assertArrayEquals(before, livePageDb(), "the live page.db must not be modified");
        assertFalse(processor.getTmpDir().exists(), "the copy must be deleted");
    }

    @Test
    void unwritableMarkerDoesNotFailTheCheck() throws Exception {
        damageLiveStore();
        byte[] before = livePageDb();
        // A directory in place of the marker makes writing it fail
        assertTrue(processor.getCheckRequiredMarker().mkdir());
        assertTrue(start().isSuccess());
        checkpoint();
        awaitIdle();

        assertEquals(CheckProcessor.STATUS_INCONSISTENT, usage("status"));
        assertTrue(((String) usage("detail")).contains("-D" + RecoveryManager.PROP_ANALYZE + "=true"), (String) usage("detail"));
        verify(ctx.logSwiftlet).logError(anyString(), contains("unable to write " + processor.getCheckRequiredMarker()));
        assertArrayEquals(before, livePageDb());
        assertFalse(processor.getTmpDir().exists(), "the copy must be deleted");
        assertEquals(State.IDLE, processor.getState());
    }

    @Test
    void staleCopyIsDeletedOnStartup() throws Exception {
        File stale = new File(processor.getTmpDir(), StableStore.FILENAME);
        assertTrue(stale.getParentFile().mkdirs());
        Files.write(stale.toPath(), new byte[]{1, 2, 3});
        new CheckProcessor(ctx);
        assertFalse(processor.getTmpDir().exists());
    }
}
