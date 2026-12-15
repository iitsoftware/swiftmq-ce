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

package com.swiftmq.impl.store.standard.index;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.impl.store.standard.pagedb.PageSize;
import com.swiftmq.jms.MessageImpl;

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;

/**
 * Structural verifier of the page store (page.db).
 * <p>
 * Walks the root index chain (page 0), every queue index chain and every message page chain once and records the owner
 * of each page in a BitSet. It detects cycles, pages reached twice (a message root page shared by several queue index
 * entries is legal), referenced pages that are marked free, prev/next back-link mismatches between index pages, page
 * numbers out of range and orphaned non-empty pages. Message chains are followed by their page headers; a full
 * deserialization of every message is only done when the system property {@value #PROP_DEEP_CHECK} is true.
 * <p>
 * The verifier only reads through the StableStore (the cache must have been flushed before). With repair enabled it
 * repairs entry-granular: damaged queue index entries are removed and their exclusively owned pages freed, a queue
 * store is only removed when its index root page is damaged, the whole store is only deleted when the root index page
 * is unreadable. Index chains with removed entries, a cut-off tail or wrong back-links are rewritten in place. Before
 * the first modification page.db is copied to page.db.corrupt if there is enough disk space. The free page list is
 * rebuilt once at the end ({@link com.swiftmq.impl.store.standard.cache.CacheManager#reset()}).
 */
public class StoreVerifier {
    public static final String PROP_DEEP_CHECK = "swiftmq.store.check.deep";
    public static final String CORRUPT_SUFFIX = ".corrupt";
    static final long DEFAULT_COPY_MARGIN = 64L * 1024L * 1024L;
    private static final int MAX_LOGGED_PAGES = 20;
    private static final int QUEUE_ENTRY_LENGTH = 33;   // QueueIndexEntry.getLength()
    private static final int ROOT_ENTRY_OVERHEAD = 13;  // RootIndexEntry.getLength() - name length

    public enum FindingType {
        CYCLE,
        DUPLICATE_OWNER,
        REFERENCED_FREE_PAGE,
        BACKLINK_MISMATCH,
        PAGE_OUT_OF_RANGE,
        ORPHANED_PAGES,
        DAMAGED_PAGE,
        UNREADABLE_MESSAGE,
        UNREADABLE_ROOT_INDEX
    }

    /**
     * What a repair does (or would do in a check without repair) about a finding.
     */
    public enum Repair {
        ENTRY_REMOVED(true),
        QUEUE_REMOVED(true),
        CHAIN_TRUNCATED(true),
        STORE_DELETED(true),
        PAGE_REWRITTEN(false),
        PAGES_FREED(false);

        private final boolean dataLoss;

        Repair(boolean dataLoss) {
            this.dataLoss = dataLoss;
        }

        public boolean isDataLoss() {
            return dataLoss;
        }
    }

    public static final class Finding {
        private final FindingType type;
        private final String queueName;
        private final int[] pageNos;
        private final String detail;
        private Repair repair;

        Finding(FindingType type, String queueName, int[] pageNos, String detail) {
            this.type = type;
            this.queueName = queueName;
            this.pageNos = pageNos;
            this.detail = detail;
        }

        public FindingType getType() {
            return type;
        }

        public String getQueueName() {
            return queueName;
        }

        public int[] getPageNos() {
            return pageNos.clone();
        }

        public String getDetail() {
            return detail;
        }

        public Repair getRepair() {
            return repair;
        }

        public String toString() {
            StringBuilder b = new StringBuilder(type.name());
            if (queueName != null)
                b.append(", queue=").append(queueName);
            b.append(", pages=[");
            for (int i = 0; i < Math.min(pageNos.length, MAX_LOGGED_PAGES); i++) {
                if (i > 0)
                    b.append(',');
                b.append(pageNos[i]);
            }
            if (pageNos.length > MAX_LOGGED_PAGES)
                b.append(",... (").append(pageNos.length).append(" pages)");
            b.append("]: ").append(detail);
            if (repair != null)
                b.append(" -> ").append(repair);
            return b.toString();
        }
    }

    public static final class Result {
        private final List<Finding> findings = new ArrayList<>();
        private int numberPages = 0;
        private boolean modified = false;
        private boolean storeDeleted = false;
        private String corruptCopy = null;

        public List<Finding> getFindings() {
            return Collections.unmodifiableList(findings);
        }

        public List<Finding> getFindings(FindingType type) {
            List<Finding> list = new ArrayList<>();
            for (Finding f : findings) {
                if (f.type == type)
                    list.add(f);
            }
            return list;
        }

        public boolean isConsistent() {
            return findings.isEmpty();
        }

        /**
         * @return true if there is a finding other than orphaned pages (which are harmless leaked space)
         */
        public boolean hasInconsistency() {
            for (Finding f : findings) {
                if (f.type != FindingType.ORPHANED_PAGES)
                    return true;
            }
            return false;
        }

        /**
         * @return true if a repair has removed persistent data (entries, queue stores, the whole store)
         */
        public boolean isDataLost() {
            if (!modified)
                return false;
            for (Finding f : findings) {
                if (f.repair != null && f.repair.isDataLoss())
                    return true;
            }
            return false;
        }

        public int getNumberPages() {
            return numberPages;
        }

        public boolean isModified() {
            return modified;
        }

        public boolean isStoreDeleted() {
            return storeDeleted;
        }

        /**
         * @return path of the copy of page.db taken before the first repair, null if there was none
         */
        public String getCorruptCopy() {
            return corruptCopy;
        }
    }

    private final StoreContext ctx;
    private final boolean deepCheck;
    private PrintStream progressStream = System.out;
    private String progressLabel = "consistency check";
    long copyMargin = DEFAULT_COPY_MARGIN;

    private StableStore store;
    private int numberPages;
    private int pageSize;
    private Result result;
    private BitSet owned;        // page belongs to exactly one chain
    private BitSet messageRoots; // owned message root pages that passed the check (may be shared)
    private BitSet released;     // pages of removed entries/chains, freed on repair unless claimed again
    private BitSet counted;      // pages counted for the progress
    private int nCounted;
    private int lastDecile;
    private IntList toFree;
    private IntList orphans;

    public StoreVerifier(StoreContext ctx) {
        this(ctx, Boolean.getBoolean(PROP_DEEP_CHECK));
    }

    public StoreVerifier(StoreContext ctx, boolean deepCheck) {
        this.ctx = ctx;
        this.deepCheck = deepCheck;
    }

    /**
     * @param progressStream stream for the "+++ consistency check: NN% ..." lines, null to suppress them
     */
    public void setProgressStream(PrintStream progressStream) {
        this.progressStream = progressStream;
    }

    /**
     * @param progressLabel label of the progress lines ("+++ &lt;label&gt;: NN% ..."), default "consistency check"
     */
    public void setProgressLabel(String progressLabel) {
        this.progressLabel = progressLabel;
    }

    /**
     * Verifies the store and, if repair is true, repairs it.
     *
     * @param repair repair the findings; without it the store is not modified
     * @return result
     * @throws Exception on I/O errors of the page store (not on damaged content)
     */
    public Result run(boolean repair) throws Exception {
        result = new Result();
        store = ctx.stableStore;
        numberPages = store.getNumberPages();
        pageSize = PageSize.getCurrent();
        result.numberPages = numberPages;
        owned = new BitSet(numberPages);
        messageRoots = new BitSet(numberPages);
        released = new BitSet(numberPages);
        counted = new BitSet(numberPages);
        nCounted = 0;
        lastDecile = 0;
        toFree = new IntList();
        orphans = new IntList();
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace("sys$store", this + "/run, repair=" + repair + ", deepCheck=" + deepCheck + ", numberPages=" + numberPages + " ...");
        if (numberPages == 0)
            return result;

        Chain rootChain = null;
        List<Chain> queueChains = new ArrayList<>();
        if (Util.readInt(store.get(0).data, IndexPage.POS_PREV_PAGE) == 0) {
            // Root index was never initialized: empty store
            claim(0);
        } else {
            rootChain = walkIndexChain(0, true, null);
            if (rootChain == null) {
                if (repair)
                    deleteStore();
                return result;
            }
            for (RootRef ref : rootChain.refs) {
                if (ctx.traceSpace.enabled)
                    ctx.traceSpace.trace("sys$store", this + "/checking queue store " + ref.queueName + ", rootPageNo=" + ref.headPageNo);
                Chain queueChain = walkIndexChain(ref.headPageNo, false, ref.queueName);
                if (queueChain == null)
                    rootChain.removeEntry(ref.chainPos, ref.ordinal);
                else
                    queueChains.add(queueChain);
            }
            for (Chain queueChain : queueChains)
                checkMessages(queueChain);
        }
        sweep();
        if (repair && (!result.findings.isEmpty() || toFree.size() > 0))
            performRepair(rootChain, queueChains);
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace("sys$store", this + "/run done, findings=" + result.findings.size() + ", modified=" + result.modified);
        return result;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Detection
    // ---------------------------------------------------------------------------------------------------------------

    private Page read(int pageNo) throws Exception {
        return store.get(pageNo);
    }

    private void count(int pageNo) {
        if (counted.get(pageNo))
            return;
        counted.set(pageNo);
        nCounted++;
        int decile = (int) ((long) nCounted * 10L / numberPages);
        if (decile > lastDecile) {
            lastDecile = decile;
            if (progressStream != null)
                progressStream.println("+++ " + progressLabel + ": " + (decile * 10) + "% ...");
        }
    }

    private void claim(int pageNo) {
        owned.set(pageNo);
        released.clear(pageNo);
        count(pageNo);
    }

    private void release(IntList pages) {
        for (int i = 0; i < pages.size(); i++) {
            owned.clear(pages.get(i));
            released.set(pages.get(i));
        }
    }

    private boolean inRange(int pageNo) {
        return pageNo >= 0 && pageNo < numberPages;
    }

    private Finding add(FindingType type, String queueName, int[] pageNos, String detail, Repair repair) {
        Finding f = new Finding(type, queueName, pageNos, detail);
        f.repair = repair;
        result.findings.add(f);
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", this + "/finding: " + f);
        return f;
    }

    private static int[] link(int prevPageNo, int pageNo) {
        return prevPageNo == -1 ? new int[]{pageNo} : new int[]{prevPageNo, pageNo};
    }

    /**
     * Walks an index chain and claims its pages. A damaged link cuts the chain off at the last intact page.
     *
     * @return the chain or null if its head page is damaged (finding added)
     */
    private Chain walkIndexChain(int head, boolean rootIndex, String queueName) throws Exception {
        String chainName = rootIndex ? "root index" : "queue index";
        Chain chain = new Chain(queueName, rootIndex);
        int pageNo = head;
        int prevPageNo = -1;
        while (pageNo != -1) {
            FindingType problem = null;
            String detail = null;
            Page page = null;
            ParsedIndexPage parsed = null;
            String from = prevPageNo == -1 ? (rootIndex ? chainName + " page" : "root index entry") : chainName + " page " + prevPageNo;
            if (!inRange(pageNo)) {
                problem = FindingType.PAGE_OUT_OF_RANGE;
                detail = from + " points to page " + pageNo + ", out of range [0.." + (numberPages - 1) + "]";
            } else if (owned.get(pageNo)) {
                problem = chain.pages.contains(pageNo) ? FindingType.CYCLE : FindingType.DUPLICATE_OWNER;
                detail = from + " points to page " + pageNo + (problem == FindingType.CYCLE ? " of the same chain" : " which is already owned by another chain");
            } else {
                page = read(pageNo);
                if (page.empty && pageNo != 0) {
                    problem = FindingType.REFERENCED_FREE_PAGE;
                    detail = from + " points to page " + pageNo + " which is marked free";
                } else {
                    parsed = parseIndexPage(page, rootIndex);
                    if (parsed == null) {
                        problem = FindingType.DAMAGED_PAGE;
                        detail = chainName + " page " + pageNo + " is unreadable";
                        released.set(pageNo);
                        count(pageNo);
                    }
                }
            }
            if (problem != null) {
                if (chain.pages.size() == 0) {
                    if (rootIndex)
                        add(FindingType.UNREADABLE_ROOT_INDEX, null, link(prevPageNo, pageNo), problem + ": " + detail, Repair.STORE_DELETED);
                    else
                        add(problem, queueName, link(prevPageNo, pageNo), detail, Repair.QUEUE_REMOVED);
                    return null;
                }
                add(problem, queueName, link(prevPageNo, pageNo), detail, Repair.CHAIN_TRUNCATED);
                chain.rewrite = true;
                break;
            }
            claim(pageNo);
            chain.pages.add(pageNo);
            if (page.empty) {
                // Only page 0 gets here. It is never in the free list, but a flush would free it.
                add(FindingType.REFERENCED_FREE_PAGE, null, new int[]{pageNo}, chainName + " page " + pageNo + " is marked free", Repair.PAGE_REWRITTEN);
                chain.rewrite = true;
            }
            if (parsed.prevPage != prevPageNo) {
                if (!rootIndex && prevPageNo == -1 && parsed.prevPage == 0) {
                    add(FindingType.DAMAGED_PAGE, queueName, new int[]{pageNo}, chainName + " root page " + pageNo + " is not initialized", Repair.PAGE_REWRITTEN);
                    chain.emptyHead = true;
                    chain.rewrite = true;
                    break;
                }
                add(FindingType.BACKLINK_MISMATCH, queueName, link(prevPageNo, pageNo), chainName + " page " + pageNo + " has prev page " + parsed.prevPage + ", expected " + prevPageNo, Repair.PAGE_REWRITTEN);
                chain.rewrite = true;
            }
            if (parsed.validCount != parsed.nValid || parsed.validCount == 0 && (prevPageNo != -1 || parsed.nextPage != -1)) {
                add(FindingType.DAMAGED_PAGE, queueName, new int[]{pageNo}, chainName + " page " + pageNo + " has an inconsistent header: nEntries=" + parsed.entries.size() + ", nValid=" + parsed.nValid + ", valid entries=" + parsed.validCount, Repair.PAGE_REWRITTEN);
                chain.rewrite = true;
            }
            if (rootIndex) {
                for (int i = 0; i < parsed.entries.size(); i++) {
                    IndexEntry entry = parsed.entries.get(i);
                    if (entry.isValid())
                        chain.refs.add(new RootRef((String) entry.getKey(), entry.getRootPageNo(), chain.pages.size() - 1, i));
                }
            }
            prevPageNo = pageNo;
            pageNo = parsed.nextPage;
        }
        return chain;
    }

    /**
     * Parses an index page with bounds checks.
     *
     * @return the parsed page or null if the header or an entry doesn't fit into the page
     */
    private ParsedIndexPage parseIndexPage(Page page, boolean rootIndex) {
        byte[] data = page.data;
        ParsedIndexPage parsed = new ParsedIndexPage();
        parsed.prevPage = Util.readInt(data, IndexPage.POS_PREV_PAGE);
        parsed.nextPage = Util.readInt(data, IndexPage.POS_NEXT_PAGE);
        int nEntries = Util.readInt(data, IndexPage.POS_NENTRIES);
        parsed.nValid = Util.readInt(data, IndexPage.POS_NVALID);
        if (nEntries < 0 || parsed.nValid < 0 || parsed.nValid > nEntries)
            return null;
        int pos = IndexPage.START_DATA;
        for (int i = 0; i < nEntries; i++) {
            IndexEntry entry;
            int length;
            if (rootIndex) {
                if (pos + ROOT_ENTRY_OVERHEAD > data.length)
                    return null;
                int nameLength = Util.readInt(data, pos + 1);
                if (nameLength < 0 || nameLength > data.length - pos - ROOT_ENTRY_OVERHEAD)
                    return null;
                entry = new RootIndexEntry();
                length = nameLength + ROOT_ENTRY_OVERHEAD;
            } else {
                if (pos + QUEUE_ENTRY_LENGTH > data.length)
                    return null;
                entry = new QueueIndexEntry();
                length = QUEUE_ENTRY_LENGTH;
            }
            entry.readContent(data, pos);
            pos += length;
            parsed.entries.add(entry);
            if (entry.isValid())
                parsed.validCount++;
        }
        return parsed;
    }

    private void checkMessages(Chain chain) throws Exception {
        if (chain.emptyHead)
            return;
        for (int pos = 0; pos < chain.pages.size(); pos++) {
            ParsedIndexPage parsed = parseIndexPage(read(chain.pages.get(pos)), false);
            if (parsed == null)
                throw new IllegalStateException("queue index page " + chain.pages.get(pos) + " has changed during the check");
            for (int i = 0; i < parsed.entries.size(); i++) {
                QueueIndexEntry entry = (QueueIndexEntry) parsed.entries.get(i);
                if (entry.isValid() && !checkMessage(chain.queueName, entry))
                    chain.removeEntry(pos, i);
            }
        }
    }

    /**
     * Follows the page chain of a message by its page headers and claims the pages.
     *
     * @return true if the message is intact, false if it is damaged (finding added, pages released)
     */
    private boolean checkMessage(String queueName, QueueIndexEntry entry) throws Exception {
        int rootPageNo = entry.getRootPageNo();
        String what = "message " + entry.getKey();
        if (!inRange(rootPageNo)) {
            add(FindingType.PAGE_OUT_OF_RANGE, queueName, new int[]{rootPageNo}, what + ": root page " + rootPageNo + " is out of range [0.." + (numberPages - 1) + "]", Repair.ENTRY_REMOVED);
            return false;
        }
        if (messageRoots.get(rootPageNo))
            return true; // message shared with another queue index entry
        if (owned.get(rootPageNo)) {
            add(FindingType.DUPLICATE_OWNER, queueName, new int[]{rootPageNo}, what + ": root page " + rootPageNo + " is already owned by another chain", Repair.ENTRY_REMOVED);
            return false;
        }
        IntList claimed = new IntList();
        int pageNo = rootPageNo;
        int prevPageNo = -1;
        while (pageNo != -1) {
            FindingType problem = null;
            String detail = null;
            Page page = null;
            if (!inRange(pageNo)) {
                problem = FindingType.PAGE_OUT_OF_RANGE;
                detail = what + ": page " + prevPageNo + " points to page " + pageNo + ", out of range [0.." + (numberPages - 1) + "]";
            } else if (owned.get(pageNo)) {
                problem = claimed.contains(pageNo) ? FindingType.CYCLE : FindingType.DUPLICATE_OWNER;
                detail = what + ": page " + prevPageNo + " points to page " + pageNo + (problem == FindingType.CYCLE ? " of the same message" : " which is already owned by another chain");
            } else {
                page = read(pageNo);
                if (page.empty) {
                    problem = FindingType.REFERENCED_FREE_PAGE;
                    detail = what + ": message page " + pageNo + " is marked free";
                } else {
                    int length = Util.readInt(page.data, MessagePage.POS_LENGTH);
                    if (length < MessagePage.START_DATA || length > page.data.length) {
                        problem = FindingType.DAMAGED_PAGE;
                        detail = what + ": message page " + pageNo + " has an invalid length " + length;
                        claimed.add(pageNo);
                        count(pageNo);
                    }
                }
            }
            if (problem != null) {
                release(claimed);
                add(problem, queueName, link(prevPageNo, pageNo), detail, Repair.ENTRY_REMOVED);
                return false;
            }
            claim(pageNo);
            claimed.add(pageNo);
            prevPageNo = pageNo;
            pageNo = Util.readInt(page.data, MessagePage.POS_NEXT_PAGE);
        }
        if (deepCheck) {
            String error = deserialize(rootPageNo);
            if (error != null) {
                release(claimed);
                add(FindingType.UNREADABLE_MESSAGE, queueName, new int[]{rootPageNo}, what + " can't be deserialized: " + error, Repair.ENTRY_REMOVED);
                return false;
            }
        }
        messageRoots.set(rootPageNo);
        return true;
    }

    private String deserialize(int rootPageNo) {
        PageInputStream pis = new PageInputStream(ctx);
        try {
            pis.setRootPageNo(rootPageNo);
            MessageImpl message = MessageImpl.createInstance(pis.readInt());
            message.readContent(pis);
            return null;
        } catch (Exception | OutOfMemoryError e) {
            // OutOfMemoryError: a damaged length field let the message allocate a huge array
            return e.toString();
        } finally {
            try {
                pis.unloadPages();
                pis.reset();
            } catch (IOException ignored) {
            }
        }
    }

    /**
     * Reads every page not owned by a chain: non-empty ones are orphans or pages of removed entries.
     */
    private void sweep() throws Exception {
        for (int pageNo = 1; pageNo < numberPages; pageNo++) {
            if (owned.get(pageNo))
                continue;
            Page page = read(pageNo);
            count(pageNo);
            if (page.empty)
                continue;
            if (released.get(pageNo))
                toFree.add(pageNo);
            else
                orphans.add(pageNo);
        }
        if (orphans.size() > 0)
            add(FindingType.ORPHANED_PAGES, null, orphans.toArray(), orphans.size() + " non-empty pages are not referenced", Repair.PAGES_FREED);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Repair
    // ---------------------------------------------------------------------------------------------------------------

    private void performRepair(Chain rootChain, List<Chain> queueChains) throws Exception {
        backup();
        result.modified = true;
        for (Chain queueChain : queueChains) {
            if (queueChain.rewrite)
                rewriteChain(queueChain);
        }
        if (rootChain != null && rootChain.rewrite)
            rewriteChain(rootChain);
        for (int i = 0; i < toFree.size(); i++)
            free(toFree.get(i));
        for (int i = 0; i < orphans.size(); i++)
            free(orphans.get(i));
        for (Finding f : result.findings)
            logRepair(f);
        ctx.logSwiftlet.logWarning("sys$store", this + "/repair done, " + result.findings.size() + " findings, " + toFree.size() + " pages of removed entries and " + orphans.size() + " orphaned pages freed");
        // Rebuild the free page list once and drop cached pages
        ctx.cacheManager.reset();
    }

    private void deleteStore() throws Exception {
        backup();
        System.out.println("    Unrecoverable Error -- have to delete the whole persistent Store!");
        for (Finding f : result.findings)
            logRepair(f);
        ctx.logSwiftlet.logError("sys$store", "Unrecoverable Error -- have to delete the whole persistent Store!");
        store.deleteStore();
        ctx.cacheManager.reset();
        result.modified = true;
        result.storeDeleted = true;
    }

    private void logRepair(Finding f) {
        String msg = "Consistency check: " + f;
        if (f.repair != null && f.repair.isDataLoss()) {
            ctx.logSwiftlet.logError("sys$store", msg);
            if (f.repair == Repair.QUEUE_REMOVED)
                System.out.println("    Queue Store " + f.queueName + " is inconsistent - removed!");
        } else
            ctx.logSwiftlet.logWarning("sys$store", msg);
    }

    /**
     * Copies page.db to page.db.corrupt before the first modification if there is enough disk space.
     */
    private void backup() {
        File source = new File(store.getFilename()).getAbsoluteFile();
        File dest = new File(source.getPath() + CORRUPT_SUFFIX);
        long usable = source.getParentFile().getUsableSpace();
        if (usable - copyMargin <= source.length()) {
            ctx.logSwiftlet.logWarning("sys$store", this + "/not enough disk space to copy " + source + " (" + source.length() + " bytes, usable " + usable + " bytes), repairing without a copy");
            return;
        }
        try {
            Files.copy(source.toPath(), dest.toPath(), StandardCopyOption.REPLACE_EXISTING);
            result.corruptCopy = dest.getPath();
            ctx.logSwiftlet.logWarning("sys$store", this + "/copied the inconsistent store to " + dest + " before repair");
            System.out.println("    Copied the inconsistent store to " + dest + " before repair");
        } catch (IOException e) {
            dest.delete();
            ctx.logSwiftlet.logWarning("sys$store", this + "/unable to copy " + source + " to " + dest + ": " + e + ", repairing without a copy");
        }
    }

    private void free(int pageNo) throws Exception {
        store.free(store.createPage(pageNo));
    }

    private static int entryLength(IndexEntry entry) {
        if (entry instanceof RootIndexEntry)
            return ((RootIndexEntry) entry).queueNameByte.length + ROOT_ENTRY_OVERHEAD;
        return QUEUE_ENTRY_LENGTH;
    }

    /**
     * Rewrites an index chain in place: packs its remaining valid entries in chain order into the chain's pages, sets
     * the prev/next links and the header, and frees the pages no longer needed. The head page keeps its page number.
     * Packing never needs more pages than the entries had before, and page n is only written after pages 0..n were
     * read, so nothing is overwritten before it is read.
     */
    private void rewriteChain(Chain chain) throws Exception {
        IntList pages = chain.pages;
        int outIdx = 0;
        byte[] out = new byte[pageSize];
        int outPos = IndexPage.START_DATA;
        int outCount = 0;
        if (!chain.emptyHead) {
            for (int i = 0; i < pages.size(); i++) {
                ParsedIndexPage parsed = parseIndexPage(read(pages.get(i)), chain.rootIndex);
                if (parsed == null)
                    throw new IllegalStateException("index page " + pages.get(i) + " has changed during the check");
                BitSet removed = chain.removed.get(i);
                for (int j = 0; j < parsed.entries.size(); j++) {
                    IndexEntry entry = parsed.entries.get(j);
                    if (!entry.isValid() || removed != null && removed.get(j))
                        continue;
                    int length = entryLength(entry);
                    if (outPos + length > pageSize) {
                        if (outIdx + 1 >= pages.size())
                            throw new IllegalStateException("index chain overflow during rewrite, head page " + pages.get(0));
                        writeIndexPage(pages, outIdx, out, outCount, pages.get(outIdx + 1));
                        outIdx++;
                        out = new byte[pageSize];
                        outPos = IndexPage.START_DATA;
                        outCount = 0;
                    }
                    entry.writeContent(out, outPos);
                    outPos += length;
                    outCount++;
                }
            }
        }
        writeIndexPage(pages, outIdx, out, outCount, -1);
        for (int i = outIdx + 1; i < pages.size(); i++)
            free(pages.get(i));
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace("sys$store", this + "/rewriteChain, " + (chain.rootIndex ? "root index" : "queue " + chain.queueName) + ", pages before=" + pages.size() + ", after=" + (outIdx + 1));
    }

    private void writeIndexPage(IntList pages, int idx, byte[] data, int nEntries, int nextPage) throws Exception {
        Util.writeInt(idx == 0 ? -1 : pages.get(idx - 1), data, IndexPage.POS_PREV_PAGE);
        Util.writeInt(nextPage, data, IndexPage.POS_NEXT_PAGE);
        Util.writeInt(nEntries, data, IndexPage.POS_NENTRIES);
        Util.writeInt(nEntries, data, IndexPage.POS_NVALID);
        Page page = store.createPage(pages.get(idx));
        page.data = data;
        page.empty = false;
        page.dirty = true;
        store.put(page);
    }

    public String toString() {
        return "StoreVerifier";
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------------------------

    private static final class ParsedIndexPage {
        int prevPage;
        int nextPage;
        int nValid;
        int validCount;
        final List<IndexEntry> entries = new ArrayList<>();
    }

    private static final class RootRef {
        final String queueName;
        final int headPageNo;
        final int chainPos;
        final int ordinal;

        RootRef(String queueName, int headPageNo, int chainPos, int ordinal) {
            this.queueName = queueName;
            this.headPageNo = headPageNo;
            this.chainPos = chainPos;
            this.ordinal = ordinal;
        }
    }

    private static final class Chain {
        final String queueName;
        final boolean rootIndex;
        final IntList pages = new IntList();
        final List<RootRef> refs = new ArrayList<>();
        final Map<Integer, BitSet> removed = new HashMap<>(); // chain position -> removed entry ordinals
        boolean rewrite = false;
        boolean emptyHead = false;

        Chain(String queueName, boolean rootIndex) {
            this.queueName = queueName;
            this.rootIndex = rootIndex;
        }

        void removeEntry(int chainPos, int ordinal) {
            removed.computeIfAbsent(chainPos, k -> new BitSet()).set(ordinal);
            rewrite = true;
        }
    }

    private static final class IntList {
        int[] values = new int[8];
        int size = 0;

        void add(int value) {
            if (size == values.length)
                values = Arrays.copyOf(values, size * 2);
            values[size++] = value;
        }

        int get(int idx) {
            return values[idx];
        }

        int size() {
            return size;
        }

        boolean contains(int value) {
            for (int i = 0; i < size; i++) {
                if (values[i] == value)
                    return true;
            }
            return false;
        }

        int[] toArray() {
            return Arrays.copyOf(values, size);
        }
    }
}
