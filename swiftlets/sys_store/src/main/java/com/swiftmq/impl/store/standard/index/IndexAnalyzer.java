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

package com.swiftmq.impl.store.standard.index;

import com.swiftmq.impl.store.standard.StoreContext;
import com.swiftmq.swiftlet.SwiftletManager;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class IndexAnalyzer {
    StoreContext ctx = null;

    public IndexAnalyzer(StoreContext ctx) {
        this.ctx = ctx;
    }

    private void dumpPage(PrintWriter writer, IndexPage p, boolean collect) throws Exception {
        writer.println(p);
        for (Iterator iter = p.iterator(); iter.hasNext(); ) {
            IndexEntry entry = (IndexEntry) iter.next();
            if (entry.isValid()) {
                if (collect) {
                    List list = new ArrayList();
                    int pageNo = entry.getRootPageNo();
                    MessagePage mp = null;
                    do {
                        list.add(Integer.valueOf(pageNo));
                        mp = new MessagePage(ctx.cacheManager.fetchAndPin(pageNo));
                        ctx.cacheManager.unpin(pageNo);
                        pageNo = mp.getNextPage();
                    } while (mp.getNextPage() != -1);
                    writer.println("  " + entry + " MessagePages=" + list);
                } else
                    writer.println("  " + entry);
            } else
                writer.println("  <deleted entry>");
        }
        writer.println("\n\n");
        ctx.cacheManager.shrink();
    }

    public void buildReferences() throws Exception {
        ctx.referenceMap.clear();
        RootIndexPage indexPage = new RootIndexPage(ctx, 0);
        indexPage.load();
        if (indexPage.getPrevPage() == 0)
            indexPage.unload();
        else {
            IndexPage actPage = indexPage;
            boolean done = false;
            do {
                for (Iterator iter = actPage.iterator(); iter.hasNext(); ) {
                    IndexEntry entry = (IndexEntry) iter.next();
                    if (entry.isValid())
                        buildQueueIndexReferences(entry.getRootPageNo());
                }
                actPage.unload();
                done = actPage.getNextPage() == -1;
                if (!done) {
                    actPage = new RootIndexPage(ctx, actPage.getNextPage());
                    actPage.load();
                }
            } while (!done);
        }
        ctx.referenceMap.removeReferencesLessThan(1);
        ctx.referenceMap.dump();
    }

    public void buildQueueIndexReferences(int rootPageNo) throws Exception {
        QueueIndexPage indexPage = new QueueIndexPage(ctx, rootPageNo);
        indexPage.load();
        if (indexPage.getPrevPage() == 0)
            indexPage.unload();
        else {
            IndexPage actPage = indexPage;
            boolean done = false;
            do {
                for (Iterator iter = actPage.iterator(); iter.hasNext(); ) {
                    IndexEntry entry = (IndexEntry) iter.next();
                    if (entry.isValid()) {
                        MessagePageReference ref = ctx.referenceMap.getReference(Integer.valueOf(entry.getRootPageNo()), true);
                        ref.incRefCount();
                    }
                }
                actPage.unload();
                done = actPage.getNextPage() == -1;
                if (!done) {
                    actPage = new QueueIndexPage(ctx, actPage.getNextPage());
                    actPage.load();
                }
            } while (!done);
        }
    }

    public void analyzeRootIndex(PrintWriter writer) throws Exception {
        RootIndexPage indexPage = new RootIndexPage(ctx, 0);
        indexPage.load();
        if (indexPage.getPrevPage() == 0) {
            writer.println("rootindex is empty");
            indexPage.unload();
        } else {
            IndexPage actPage = indexPage;
            boolean done = false;
            do {
                dumpPage(writer, actPage, false);
                for (Iterator iter = actPage.iterator(); iter.hasNext(); ) {
                    IndexEntry entry = (IndexEntry) iter.next();
                    if (entry.isValid())
                        analyzeQueueIndex(new PrintWriter(new FileWriter(entry.getKey() + ".analyze"), true), entry.getRootPageNo());
                }
                actPage.unload();
                done = actPage.getNextPage() == -1;
                if (!done) {
                    actPage = new RootIndexPage(ctx, actPage.getNextPage());
                    actPage.load();
                }
            } while (!done);
        }
    }

    public void analyzeQueueIndex(PrintWriter writer, int rootPageNo) throws Exception {
        QueueIndexPage indexPage = new QueueIndexPage(ctx, rootPageNo);
        indexPage.load();
        if (indexPage.getPrevPage() == 0) {
            writer.println("queueindex is empty");
            indexPage.unload();
        } else {
            IndexPage actPage = indexPage;
            boolean done = false;
            do {
                dumpPage(writer, actPage, true);
                actPage.unload();
                done = actPage.getNextPage() == -1;
                if (!done) {
                    actPage = new QueueIndexPage(ctx, actPage.getNextPage());
                    actPage.load();
                }
            } while (!done);
        }
    }

    /**
     * Verifies the store structure with the {@link StoreVerifier}.
     *
     * @param recover true: repair the store (entry-granular, see StoreVerifier); false: stop the instance on an
     *                inconsistency, the store is not modified (orphaned pages are only reported)
     */
    public void checkConsistency(boolean recover) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/checkConsistency, recover=" + recover + " ...");
        StoreVerifier.Result result;
        try {
            result = new StoreVerifier(ctx).run(recover);
        } catch (Exception e) {
            ctx.logSwiftlet.logError("sys$store", toString() + "/checkConsistency, exception: " + e);
            stopInstance("Unrecoverable Error -- consistency check of the persistent Store failed: " + e + "! Instance STOPPED!");
            return;
        }
        if (!recover) {
            for (StoreVerifier.Finding finding : result.getFindings()) {
                if (finding.getType() == StoreVerifier.FindingType.ORPHANED_PAGES)
                    ctx.logSwiftlet.logWarning("sys$store", "Consistency check: " + finding);
                else
                    ctx.logSwiftlet.logError("sys$store", "Consistency check: " + finding);
            }
            if (result.hasInconsistency()) {
                stopInstance("Unrecoverable Error -- persistent Store is inconsistent! Instance STOPPED!");
                return;
            }
        }
        if (result.isDataLost()) {
            ctx.logSwiftlet.logError("sys$store", "The consistency check of the persistent store has found inconsistent data.");
            ctx.logSwiftlet.logError("sys$store", "This has been corrected (the store is now consistent).");
            ctx.logSwiftlet.logError("sys$store", "However, you might have lost persistent data.");
            ctx.logSwiftlet.logError("sys$store", "To avoid inconsistent data in future,");
            ctx.logSwiftlet.logError("sys$store", "please consider to enable 'force-sync' of the transaction log.");
            System.out.println("\n*** The consistency check of the persistent store has found inconsistent data.");
            System.out.println("*** This has been corrected (the store is now consistent).");
            System.out.println("*** However, you might have lost persistent data.");
            System.out.println("*** To avoid inconsistent data in future,");
            System.out.println("*** please consider to enable 'force-sync' of the transaction log.\n");
        }
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace("sys$store", toString() + "/checkConsistency...done.");
    }

    private void stopInstance(String message) {
        System.out.println("    " + message);
        ctx.logSwiftlet.logError("sys$store", message);
        SwiftletManager.getInstance().disableShutdownHook();
        System.exit(-1);
    }

    public String toString() {
        return "IndexAnalyzer";
    }
}
