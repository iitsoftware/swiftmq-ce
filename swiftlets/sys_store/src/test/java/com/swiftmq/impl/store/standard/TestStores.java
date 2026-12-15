package com.swiftmq.impl.store.standard;

import com.swiftmq.impl.store.standard.cache.CacheManager;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.impl.store.standard.index.ReferenceMap;
import com.swiftmq.impl.store.standard.pagedb.PageSize;
import com.swiftmq.mgmt.Entity;
import com.swiftmq.mgmt.Property;
import com.swiftmq.swiftlet.log.LogSwiftlet;
import com.swiftmq.swiftlet.trace.TraceSpace;

import java.io.File;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Minimal store context for unit tests: real StableStore (offline) and CacheManager on a directory, mocked log
 * Swiftlet, disabled trace space. The StoreContext constructors need a running SwiftletManager, so it is a mock.
 */
public final class TestStores {
    public static final int PAGE_SIZE = 2048;

    private TestStores() {
    }

    public static void initPageSize(int pageSize) {
        Property property = mock(Property.class);
        when(property.getValue()).thenReturn(pageSize);
        Entity entity = mock(Entity.class);
        when(entity.getProperty(anyString())).thenReturn(property);
        PageSize.init(entity);
    }

    public static StoreContext createContext(File dir, int initialPages) throws Exception {
        initPageSize(PAGE_SIZE);
        StoreContext ctx = mock(StoreContext.class);
        ctx.traceSpace = new TraceSpace("test", false) {
            public void trace(String subEntity, String message) {
            }

            protected void closeSpaceResources() {
            }
        };
        ctx.traceSpace.enabled = false;
        ctx.logSwiftlet = mock(LogSwiftlet.class);
        ctx.referenceMap = new ReferenceMap(ctx);
        ctx.stableStore = new StableStore(ctx, dir.getPath(), initialPages, true);
        ctx.cacheManager = new CacheManager(ctx, ctx.stableStore, 64, 128);
        return ctx;
    }
}
