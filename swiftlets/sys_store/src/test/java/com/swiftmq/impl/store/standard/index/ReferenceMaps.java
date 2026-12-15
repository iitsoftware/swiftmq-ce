package com.swiftmq.impl.store.standard.index;

import java.util.Map;
import java.util.TreeMap;

/**
 * Read access to the counts of a ReferenceMap for tests outside this package.
 */
public final class ReferenceMaps {
    private ReferenceMaps() {
    }

    public record Counts(int refCount, int activeRefs) {
    }

    public static Counts counts(MessagePageReference ref) {
        if (ref == null)
            return null;
        ref.lock.lock();
        try {
            return new Counts(ref.refCount, ref.activeRefs);
        } finally {
            ref.lock.unlock();
        }
    }

    /**
     * @return root page number -> counts, sorted by page number
     */
    public static Map<Integer, Counts> snapshot(ReferenceMap referenceMap) {
        Map<Integer, Counts> snapshot = new TreeMap<>();
        referenceMap.map.forEach((pageNo, ref) -> snapshot.put(pageNo, counts(ref)));
        return snapshot;
    }
}
