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

import com.swiftmq.jms.MessageImpl;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The in-memory reference changes a store transaction made while building its journal: ReferenceMap counts,
 * active marks and the persistent keys of referencable messages. The undo of the journal restores the pages,
 * undo() restores these. QueueIndex records each change right after it is made, so a QueueIndex.add/remove that
 * throws halfway leaves exactly the changes made so far. Once the commit record is submitted the changes are
 * final (LogManagerEventProcessor unmarks the active references) and forget() drops them.
 * <p>
 * Not used for recovery: the ReferenceMap is rebuilt from the index at startup.
 */
public class ReferenceUndoLog {
    private final Lock lock = new ReentrantLock();
    private List<Runnable> undoActions = new ArrayList<>();

    private void record(Runnable undoAction) {
        lock.lock();
        try {
            undoActions.add(undoAction);
        } finally {
            lock.unlock();
        }
    }

    /**
     * ref.decRefCountAndMarkActive() returned ref.
     */
    void decremented(MessagePageReference ref) {
        record(ref::undoDecRefCountAndMarkActive);
    }

    /**
     * The last reference of a message was removed from the map.
     */
    void removed(ReferenceMap referenceMap, Integer pageNo, MessagePageReference ref) {
        if (ref != null)
            record(() -> referenceMap.restoreReference(pageNo, ref));
    }

    /**
     * referenceMap.incRefCount(pageNo) returned ref, which it may have created.
     */
    void incremented(ReferenceMap referenceMap, Integer pageNo, MessagePageReference ref) {
        record(() -> referenceMap.undoIncRefCount(pageNo, ref));
    }

    /**
     * The persistent key of message was changed from previousKey.
     */
    void persistentKeyChanged(MessageImpl message, Object previousKey) {
        record(() -> message.setPersistentKey(previousKey));
    }

    private List<Runnable> take() {
        lock.lock();
        try {
            List<Runnable> taken = undoActions;
            undoActions = new ArrayList<>();
            return taken;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reverts the recorded changes in reverse order and drops them, so a second undo reverts nothing.
     */
    public void undo() {
        List<Runnable> taken = take();
        for (int i = taken.size() - 1; i >= 0; i--)
            taken.get(i).run();
    }

    /**
     * The changes are committed: drops them without reverting.
     */
    public void forget() {
        take();
    }

    public boolean isEmpty() {
        lock.lock();
        try {
            return undoActions.isEmpty();
        } finally {
            lock.unlock();
        }
    }
}
