package com.swiftmq.impl.store.standard.index;

import com.swiftmq.impl.store.standard.cache.Page;
import com.swiftmq.impl.store.standard.cache.StableStore;
import com.swiftmq.jms.TextMessageImpl;
import com.swiftmq.tools.util.DataByteArrayOutputStream;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Writes a small intact page.db for tests outside this package: root index page 0 with one queue "q1" holding
 * one-page text messages. Written directly through the StableStore, the cache is not involved.
 */
public final class PageDbFixture {
    private PageDbFixture() {
    }

    /**
     * @return the root pages of the messages
     */
    public static int[] build(StableStore store, int nMessages) throws Exception {
        int queueHead = 1;
        store.ensure(queueHead + nMessages);
        int[] messagePages = new int[nMessages];
        List<QueueIndexEntry> entries = new ArrayList<>();
        for (int i = 0; i < nMessages; i++) {
            messagePages[i] = queueHead + 1 + i;
            writeMessage(store, messagePages[i], "m" + i);
            QueueIndexEntry entry = new QueueIndexEntry();
            entry.setKey((long) i + 1);
            entry.setRootPageNo(messagePages[i]);
            entry.setPriority(4);
            entry.setDeliveryCount(1);
            entry.setExpirationTime(-1);
            entry.setValid(true);
            entries.add(entry);
        }
        writeIndexPage(store, queueHead, entries);
        RootIndexEntry rootEntry = new RootIndexEntry();
        rootEntry.setKey("q1");
        rootEntry.setRootPageNo(queueHead);
        rootEntry.setValid(true);
        writeIndexPage(store, 0, List.of(rootEntry));
        store.sync();
        return messagePages;
    }

    private static void writeMessage(StableStore store, int pageNo, String text) throws Exception {
        TextMessageImpl message = new TextMessageImpl();
        message.setJMSMessageID("ID:" + text);
        message.setText(text);
        DataByteArrayOutputStream dbos = new DataByteArrayOutputStream();
        message.writeContent(dbos);
        byte[] content = Arrays.copyOf(dbos.getBuffer(), dbos.getCount());
        Page page = store.createPage(pageNo);
        page.empty = false;
        System.arraycopy(content, 0, page.data, MessagePage.START_DATA, content.length);
        Util.writeInt(-1, page.data, MessagePage.POS_PREV_PAGE);
        Util.writeInt(-1, page.data, MessagePage.POS_NEXT_PAGE);
        Util.writeInt(content.length + MessagePage.START_DATA, page.data, MessagePage.POS_LENGTH);
        store.put(page);
    }

    private static void writeIndexPage(StableStore store, int pageNo, List<? extends IndexEntry> entries) throws Exception {
        Page page = store.createPage(pageNo);
        page.empty = false;
        Util.writeInt(-1, page.data, IndexPage.POS_PREV_PAGE);
        Util.writeInt(-1, page.data, IndexPage.POS_NEXT_PAGE);
        int pos = IndexPage.START_DATA;
        for (IndexEntry entry : entries) {
            entry.writeContent(page.data, pos);
            pos += entry.getLength();
        }
        Util.writeInt(entries.size(), page.data, IndexPage.POS_NENTRIES);
        Util.writeInt(entries.size(), page.data, IndexPage.POS_NVALID);
        store.put(page);
    }
}
