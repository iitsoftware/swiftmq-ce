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

package com.swiftmq.impl.topic.standard;

import com.swiftmq.impl.topic.standard.announce.TopicInfoFactory;
import com.swiftmq.jms.MessageImpl;
import com.swiftmq.jms.TopicImpl;
import com.swiftmq.swiftlet.Swiftlet;
import com.swiftmq.swiftlet.SwiftletManager;
import com.swiftmq.swiftlet.queue.QueuePushTransaction;
import com.swiftmq.swiftlet.queue.QueueSender;
import com.swiftmq.swiftlet.trace.TraceSpace;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class TopicBrokerTest {
    static final String ROOT = "testtopic";
    static final String ROUTER = "router2";
    static final String OTHER_ROUTER = "router3";

    static TopicManagerImpl topicManager;

    TopicBroker broker;

    /**
     * TopicSubscription looks up sys$topicmanager via the SwiftletManager singleton to build the
     * subscriber queue name of remote subscriptions. Register a bare TopicManagerImpl as an active
     * kernel swiftlet so that lookup works without a running router.
     */
    @BeforeAll
    @SuppressWarnings("unchecked")
    static void registerTopicManager() throws Exception {
        SwiftletManager sm = SwiftletManager.getInstance();
        Field tableField = SwiftletManager.class.getDeclaredField("swiftletTable");
        tableField.setAccessible(true);
        Map<String, Swiftlet> table = (Map<String, Swiftlet>) tableField.get(sm);
        if (table == null) {
            table = new HashMap<>();
            tableField.set(sm, table);
        }
        topicManager = new TopicManagerImpl();
        Field kernelField = Swiftlet.class.getDeclaredField("kernel");
        kernelField.setAccessible(true);
        kernelField.set(topicManager, true);
        Field stateField = Swiftlet.class.getDeclaredField("state");
        stateField.setAccessible(true);
        stateField.set(topicManager, Swiftlet.STATE_ACTIVE);
        table.put("sys$topicmanager", topicManager);
    }

    @BeforeEach
    void createBroker() {
        TopicManagerContext ctx = new TopicManagerContext();
        ctx.traceSpace = new TraceSpace("test", false) {
            public void trace(String subEntity, String message) {
            }

            protected void closeSpaceResources() {
            }
        };
        ctx.topicManager = topicManager;
        broker = new TopicBroker(ctx, ROOT);
        broker.addTopic(ROOT, new String[]{ROOT});
    }

    private void announce(String router, int count) {
        broker.processTopicInfo(TopicInfoFactory.createTopicInfo(router, ROOT, new String[]{ROOT}, count));
    }

    private TopicSubscription remoteSubscription(String router) {
        for (TopicSubscription ts : broker.getNodeSubscriptions(ROOT)) {
            if (ts.isRemote() && router.equals(ts.getDestination()))
                return ts;
        }
        return null;
    }

    // (a) keep-on-unsubscribe set on an existing dynamic remote subscription
    @Test
    void staticKeepOnExistingDynamicSubscriptionSurvivesUnsubscribeAndRouteLoss() {
        announce(ROUTER, 1);
        TopicSubscription dynamic = remoteSubscription(ROUTER);
        assertNotNull(dynamic);

        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);
        assertSame(dynamic, ts);
        assertTrue(ts.isStaticSubscription());
        assertTrue(ts.isKeepOnUnsubscribe());
        assertEquals(1, broker.getNodeSubscriptions(ROOT).size());

        announce(ROUTER, 0);
        assertSame(dynamic, remoteSubscription(ROUTER));
        assertFalse(ts.isAnnounced());

        broker.removeRemoteSubscriptions(ROUTER);
        assertSame(dynamic, remoteSubscription(ROUTER));
        assertEquals(1, broker.getNodeSubscriptions(ROOT).size());
    }

    // (b) static subscription created before any dynamic one: node-null branch
    @Test
    void staticKeepWithoutNodeKeepsFlag() {
        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);
        assertNotNull(ts);
        assertTrue(ts.isStaticSubscription());
        assertTrue(ts.isKeepOnUnsubscribe());

        announce(ROUTER, 1);
        announce(ROUTER, 0);
        broker.removeRemoteSubscriptions(ROUTER);
        assertSame(ts, remoteSubscription(ROUTER));
        assertEquals(1, broker.getNodeSubscriptions(ROOT).size());
    }

    // (b) static subscription created before any dynamic one of that router: ts-null branch
    @Test
    void staticKeepWithExistingNodeButNoSubscriptionKeepsFlag() {
        announce(OTHER_ROUTER, 1);
        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);
        assertNotNull(ts);
        assertTrue(ts.isStaticSubscription());
        assertTrue(ts.isKeepOnUnsubscribe());

        announce(ROUTER, 0);
        broker.removeRemoteSubscriptions(ROUTER);
        assertSame(ts, remoteSubscription(ROUTER));
        assertEquals(2, broker.getNodeSubscriptions(ROOT).size());
    }

    // (c) removeStaticSubscription on a still-announced subscription
    @Test
    void removeStaticOnAnnouncedSubscriptionKeepsSubscription() {
        announce(ROUTER, 1);
        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);

        broker.removeStaticSubscription(ROUTER);
        assertSame(ts, remoteSubscription(ROUTER));
        assertFalse(ts.isStaticSubscription());
        assertFalse(ts.isKeepOnUnsubscribe());

        // Now a plain dynamic subscription again: unsubscribe removes it
        announce(ROUTER, 0);
        assertNull(remoteSubscription(ROUTER));
        assertTrue(broker.getNodeSubscriptions(ROOT).isEmpty());
    }

    @Test
    void removeStaticOnUnannouncedSubscriptionRemovesIt() {
        broker.addStaticSubscription(ROUTER, true);
        assertNotNull(remoteSubscription(ROUTER));

        broker.removeStaticSubscription(ROUTER);
        assertNull(remoteSubscription(ROUTER));
        assertFalse(broker.subscriptions.containsKey(ROOT), "empty node is removed");
    }

    // ---- broker subscriber id lifetime (SWIF-377) ----

    private int reservedIds() {
        return broker.brokerSubscriberIds.cardinality();
    }

    private boolean reserved(int id) {
        return broker.brokerSubscriberIds.get(id);
    }

    private TopicSubscription localSubscription(String queueName) {
        TopicSubscription sub = new TopicSubscription(-1, ROOT, new String[]{ROOT}, false, null, null, queueName);
        sub.setBroker(broker);
        return sub;
    }

    // Subscriber transactions go into mocked push transactions instead of a queue
    private static void attachSender(TopicSubscription sub) throws Exception {
        QueueSender sender = mock(QueueSender.class);
        when(sender.createTransaction()).thenAnswer(inv -> mock(QueuePushTransaction.class));
        sub.queueSender = sender;
    }

    private static MessageImpl message() throws Exception {
        MessageImpl msg = new MessageImpl();
        msg.setJMSDestination(new TopicImpl(ROOT));
        msg.setDestQueue(ROOT);
        return msg;
    }

    @Test
    void remoteSubscriptionChurnReleasesIds() {
        int baseline = reservedIds();
        for (int i = 0; i < 10000; i++) {
            announce(ROUTER, 1);
            assertEquals(baseline + 1, reservedIds());
            announce(ROUTER, 0);
        }
        assertEquals(baseline, reservedIds());
        assertEquals(0, broker.brokerSubscriberIds.nextClearBit(0));
    }

    @Test
    void routeLossReleasesNormalRemoteSubscriptionsKeepsStaticKeep() {
        announce(ROUTER, 1);
        int normalId = remoteSubscription(ROUTER).getBrokerSubscriberId();
        broker.addStaticSubscription(OTHER_ROUTER, true);
        announce(OTHER_ROUTER, 1);
        TopicSubscription kept = remoteSubscription(OTHER_ROUTER);
        int keptId = kept.getBrokerSubscriberId();
        assertNotEquals(normalId, keptId);

        broker.removeRemoteSubscriptions(ROUTER);
        assertNull(remoteSubscription(ROUTER));
        assertFalse(reserved(normalId));

        broker.removeRemoteSubscriptions(OTHER_ROUTER);
        assertSame(kept, remoteSubscription(OTHER_ROUTER));
        assertTrue(reserved(keptId));
        assertEquals(1, kept.getBrokerSubscriberIdHandle().getRefCount());
        assertEquals(1, reservedIds());
    }

    @Test
    void removeRemoteSubscriptionRemovedTwiceReleasesOnce() {
        announce(ROUTER, 1);
        TopicSubscription ts = remoteSubscription(ROUTER);
        announce(ROUTER, 0);
        announce(ROUTER, 0);
        broker.removeRemoteSubscriptions(ROUTER);
        assertEquals(0, ts.getBrokerSubscriberIdHandle().getRefCount());
        assertEquals(0, reservedIds());
    }

    @Test
    void localSubscribeUnsubscribeReleasesId() {
        TopicSubscription a = localSubscription("qa");
        TopicSubscription b = localSubscription("qb");
        broker.subscribe(a);
        broker.subscribe(b);
        assertEquals(0, a.getBrokerSubscriberId());
        assertEquals(1, b.getBrokerSubscriberId());

        broker.unsubscribe(a);
        assertFalse(reserved(0));
        assertTrue(reserved(1));
        assertEquals(0, a.getBrokerSubscriberIdHandle().getRefCount());

        // Lowest free id is reused for the next subscription
        TopicSubscription c = localSubscription("qc");
        broker.subscribe(c);
        assertEquals(0, c.getBrokerSubscriberId());
        broker.unsubscribe(b);
        broker.unsubscribe(c);
        assertEquals(0, reservedIds());
        assertFalse(broker.subscriptions.containsKey(ROOT));
    }

    @Test
    void localUnsubscribeWithoutNodeReleasesId() {
        TopicSubscription a = localSubscription("qa");
        broker.subscribe(a);
        broker.subscriptions.remove(ROOT);
        broker.unsubscribe(a);
        assertFalse(reserved(a.getBrokerSubscriberId()));
        assertEquals(0, a.getBrokerSubscriberIdHandle().getRefCount());
        // a second unsubscribe does not over-release
        broker.unsubscribe(a);
        assertEquals(0, a.getBrokerSubscriberIdHandle().getRefCount());
    }

    @Test
    void removeStaticOnAnnouncedSubscriptionKeepsId() {
        announce(ROUTER, 1);
        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);
        int id = ts.getBrokerSubscriberId();

        broker.removeStaticSubscription(ROUTER);
        assertTrue(reserved(id), "announced subscription stays and keeps its id");
        assertEquals(1, ts.getBrokerSubscriberIdHandle().getRefCount());

        announce(ROUTER, 0);
        assertFalse(reserved(id));
    }

    @Test
    void removeStaticOnUnannouncedSubscriptionFreesId() {
        broker.addStaticSubscription(ROUTER, true);
        int id = remoteSubscription(ROUTER).getBrokerSubscriberId();
        assertTrue(reserved(id));

        broker.removeStaticSubscription(ROUTER);
        assertFalse(reserved(id));
        assertEquals(0, reservedIds());
    }

    // An id is never reassigned while an open transaction still holds a slot for it
    @Test
    void openTransactionPreventsIdReuse() throws Exception {
        announce(ROUTER, 1);
        TopicSubscription a = remoteSubscription(ROUTER);
        attachSender(a);
        int idA = a.getBrokerSubscriberId();

        TopicTransaction tx = (TopicTransaction) broker.createPushTransaction();
        broker.putMessage(tx, message());
        TopicSubscriberTransaction txA = tx.getTopicSubscriberTransaction(idA);
        assertNotNull(txA);
        assertSame(a, txA.getTopicSubscription());

        announce(ROUTER, 0);
        assertNull(remoteSubscription(ROUTER));
        assertTrue(reserved(idA), "open transaction keeps A's id reserved");

        announce(ROUTER, 1);
        TopicSubscription b = remoteSubscription(ROUTER);
        assertNotSame(a, b);
        attachSender(b);
        int idB = b.getBrokerSubscriberId();
        assertNotEquals(idA, idB);

        broker.putMessage(tx, message());
        TopicSubscriberTransaction txB = tx.getTopicSubscriberTransaction(idB);
        assertNotNull(txB);
        assertNotSame(txA, txB);
        assertSame(b, txB.getTopicSubscription());
        assertSame(txA, tx.getTopicSubscriberTransaction(idA));
        verify(txA.getTransaction(), times(1)).putMessage(any());
        verify(txB.getTransaction(), times(1)).putMessage(any());

        broker.commit(tx);
        verify(txA.getTransaction()).commit();
        verify(txB.getTransaction()).commit();
        assertFalse(reserved(idA), "commit frees A's id");
        assertTrue(reserved(idB));

        announce(OTHER_ROUTER, 1);
        assertEquals(idA, remoteSubscription(OTHER_ROUTER).getBrokerSubscriberId(), "A's id is the next allocated");
    }

    // The id lock is independent of the broker lock: ids are released and acquired from threads
    // that do not hold the broker lock (TopicTransaction.unlockQueues, async callbacks)
    @Test
    void idReleaseAndAcquireDoNotNeedBrokerLock() {
        announce(ROUTER, 1);
        BrokerSubscriberId id = remoteSubscription(ROUTER).getBrokerSubscriberIdHandle();
        assertNotSame(broker.lock, broker.brokerSubscriberIdLock);
        broker.lock.lock();
        try {
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                CompletableFuture.runAsync(() -> {
                    id.acquire();
                    id.release();
                    BrokerSubscriberId other = BrokerSubscriberId.allocate(broker.ctx, broker.brokerSubscriberIds, broker.brokerSubscriberIdLock);
                    other.release();
                }).get(5, TimeUnit.SECONDS);
            });
        } finally {
            broker.lock.unlock();
        }
        assertEquals(1, id.getRefCount());
        assertTrue(reserved(id.getValue()));
        assertEquals(1, reservedIds());
        assertFalse(broker.brokerSubscriberIdLock.isLocked());
    }
}
