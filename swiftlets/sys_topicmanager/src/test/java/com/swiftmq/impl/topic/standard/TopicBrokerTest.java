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
import com.swiftmq.swiftlet.Swiftlet;
import com.swiftmq.swiftlet.SwiftletManager;
import com.swiftmq.swiftlet.trace.TraceSpace;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TopicBrokerTest {
    static final String ROOT = "testtopic";
    static final String ROUTER = "router2";
    static final String OTHER_ROUTER = "router3";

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
        TopicManagerImpl topicManager = new TopicManagerImpl();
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

    private int usedIds() {
        return broker.brokerSubscriberIds.cardinality();
    }

    private TopicSubscription localSubscription(String queueName) {
        TopicSubscription ts = new TopicSubscription(0, ROOT, new String[]{ROOT}, false, null, null, queueName);
        ts.setBroker(broker);
        return ts;
    }

    // (a) keep-on-unsubscribe set on an existing dynamic remote subscription
    @Test
    void staticKeepOnExistingDynamicSubscriptionSurvivesUnsubscribeAndRouteLoss() {
        announce(ROUTER, 1);
        TopicSubscription dynamic = remoteSubscription(ROUTER);
        assertNotNull(dynamic);
        int id = dynamic.getBrokerSubscriberId();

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
        assertTrue(broker.brokerSubscriberIds.get(id), "kept subscription must keep its id");
        assertEquals(1, usedIds());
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
        assertTrue(broker.brokerSubscriberIds.get(ts.getBrokerSubscriberId()));
        assertEquals(1, usedIds());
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
        assertEquals(2, usedIds());
    }

    // (c) removeStaticSubscription on a still-announced subscription
    @Test
    void removeStaticOnAnnouncedSubscriptionKeepsSubscriptionAndId() {
        announce(ROUTER, 1);
        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);
        int id = ts.getBrokerSubscriberId();

        broker.removeStaticSubscription(ROUTER);
        assertSame(ts, remoteSubscription(ROUTER));
        assertFalse(ts.isStaticSubscription());
        assertFalse(ts.isKeepOnUnsubscribe());
        assertTrue(broker.brokerSubscriberIds.get(id), "id of the remaining dynamic subscription must stay reserved");

        // The id must not be handed out again while the subscription is in the node
        TopicSubscription local = localSubscription("q1@router1");
        broker.subscribe(local);
        assertNotEquals(id, local.getBrokerSubscriberId());

        // Now a plain dynamic subscription again: unsubscribe removes it and frees the id once
        announce(ROUTER, 0);
        assertNull(remoteSubscription(ROUTER));
        assertFalse(broker.brokerSubscriberIds.get(id));
        assertTrue(broker.brokerSubscriberIds.get(local.getBrokerSubscriberId()));
        assertEquals(1, usedIds());
    }

    @Test
    void removeStaticOnUnannouncedSubscriptionRemovesItAndFreesId() {
        broker.addStaticSubscription(ROUTER, true);
        TopicSubscription ts = remoteSubscription(ROUTER);
        assertTrue(broker.brokerSubscriberIds.get(ts.getBrokerSubscriberId()));

        broker.removeStaticSubscription(ROUTER);
        assertNull(remoteSubscription(ROUTER));
        assertEquals(0, usedIds());
    }

    // (d) id leak on remote subscribe/unsubscribe cycles
    @Test
    void remoteSubscribeUnsubscribeCyclesDoNotLeakIds() {
        int start = usedIds();
        for (int i = 0; i < 10000; i++) {
            announce(ROUTER, 1);
            assertNotNull(remoteSubscription(ROUTER));
            announce(ROUTER, 0);
            assertNull(remoteSubscription(ROUTER));
        }
        assertEquals(start, usedIds());
    }

    // (d) route loss frees the ids of normal remote subscriptions, not of static keep ones
    @Test
    void routeLossFreesIdsOfNormalButNotOfStaticKeepSubscriptions() {
        announce(ROUTER, 1);
        announce(OTHER_ROUTER, 1);
        broker.addStaticSubscription(OTHER_ROUTER, true);
        TopicSubscription normal = remoteSubscription(ROUTER);
        TopicSubscription kept = remoteSubscription(OTHER_ROUTER);
        assertEquals(2, usedIds());

        broker.removeRemoteSubscriptions(ROUTER);
        assertNull(remoteSubscription(ROUTER));
        assertFalse(broker.brokerSubscriberIds.get(normal.getBrokerSubscriberId()));
        assertEquals(1, usedIds());

        broker.removeRemoteSubscriptions(OTHER_ROUTER);
        assertSame(kept, remoteSubscription(OTHER_ROUTER));
        assertTrue(broker.brokerSubscriberIds.get(kept.getBrokerSubscriberId()));
        assertEquals(1, usedIds());

        // A static subscription without keep-on-unsubscribe is removed on route loss and frees its id
        broker.addStaticSubscription(ROUTER, false);
        assertEquals(2, usedIds());
        broker.removeRemoteSubscriptions(ROUTER);
        assertNull(remoteSubscription(ROUTER));
        assertEquals(1, usedIds());
    }

    @Test
    void routeLossDoesNotFreeIdReassignedAfterwards() {
        announce(ROUTER, 1);
        int id = remoteSubscription(ROUTER).getBrokerSubscriberId();
        broker.removeRemoteSubscriptions(ROUTER);
        assertEquals(0, usedIds());

        // The freed id is re-used; a second route loss / unsubscribe must not release it
        TopicSubscription local = localSubscription("q1@router1");
        broker.subscribe(local);
        assertEquals(id, local.getBrokerSubscriberId());
        broker.removeRemoteSubscriptions(ROUTER);
        announce(ROUTER, 0);
        assertTrue(broker.brokerSubscriberIds.get(id));
        assertEquals(1, usedIds());
    }

    // (e) local subscribe/unsubscribe reserve and free ids
    @Test
    void localSubscribeAndUnsubscribeReserveAndFreeIds() {
        TopicSubscription s1 = localSubscription("q1@router1");
        TopicSubscription s2 = localSubscription("q2@router1");
        broker.subscribe(s1);
        broker.subscribe(s2);
        assertNotEquals(s1.getBrokerSubscriberId(), s2.getBrokerSubscriberId());
        assertTrue(broker.brokerSubscriberIds.get(s1.getBrokerSubscriberId()));
        assertTrue(broker.brokerSubscriberIds.get(s2.getBrokerSubscriberId()));
        assertEquals(2, usedIds());
        List<TopicSubscription> subs = broker.getNodeSubscriptions(ROOT);
        assertTrue(subs.contains(s1) && subs.contains(s2));

        broker.unsubscribe(s1);
        assertFalse(broker.brokerSubscriberIds.get(s1.getBrokerSubscriberId()));
        assertTrue(broker.brokerSubscriberIds.get(s2.getBrokerSubscriberId()));
        assertEquals(1, broker.getNodeSubscriptions(ROOT).size());

        broker.unsubscribe(s2);
        assertEquals(0, usedIds());
        assertTrue(broker.getNodeSubscriptions(ROOT).isEmpty());
        assertFalse(broker.subscriptions.containsKey(ROOT), "empty node is removed");

        // No node found: unsubscribe still frees the id
        TopicSubscription s3 = localSubscription("q3@router1");
        broker.subscribe(s3);
        broker.subscriptions.remove(ROOT);
        broker.unsubscribe(s3);
        assertEquals(0, usedIds());
    }
}
