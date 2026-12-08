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
}
