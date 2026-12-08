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

package com.swiftmq.impl.topic.standard.announce;

import com.swiftmq.impl.topic.standard.TopicManagerContext;
import com.swiftmq.impl.topic.standard.TopicManagerImpl;
import com.swiftmq.impl.topic.standard.announce.po.POSubscriptionAdded;
import com.swiftmq.jms.BytesMessageImpl;
import com.swiftmq.jms.MessageImpl;
import com.swiftmq.mgmt.Entity;
import com.swiftmq.mgmt.EntityList;
import com.swiftmq.mgmt.Property;
import com.swiftmq.swiftlet.SwiftletManager;
import com.swiftmq.swiftlet.log.LogSwiftlet;
import com.swiftmq.swiftlet.queue.QueueException;
import com.swiftmq.swiftlet.queue.QueueManager;
import com.swiftmq.swiftlet.queue.QueuePushTransaction;
import com.swiftmq.swiftlet.queue.QueueSender;
import com.swiftmq.swiftlet.routing.Route;
import com.swiftmq.swiftlet.routing.RoutingSwiftlet;
import com.swiftmq.swiftlet.routing.event.RoutingEvent;
import com.swiftmq.swiftlet.threadpool.EventLoop;
import com.swiftmq.swiftlet.threadpool.EventProcessor;
import com.swiftmq.swiftlet.threadpool.ThreadpoolSwiftlet;
import com.swiftmq.swiftlet.trace.TraceSpace;
import com.swiftmq.tools.util.DataByteArrayInputStream;
import com.swiftmq.tools.versioning.VersionNotification;
import com.swiftmq.tools.versioning.Versioned;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * SWIF-376: an rtm without sender (version note received before the route was added, connector toggle,
 * rtm dropped as invalid) must get its sender on activation and announce, instead of failing with a NPE
 * and buffering forever.
 */
class TopicAnnounceSenderTest {
    static final String LOCAL_ROUTER = "router1";
    static final String REMOTE_ROUTER = "router2";
    static final String OUTBOUND_QUEUE = "rt$" + REMOTE_ROUTER;

    static AtomicReference<String> routerNameRef;
    static String savedRouterName;

    TopicManagerContext ctx;
    TopicAnnounceSender announceSender;
    Route route;
    List<QueueSender> senders;
    List<MessageImpl> sent;
    boolean failNextTransaction;

    /**
     * Topic infos and version notes carry the local router name from the SwiftletManager singleton.
     */
    @BeforeAll
    @SuppressWarnings("unchecked")
    static void setRouterName() throws Exception {
        Field field = SwiftletManager.class.getDeclaredField("routerName");
        field.setAccessible(true);
        routerNameRef = (AtomicReference<String>) field.get(SwiftletManager.getInstance());
        savedRouterName = routerNameRef.get();
        routerNameRef.set(LOCAL_ROUTER);
    }

    @AfterAll
    static void restoreRouterName() {
        routerNameRef.set(savedRouterName);
    }

    @BeforeEach
    void createSender() throws Exception {
        senders = new ArrayList<>();
        sent = new ArrayList<>();
        ctx = new TopicManagerContext();
        // Enabled so that every trace string is built as in production
        ctx.traceSpace = new TraceSpace("test", true) {
            public void trace(String subEntity, String message) {
            }

            protected void closeSpaceResources() {
            }
        };
        ctx.topicManager = mock(TopicManagerImpl.class);
        TopicManagerImpl tokenizer = new TopicManagerImpl();
        when(ctx.topicManager.tokenizeTopicName(anyString())).thenAnswer(inv -> tokenizer.tokenizeTopicName(inv.<String>getArgument(0)));
        ctx.logSwiftlet = mock(LogSwiftlet.class);
        ctx.activeSubscriberList = mock(EntityList.class);

        // Synchronous event loop: submitted POs are visited in order on the calling thread
        ctx.threadpoolSwiftlet = mock(ThreadpoolSwiftlet.class);
        when(ctx.threadpoolSwiftlet.createEventLoop(anyString(), any())).thenAnswer(inv -> {
            EventProcessor processor = inv.getArgument(1);
            return new EventLoop() {
                public void submit(Object event) {
                    processor.process(List.of(event));
                }

                public void close() {
                }
            };
        });

        ctx.queueManager = mock(QueueManager.class);
        when(ctx.queueManager.createQueueSender(anyString(), isNull())).thenAnswer(inv -> newSender());

        route = mock(Route.class);
        when(route.getDestination()).thenReturn(REMOTE_ROUTER);
        when(route.getOutboundQueueName()).thenReturn(OUTBOUND_QUEUE);
        when(route.isActive()).thenReturn(true);
        ctx.routingSwiftlet = mock(RoutingSwiftlet.class);
        when(ctx.routingSwiftlet.getRoute(REMOTE_ROUTER)).thenReturn(route);

        announceSender = new TopicAnnounceSender(ctx);
        assertSame(announceSender, ctx.announceSender);
    }

    private QueueSender newSender() throws Exception {
        QueueSender sender = mock(QueueSender.class);
        when(sender.createTransaction()).thenAnswer(inv -> {
            if (failNextTransaction) {
                failNextTransaction = false;
                throw new QueueException("outbound queue gone");
            }
            QueuePushTransaction tx = mock(QueuePushTransaction.class);
            doAnswer(put -> sent.add(put.getArgument(0))).when(tx).putMessage(any());
            return tx;
        });
        senders.add(sender);
        return sender;
    }

    private void subscribe(String topic) {
        announceSender.visit(new POSubscriptionAdded(topic));
    }

    private RoutingEvent event() {
        return new RoutingEvent(ctx.routingSwiftlet, REMOTE_ROUTER);
    }

    private void remoteVersionNote() {
        announceSender.versionNoteReceived(new VersionNotification(REMOTE_ROUTER, TopicInfoFactory.getSupportedVersions()));
    }

    private int createSenderCalls() throws Exception {
        return mockingDetails(ctx.queueManager).getInvocations().stream()
                .filter(i -> i.getMethod().getName().equals("createQueueSender")).toList().size();
    }

    /**
     * Decodes what TopicAnnounceSender.send put: a VersionNotification or a Versioned TopicInfo.
     */
    private Object decode(MessageImpl msg) throws Exception {
        BytesMessageImpl bm = (BytesMessageImpl) msg;
        assertEquals(TopicManagerImpl.TOPIC_QUEUE + "@" + REMOTE_ROUTER, bm.getJMSDestination().toString());
        bm.reset();
        byte[] b = new byte[(int) bm.getBodyLength()];
        bm.readBytes(b);
        DataByteArrayInputStream dis = new DataByteArrayInputStream(b);
        int dumpId = dis.readInt();
        if (dumpId == new VersionNotification().getDumpId()) {
            VersionNotification vn = new VersionNotification();
            vn.readContent(dis);
            return vn;
        }
        Versioned versioned = new Versioned();
        versioned.readContent(dis);
        return new TopicInfoFactory().createDumpable(versioned);
    }

    private List<Object> decodeSent() throws Exception {
        List<Object> list = new ArrayList<>();
        for (MessageImpl msg : sent)
            list.add(decode(msg));
        return list;
    }

    private long versionNotes(List<Object> decoded) {
        return decoded.stream().filter(o -> o instanceof VersionNotification vn && LOCAL_ROUTER.equals(vn.getIdentifier())).count();
    }

    private boolean hasCreateInfo(List<Object> decoded, String topic) {
        return decoded.stream().anyMatch(o -> o instanceof TopicInfo ti && ti.isCreationInfo() && topic.equals(ti.getTopicName()));
    }

    private boolean hasSubscriptionInfo(List<Object> decoded, String topic, int cnt) {
        return decoded.stream().anyMatch(o -> o instanceof TopicInfo ti && !ti.isCreationInfo() && topic.equals(ti.getTopicName()) && ti.getNumberSubscriptions() == cnt);
    }

    private void assertAnnounced(List<Object> decoded, String topic) {
        assertTrue(hasCreateInfo(decoded, topic), "create info for " + topic + " in " + decoded);
        assertTrue(hasSubscriptionInfo(decoded, topic, 1), "subscription info for " + topic + " in " + decoded);
    }

    // (a) version note of the remote router arrives before the route is added
    @Test
    void versionNoteBeforeDestinationAddedCreatesSenderAndAnnounces() throws Exception {
        subscribe("t1");
        remoteVersionNote();
        assertEquals(1, createSenderCalls());
        verify(ctx.queueManager).createQueueSender(OUTBOUND_QUEUE, null);

        announceSender.destinationAdded(route); // Added, Activated, VersionNoteToSend
        assertEquals(1, createSenderCalls(), "no second sender for the same destination");

        List<Object> decoded = decodeSent();
        assertEquals(3, decoded.size(), decoded.toString());
        assertEquals(1, versionNotes(decoded));
        assertAnnounced(decoded, "t1");
        verify(ctx.logSwiftlet, never()).logWarning(anyString(), anyString());
    }

    // (b) connector toggle: only Deactivated/Activated run for an rtm that has no sender
    @Test
    void connectorToggleAttachesSenderToRtmWithoutSender() throws Exception {
        subscribe("t1");
        // Version note while the route is unknown leaves an rtm without sender (the customer's state)
        when(ctx.routingSwiftlet.getRoute(REMOTE_ROUTER)).thenReturn(null);
        remoteVersionNote();
        assertEquals(0, createSenderCalls());

        when(ctx.routingSwiftlet.getRoute(REMOTE_ROUTER)).thenReturn(route);
        announceSender.destinationDeactivated(event());
        announceSender.destinationActivated(event());
        assertEquals(1, createSenderCalls());

        List<Object> decoded = decodeSent();
        assertEquals(1, versionNotes(decoded), decoded.toString());
        assertAnnounced(decoded, "t1");

        // A further toggle reuses the sender
        announceSender.destinationDeactivated(event());
        announceSender.destinationActivated(event());
        assertEquals(1, createSenderCalls());
        assertEquals(2, versionNotes(decodeSent()));
    }

    // (c) rtm dropped as invalid, then the route is activated again
    @Test
    void activationRecreatesRtmRemovedAsInvalid() throws Exception {
        subscribe("t1");
        announceSender.destinationAdded(route);
        assertEquals(1, versionNotes(decodeSent()));

        // Flushing the buffered topic infos fails -> rtm invalid, closed and removed
        failNextTransaction = true;
        remoteVersionNote();
        verify(senders.get(0)).close();
        verify(ctx.logSwiftlet, atLeastOnce()).logWarning(any(), contains("'" + REMOTE_ROUTER + "'"));
        sent.clear();

        announceSender.destinationDeactivated(event());
        announceSender.destinationActivated(event());
        assertEquals(2, createSenderCalls(), "new sender for the recreated rtm");
        assertEquals(1, versionNotes(decodeSent()));

        // The remote router answers the handshake -> buffered announcements are sent
        remoteVersionNote();
        List<Object> decoded = decodeSent();
        assertEquals(3, decoded.size(), decoded.toString());
        assertAnnounced(decoded, "t1");
        verify(senders.get(1), never()).close();
    }

    // (d) route already gone when the activation is processed
    @Test
    void activationWithoutRouteSendsNothing() throws Exception {
        subscribe("t1");
        when(ctx.routingSwiftlet.getRoute(REMOTE_ROUTER)).thenReturn(null);
        assertDoesNotThrow(() -> announceSender.destinationActivated(event()));
        assertEquals(0, createSenderCalls());
        assertTrue(sent.isEmpty());

        // Closing an rtm without sender is fine
        assertDoesNotThrow(() -> announceSender.routerRemoved(REMOTE_ROUTER));
        verify(ctx.topicManager).removeRemoteSubscriptions(REMOTE_ROUTER);
    }

    // (e) regression: normal Added -> Activated -> handshake, announce filter still applied
    @Test
    void normalHandshakeAnnouncesAndRespectsFilter() throws Exception {
        ctx.announceFilterList = excludeFilter(REMOTE_ROUTER, "blocked");
        subscribe("t1");
        subscribe("blocked");

        announceSender.destinationAdded(route);
        assertEquals(1, createSenderCalls());
        List<Object> decoded = decodeSent();
        assertEquals(1, decoded.size(), "only the version note before the handshake: " + decoded);
        assertEquals(1, versionNotes(decoded));

        remoteVersionNote();
        assertEquals(1, createSenderCalls());
        decoded = decodeSent();
        assertEquals(3, decoded.size(), decoded.toString());
        assertAnnounced(decoded, "t1");
        assertFalse(decoded.stream().anyMatch(o -> o instanceof TopicInfo ti && ti.getTopicName().equals("blocked")));

        // Later subscriptions go straight out via the same sender
        subscribe("t2");
        assertTrue(hasSubscriptionInfo(decodeSent(), "t2", 1));
        assertEquals(1, createSenderCalls());
        verify(ctx.logSwiftlet, never()).logWarning(anyString(), anyString());
    }

    // createQueueSender failure is logged as warning, a later activation retries
    @Test
    void senderCreationFailureIsRetriedOnActivation() throws Exception {
        subscribe("t1");
        doThrow(new QueueException("no queue")).when(ctx.queueManager).createQueueSender(anyString(), isNull());
        announceSender.destinationAdded(route);
        verify(ctx.logSwiftlet, atLeastOnce()).logWarning(any(), contains("'" + REMOTE_ROUTER + "'"));
        assertTrue(sent.isEmpty());

        doAnswer(inv -> newSender()).when(ctx.queueManager).createQueueSender(anyString(), isNull());
        announceSender.destinationActivated(event());
        remoteVersionNote();
        List<Object> decoded = decodeSent();
        assertEquals(1, versionNotes(decoded));
        assertAnnounced(decoded, "t1");
        assertEquals(1, senders.size());
    }

    private static EntityList excludeFilter(String routerName, String topic) {
        Entity topicEntity = mock(Entity.class);
        when(topicEntity.getName()).thenReturn(topic);
        EntityList topicFilters = mock(EntityList.class);
        when(topicFilters.getEntityNames()).thenReturn(new String[]{topic});
        when(topicFilters.getEntity(topic)).thenReturn(topicEntity);

        Entity routerFilter = mock(Entity.class);
        Property routerProp = mock(Property.class);
        when(routerProp.getValue()).thenReturn(routerName);
        Property typeProp = mock(Property.class);
        when(typeProp.getValue()).thenReturn("exclude");
        when(routerFilter.getProperty("routername")).thenReturn(routerProp);
        when(routerFilter.getProperty("filter-type")).thenReturn(typeProp);
        when(routerFilter.getEntity("topic-filters")).thenReturn(topicFilters);

        EntityList filters = mock(EntityList.class);
        when(filters.getEntityNames()).thenReturn(new String[]{"f1"});
        when(filters.getEntity("f1")).thenReturn(routerFilter);
        return filters;
    }
}
