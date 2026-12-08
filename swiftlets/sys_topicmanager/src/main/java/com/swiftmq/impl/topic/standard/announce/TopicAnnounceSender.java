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

package com.swiftmq.impl.topic.standard.announce;

import com.swiftmq.impl.topic.standard.TopicManagerContext;
import com.swiftmq.impl.topic.standard.TopicManagerImpl;
import com.swiftmq.impl.topic.standard.announce.po.*;
import com.swiftmq.jms.BytesMessageImpl;
import com.swiftmq.jms.MessageImpl;
import com.swiftmq.jms.QueueImpl;
import com.swiftmq.mgmt.Entity;
import com.swiftmq.mgmt.EntityWatchListener;
import com.swiftmq.mgmt.Property;
import com.swiftmq.swiftlet.SwiftletManager;
import com.swiftmq.swiftlet.queue.QueuePushTransaction;
import com.swiftmq.swiftlet.queue.QueueSender;
import com.swiftmq.swiftlet.routing.Route;
import com.swiftmq.swiftlet.routing.event.RoutingEvent;
import com.swiftmq.swiftlet.routing.event.RoutingListener;
import com.swiftmq.swiftlet.threadpool.EventLoop;
import com.swiftmq.tools.pipeline.POObject;
import com.swiftmq.tools.util.DataByteArrayOutputStream;
import com.swiftmq.tools.versioning.*;
import com.swiftmq.tools.versioning.event.VersionedListener;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class TopicAnnounceSender
        implements POAnnounceSenderVisitor, RoutingListener, EntityWatchListener {
    TopicManagerContext ctx = null;
    final AtomicBoolean closed = new AtomicBoolean(false);
    Map<String, RemoteTopicManager> rtmList = new HashMap<>();
    Map<String, AnnounceSubscription> announceSubs = new HashMap<>();
    DataByteArrayOutputStream dos = new DataByteArrayOutputStream();
    TopicInfoFactory factory = new TopicInfoFactory();
    TopicInfoConverter converter = new TopicInfoConverter();
    AnnounceFilters announceFilters = null;
    EventLoop eventLoop;

    public TopicAnnounceSender(TopicManagerContext ctx) {
        this.ctx = ctx;
        this.announceFilters = new AnnounceFilters(ctx);
        this.eventLoop = ctx.threadpoolSwiftlet.createEventLoop("sys$topicmanager.announce", list -> {
            for (Object event : list)
                ((POObject) event).accept(TopicAnnounceSender.this);
        });
        ctx.activeSubscriberList.addEntityWatchListener(this);
        ctx.announceSender = this;
    }

    // --> RoutingListener
    public void destinationAdded(RoutingEvent event) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/destinationAdded: " + event.getDestination());
        eventLoop.submit(new PODestinationAdded(ctx.routingSwiftlet.getRoute(event.getDestination())));
    }

    public void destinationActivated(RoutingEvent event) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/destinationActivated: " + event.getDestination());
        eventLoop.submit(new PODestinationActivated(event.getDestination()));
        eventLoop.submit(new POVersionNoteToSend(event.getDestination()));
    }

    public void destinationDeactivated(RoutingEvent event) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/destinationDeactivated: " + event.getDestination());
        eventLoop.submit(new PODestinationDeactivated(event.getDestination()));
    }

    public void destinationRemoved(RoutingEvent event) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/destinationRemoved: " + event.getDestination());
        eventLoop.submit(new PODestinationRemoved(event.getDestination()));
    }
    // <-- RoutingListener

    // --> EntityWatchListener
    public void entityAdded(Entity parent, Entity newEntity) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/entityAdded: " + newEntity);
        Property prop = newEntity.getProperty("topic");
        String[] tokenized = ctx.topicManager.tokenizeTopicName((String) prop.getValue());
        eventLoop.submit(new POSubscriptionAdded(tokenized[0]));
    }

    public void entityRemoved(Entity parent, Entity delEntity) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/entityRemoved: " + delEntity);
        Property prop = delEntity.getProperty("topic");
        String[] tokenized = ctx.topicManager.tokenizeTopicName((String) prop.getValue());
        eventLoop.submit(new POSubscriptionRemoved(tokenized[0]));
    }
    // <-- EntityWatchListener

    // --> Exposed Methods
    public void versionNoteReceived(VersionNotification vn) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/versionNoteReceived: " + vn);
        eventLoop.submit(new POVersionNoteReceived(vn));
    }

    public void destinationAdded(Route route) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/destinationAdded: " + route.getDestination());
        eventLoop.submit(new PODestinationAdded(route));
        if (route.isActive()) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/destinationAdded, activate: " + route.getDestination());
            eventLoop.submit(new PODestinationActivated(route.getDestination()));
            eventLoop.submit(new POVersionNoteToSend(route.getDestination()));
        }
    }

    public void routerRemoved(String routername) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/topicCreated: " + routername);
        eventLoop.submit(new PODestinationRemoved(routername));
    }

    public void topicCreated(String topicName) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/topicCreated: " + topicName);
        eventLoop.submit(new POTopicCreated(topicName));
    }

    public void topicRemoved(String topicName) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/topicRemoved: " + topicName);
        eventLoop.submit(new POTopicRemoved(topicName));
    }

    public void announceSubscriptions(TopicInfo remoteTI) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/announceSubscriptions: " + remoteTI);
        eventLoop.submit(new POAnnounceSubscriptions(remoteTI));
    }
    // <-- Exposed Methods


    private void send(String dest, QueueSender sender, VersionObject vo) throws Exception {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/send, dest: " + dest + ", vo: " + vo);
        dos.rewind();
        dos.writeInt(vo.getDumpId());
        vo.writeContent(dos);
        BytesMessageImpl msg = new BytesMessageImpl();
        msg.writeBytes(dos.getBuffer(), 0, dos.getCount());
        msg.setJMSPriority(MessageImpl.MAX_PRIORITY);
        msg.setJMSDestination(new QueueImpl(TopicManagerImpl.TOPIC_QUEUE + "@" + dest));
        QueuePushTransaction transaction = sender.createTransaction();
        transaction.putMessage(msg);
        transaction.commit();
    }

    /**
     * Returns the RemoteTopicManager of a destination, creating it if absent, and attaches a QueueSender
     * to the outbound queue of the route if it has none yet. This is the only place where announce senders
     * are created. A RemoteTopicManager may exist without sender if the version note of the remote router
     * arrived before the route was added, or after a connector toggle where only deactivate/activate run.
     *
     * @param destination remote router name
     * @param route       route to the destination or null if there is none (then the rtm stays without sender
     *                    and buffers until a later call finds the route)
     * @param po          pipeline object in process (for trace/log output)
     * @return the RemoteTopicManager or null if it turned invalid while processing its buffer and was removed
     */
    private RemoteTopicManager ensureRtm(String destination, Route route, POObject po) {
        RemoteTopicManager rtm = rtmList.get(destination);
        if (rtm == null) {
            rtm = new RemoteTopicManager(destination, null);
            rtmList.put(destination, rtm);
        }
        if (rtm.getSender() == null) {
            if (route == null) {
                if (ctx.traceSpace.enabled)
                    ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", no route to " + destination + ", RTM without sender");
                return rtm;
            }
            try {
                rtm.setSender(ctx.queueManager.createQueueSender(route.getOutboundQueueName(), null));
            } catch (Exception e) {
                if (ctx.traceSpace.enabled)
                    ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", Exception: " + e);
                ctx.logSwiftlet.logWarning(ctx.topicManager.getName(), this + "/" + po + ", unable to create announce sender for router '" + destination + "': " + e);
                return rtm;
            }
            rtm.processBuffer();
            if (!rtm.isValid()) {
                closeInvalid(destination, rtm, po);
                rtmList.remove(destination);
                return null;
            }
        }
        return rtm;
    }

    private Route getRoute(String destination) {
        return ctx.routingSwiftlet != null ? ctx.routingSwiftlet.getRoute(destination) : null;
    }

    /**
     * Closes an invalid RemoteTopicManager. The caller removes it from rtmList. It is recreated with a new
     * sender on the next activation of the route.
     */
    private void closeInvalid(String destination, RemoteTopicManager rtm, POObject po) {
        if (ctx.traceSpace.enabled)
            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", RTM object invalid, close!");
        ctx.logSwiftlet.logWarning(ctx.topicManager.getName(), this + "/" + po + ", announce to router '" + destination + "' failed, closing and removing its remote topic manager");
        rtm.close();
    }

    private Versioned toVersioned(VersionedDumpable vd) throws Exception {
        dos.rewind();
        dos.writeInt(vd.getDumpable().getDumpId());
        vd.getDumpable().writeContent(dos);
        return new Versioned(vd.getVersion(), dos.getBuffer(), dos.getCount());
    }

    // --> Visitor methods
    public void visit(POVersionNoteToSend po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        RemoteTopicManager rtm = ensureRtm(po.getDestination(), getRoute(po.getDestination()), po);
        if (rtm == null || rtm.getSender() == null) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", no sender, version note not sent");
            return;
        }
        try {
            VersionNotification vn = new VersionNotification(SwiftletManager.getInstance().getRouterName(), TopicInfoFactory.getSupportedVersions());
            send(po.getDestination(), rtm.getSender(), vn);
        } catch (Exception e) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", Exception: " + e);
            ctx.logSwiftlet.logWarning(ctx.topicManager.getName(), this + "/" + po + ", unable to send version note to router '" + po.getDestination() + "': " + e);
        }
    }

    public void visit(POVersionNoteReceived po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        String destination = po.getVersionNotification().getIdentifier();
        RemoteTopicManager rtm = ensureRtm(destination, getRoute(destination), po);
        if (rtm == null)
            return;
        rtm.setListener(po.getVersionNotification().getAcceptedVersions(), rtm);
        if (rtm.getSender() != null)
            rtm.processBuffer();
        if (!rtm.isValid()) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", RTM invalid after processBuffer, removing!");
            closeInvalid(destination, rtm, po);
            rtmList.remove(destination);
        }
    }

    public void visit(PODestinationAdded po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        if (po.getRoute() == null) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", no route, ignored");
            return;
        }
        ensureRtm(po.getRoute().getDestination(), po.getRoute(), po);
    }

    public void visit(PODestinationRemoved po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        RemoteTopicManager rtm = rtmList.remove(po.getDestination());
        if (rtm != null) {
            rtm.close();
        }
        ctx.topicManager.removeRemoteSubscriptions(po.getDestination());
    }

    public void visit(PODestinationActivated po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/ " + po);
        // Recovers an rtm without sender (connector toggle) or a missing one (removed as invalid before)
        RemoteTopicManager rtm = ensureRtm(po.getDestination(), getRoute(po.getDestination()), po);
        if (rtm == null)
            return;
        try {
            for (Iterator iter = announceSubs.entrySet().iterator(); iter.hasNext(); ) {
                AnnounceSubscription as = (AnnounceSubscription) ((Map.Entry) iter.next()).getValue();
                if (announceFilters.isAnnounceEnabled(po.getDestination(), as.topicName)) {
                    // Send create info
                    VersionedDumpable vd = TopicInfoFactory.createTopicInfo(po.getDestination(), SwiftletManager.getInstance().getRouterName(), as.topicName, ctx.topicManager.tokenizeTopicName(as.topicName), true);
                    rtm.process(toVersioned(vd));
                    // Evtl. send subscription info
                    if (as.cnt > 0) {
                        vd = TopicInfoFactory.createTopicInfo(po.getDestination(), SwiftletManager.getInstance().getRouterName(), as.topicName, ctx.topicManager.tokenizeTopicName(as.topicName), as.cnt);
                        rtm.process(vd);
                    }
                    if (!rtm.isValid()) {
                        closeInvalid(po.getDestination(), rtm, po);
                        rtmList.remove(po.getDestination());
                        return;
                    }
                }
            }
        } catch (Exception e) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", exception: " + e);
            if (!rtm.isValid()) {
                closeInvalid(po.getDestination(), rtm, po);
                rtmList.remove(po.getDestination());
            }
        }
    }

    public void visit(PODestinationDeactivated po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
    }

    public void visit(POTopicCreated po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        String[] tt = ctx.topicManager.tokenizeTopicName(po.getTopicName());
        AnnounceSubscription as = announceSubs.get(tt[0]);
        if (as == null) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", announce all (createInfo)");
            announceSubs.put(tt[0], new AnnounceSubscription(tt[0], 0));
            // AnnounceAll: CREATIONINFO!
            for (Iterator<Map.Entry<String, RemoteTopicManager>> iter = rtmList.entrySet().iterator(); iter.hasNext(); ) {
                Map.Entry<String, RemoteTopicManager> entry = iter.next();
                String dest = (String) entry.getKey();
                if (announceFilters.isAnnounceEnabled(dest, tt[0])) {
                    RemoteTopicManager rtm = entry.getValue();
                    VersionedDumpable vd = TopicInfoFactory.createTopicInfo(dest, SwiftletManager.getInstance().getRouterName(), tt[0], tt, true);
                    try {
                        rtm.process(vd);
                        if (!rtm.isValid()) {
                            closeInvalid(dest, rtm, po);
                            iter.remove();
                        }
                    } catch (Exception e) {
                        if (ctx.traceSpace.enabled)
                            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", exception: " + e);
                        if (!rtm.isValid()) {
                            closeInvalid(dest, rtm, po);
                            iter.remove();
                        }
                    }
                }
            }
        }
    }

    public void visit(POTopicRemoved po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        String[] tt = ctx.topicManager.tokenizeTopicName(po.getTopicName());
        AnnounceSubscription as = announceSubs.get(tt[0]);
        if (as != null) {
            as.cnt = Math.max(0, as.cnt - 1);
            if (as.cnt == 0) {
                // Announce all
                for (Iterator<Map.Entry<String, RemoteTopicManager>> iter = rtmList.entrySet().iterator(); iter.hasNext(); ) {
                    Map.Entry<String, RemoteTopicManager> entry = (Map.Entry) iter.next();
                    String dest = (String) entry.getKey();
                    if (announceFilters.isAnnounceEnabled(dest, as.topicName)) {
                        RemoteTopicManager rtm = entry.getValue();
                        VersionedDumpable vd = TopicInfoFactory.createTopicInfo(dest, SwiftletManager.getInstance().getRouterName(), tt[0], tt, as.cnt);
                        try {
                            rtm.process(vd);
                            if (!rtm.isValid()) {
                                closeInvalid(dest, rtm, po);
                                iter.remove();
                            }
                        } catch (Exception e) {
                            if (ctx.traceSpace.enabled)
                                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", exception: " + e);
                            if (!rtm.isValid()) {
                                closeInvalid(dest, rtm, po);
                                iter.remove();
                            }
                        }
                    }
                }
            }
        }
    }

    public void visit(POSubscriptionAdded po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        String[] tt = ctx.topicManager.tokenizeTopicName(po.getTopicName());
        AnnounceSubscription as = announceSubs.computeIfAbsent(tt[0], k -> new AnnounceSubscription(tt[0], 0));
        as.cnt++;
        if (as.cnt == 1) {
            // Announce all
            for (Iterator<Map.Entry<String, RemoteTopicManager>> iter = rtmList.entrySet().iterator(); iter.hasNext(); ) {
                Map.Entry<String, RemoteTopicManager> entry = iter.next();
                String dest = entry.getKey();
                if (announceFilters.isAnnounceEnabled(dest, as.topicName)) {
                    RemoteTopicManager rtm = (RemoteTopicManager) entry.getValue();
                    VersionedDumpable vd = TopicInfoFactory.createTopicInfo(dest, SwiftletManager.getInstance().getRouterName(), tt[0], tt, as.cnt);
                    try {
                        rtm.process(vd);
                        if (!rtm.isValid()) {
                            closeInvalid(dest, rtm, po);
                            iter.remove();
                        }
                    } catch (Exception e) {
                        if (ctx.traceSpace.enabled)
                            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", exception: " + e);
                        if (!rtm.isValid()) {
                            closeInvalid(dest, rtm, po);
                            iter.remove();
                        }
                    }
                }
            }
        }
    }

    public void visit(POSubscriptionRemoved po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        String[] tt = ctx.topicManager.tokenizeTopicName(po.getTopicName());
        AnnounceSubscription as = announceSubs.get(tt[0]);
        if (as != null) {
            as.cnt = Math.max(0, as.cnt - 1);
            if (as.cnt == 0) {
                // Announce all
                for (Iterator<Map.Entry<String, RemoteTopicManager>> iter = rtmList.entrySet().iterator(); iter.hasNext(); ) {
                    Map.Entry<String, RemoteTopicManager> entry = iter.next();
                    String dest = entry.getKey();
                    if (announceFilters.isAnnounceEnabled(dest, as.topicName)) {
                        RemoteTopicManager rtm = (RemoteTopicManager) entry.getValue();
                        VersionedDumpable vd = TopicInfoFactory.createTopicInfo(dest, SwiftletManager.getInstance().getRouterName(), tt[0], tt, as.cnt);
                        try {
                            rtm.process(vd);
                            if (!rtm.isValid()) {
                                closeInvalid(dest, rtm, po);
                                iter.remove();
                            }
                        } catch (Exception e) {
                            if (ctx.traceSpace.enabled)
                                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", exception: " + e);
                            if (!rtm.isValid()) {
                                closeInvalid(dest, rtm, po);
                                iter.remove();
                            }
                        }
                    }
                }
            }
        }
    }

    public void visit(POAnnounceSubscriptions po) {
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po);
        TopicInfo remoteTI = po.getTopicInfo();
        RemoteTopicManager rtm = rtmList.get(remoteTI.getRouterName());
        if (announceFilters.isAnnounceEnabled(remoteTI.getRouterName(), remoteTI.getTopicName())) {
            if (rtm != null) {
                AnnounceSubscription as = announceSubs.get(remoteTI.getTopicName());
                if (as != null && as.cnt > 0) {
                    VersionedDumpable vd = TopicInfoFactory.createTopicInfo(remoteTI.getRouterName(), SwiftletManager.getInstance().getRouterName(), as.topicName, ctx.topicManager.tokenizeTopicName(as.topicName), as.cnt);
                    try {
                        rtm.process(vd);
                        if (!rtm.isValid()) {
                            closeInvalid(remoteTI.getRouterName(), rtm, po);
                            rtmList.remove(remoteTI.getRouterName());
                        }
                    } catch (Exception e) {
                        if (ctx.traceSpace.enabled)
                            ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + ", exception: " + e);
                        if (!rtm.isValid()) {
                            closeInvalid(remoteTI.getRouterName(), rtm, po);
                            rtmList.remove(remoteTI.getRouterName());
                        }
                    }
                }
            } else if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/" + po + " no RTM object found!");
        }
    }
    // <-- Visitor methods

    public void close() {
        if (closed.getAndSet(true))
            return;
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/close...");
        eventLoop.close();
        ctx.activeSubscriberList.removeEntityWatchListener(this);
        for (Map.Entry<String, RemoteTopicManager> entry : rtmList.entrySet()) {
            RemoteTopicManager rtm = entry.getValue();
            rtm.close();
        }
        rtmList.clear();
        announceSubs.clear();
        if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/close...done");
    }

    public String toString() {
        return "TopicAnnounceSender";
    }

    private class RemoteTopicManager extends VersionedProcessor
            implements VersionedListener {
        String destination = null;
        QueueSender sender = null;
        final AtomicBoolean valid = new AtomicBoolean(true);

        public RemoteTopicManager(String destination, QueueSender sender) {
            super(null, null, converter, factory, true);
            this.destination = destination;
            this.sender = sender;
            if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/created");
        }

        public QueueSender getSender() {
            return sender;
        }

        public void setSender(QueueSender sender) {
            this.sender = sender;
        }

        protected boolean isReady() {
            return sender != null;
        }

        public boolean isValid() {
            return valid.get();
        }

        public void onAccept(VersionedDumpable vd) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/onAccept, vd=" + vd);
            try {
                send(destination, sender, toVersioned(vd));
            } catch (Exception e) {
                if (ctx.traceSpace.enabled)
                    ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/onAccept, vd=" + vd + ", exception=" + e);
                valid.set(false);
            }
        }

        public void onException(Exception e) {
            if (ctx.traceSpace.enabled)
                ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/onException, exception=" + e);
            ctx.logSwiftlet.logError(ctx.topicManager.getName(), this + "/onException, exception=" + e);
        }

        public void close() {
            if (ctx.traceSpace.enabled) ctx.traceSpace.trace(ctx.topicManager.getName(), this + "/close");
            valid.set(false);
            if (sender == null)
                return;
            try {
                sender.close();
            } catch (Exception ignored) {
            }
        }

        public String toString() {
            return TopicAnnounceSender.this + "/[RemoteTopicManager, destination=" + destination + ", valid=" + valid + "]";
        }
    }

    private static class AnnounceSubscription {
        String topicName = null;
        int cnt = 0;

        public AnnounceSubscription(String topicName, int cnt) {
            this.topicName = topicName;
            this.cnt = cnt;
        }
    }

}
