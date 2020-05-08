/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;

import java.util.Optional;

public class TLNotificationHandlersRepo extends TLMessageHandlersRepo {

    private TLNotificationHandlersRepo() {
    }

    private static class TLNotificationHandlersRepoHelper {
        private static final TLNotificationHandlersRepo INSTANCE = new TLNotificationHandlersRepo();
    }

    public static TLNotificationHandlersRepo getInstance() {
        return TLNotificationHandlersRepoHelper.INSTANCE;
    }

    public void addNotificationHandler(DnpBaseNotificationProcessor notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
    }

    public void removeNotificationHandler(DnpBaseNotificationProcessor notificationProcessor) {
        super.removeMessageHandler(notificationProcessor);
    }

    public Optional<DnpBaseNotificationProcessor> getNotificationHandler(String notificationHandlerFQN) {
        return super.getMessageHandler(notificationHandlerFQN)
                .map(messageProcessor -> (DnpBaseNotificationProcessor)messageProcessor);
    }
}
