/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DNPBaseNotificationProcessor;

import java.util.Optional;

public class TLNotificationHandlersRepo extends TLMessageHandlersRepo {

    private static class TLNotificationHandlersRepoHelper {
        private static final TLNotificationHandlersRepo INSTANCE = new TLNotificationHandlersRepo();
    }

    public static TLNotificationHandlersRepo getInstance() {
        return TLNotificationHandlersRepoHelper.INSTANCE;
    }

    public void addNotificationHandler(DNPBaseNotificationProcessor notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
    }

    public Optional<DNPBaseNotificationProcessor> getNotificationHandler(String notificationHandlerFQN) {
        return super.getMessageHandler(notificationHandlerFQN)
                .map(messageProcessor -> (DNPBaseNotificationProcessor)messageProcessor);
    }
}
