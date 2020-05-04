/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DNPBaseActivityProcessor;

import java.util.Optional;

public class TLActivityHandlersRepo extends TLMessageHandlersRepo {

    private static class TLActivityHandlersRepoHelper {
        private static final TLActivityHandlersRepo INSTANCE = new TLActivityHandlersRepo();
    }

    public static TLActivityHandlersRepo getInstance() {
        return TLActivityHandlersRepoHelper.INSTANCE;
    }

    public void addActivityHandler(DNPBaseActivityProcessor activityHandlerProcessor) {
        super.addMessageHandler(activityHandlerProcessor);
    }

    public Optional<DNPBaseActivityProcessor> getActivityHandler(String activityHandlerFQN) {
        return super.getMessageHandler(activityHandlerFQN)
                .map(messageProcessor -> (DNPBaseActivityProcessor)messageProcessor);
    }
}
