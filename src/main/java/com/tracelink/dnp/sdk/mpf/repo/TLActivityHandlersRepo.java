/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;

import java.util.Optional;

public class TLActivityHandlersRepo extends TLMessageHandlersRepo {

    private TLActivityHandlersRepo(){}

    private static class TLActivityHandlersRepoHelper {
        private static final TLActivityHandlersRepo INSTANCE = new TLActivityHandlersRepo();
    }

    public static TLActivityHandlersRepo getInstance() {
        return TLActivityHandlersRepoHelper.INSTANCE;
    }

    public void addActivityHandler(DnpBaseActivityProcessor activityHandlerProcessor) {
        super.addMessageHandler(activityHandlerProcessor);
    }

    public void removeActivityHandler(DnpBaseActivityProcessor activityHandlerProcessor) {
        super.removeMessageHandler(activityHandlerProcessor);
    }

    public Optional<DnpBaseActivityProcessor> getActivityHandler(String activityHandlerFQN) {
        return super.getMessageHandler(activityHandlerFQN)
                .map(messageProcessor -> (DnpBaseActivityProcessor)messageProcessor);
    }
}
