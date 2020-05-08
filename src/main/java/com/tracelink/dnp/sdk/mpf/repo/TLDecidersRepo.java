/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;

import java.util.Optional;

/**
 * The repo for deciders
 * @author: Andy Nie
 * Created on 2020-05-04
 */
public class TLDecidersRepo extends TLMessageHandlersRepo {

    private TLDecidersRepo() {}

    private static class TLDecidersRepoHelper {
        private static final TLDecidersRepo INSTANCE = new TLDecidersRepo();
    }

    public static TLDecidersRepo getInstance() {
        return TLDecidersRepoHelper.INSTANCE;
    }

    public void addDecider(DnpBaseDeciderProcessor deciderProcessor) {
        super.addMessageHandler(deciderProcessor);
    }

    public void removeDecider(DnpBaseDeciderProcessor deciderProcessor) {
        super.removeMessageHandler(deciderProcessor);
    }

    public Optional<DnpBaseDeciderProcessor> getDecider(String deciderFQN) {
        return super.getMessageHandler(deciderFQN)
                .map(messageProcessor -> (DnpBaseDeciderProcessor)messageProcessor);
    }
}
