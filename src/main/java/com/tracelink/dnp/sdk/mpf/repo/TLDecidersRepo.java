/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DNPBaseDeciderProcessor;

import java.util.Optional;

/**
 * The repo for deciders
 * @author: Andy Nie
 * Created on 2020-05-04
 */
public class TLDecidersRepo extends TLMessageHandlersRepo {

    private static class TLDecidersRepoHelper {
        private static final TLDecidersRepo INSTANCE = new TLDecidersRepo();
    }

    public static TLDecidersRepo getInstance() {
        return TLDecidersRepoHelper.INSTANCE;
    }

    public void addDecider(DNPBaseDeciderProcessor deciderProcessor) {
        super.addMessageHandler(deciderProcessor);
    }

    public Optional<DNPBaseDeciderProcessor> getDecider(String deciderFQN) {
        return super.getMessageHandler(deciderFQN)
                .map(messageProcessor -> (DNPBaseDeciderProcessor)messageProcessor);
    }
}
