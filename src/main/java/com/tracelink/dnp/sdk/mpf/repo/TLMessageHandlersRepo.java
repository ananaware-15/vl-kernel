/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The abstract class for singleton message handlers map
 * @author: Andy Nie
 * Created on 2020-05-04
 */
public abstract class TLMessageHandlersRepo {

    private Map<String, TLMessageProcessor> delegate;

    public TLMessageHandlersRepo() {
        delegate = new ConcurrentHashMap<>();
    }

    public void addMessageHandler(TLMessageProcessor messageProcessor) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        delegate.put(messageProcessor.getFQN(), messageProcessor);
    }

    public void removeMessageHandler(TLMessageProcessor messageProcessor) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        delegate.remove(messageProcessor.getFQN());
    }

    public Optional<TLMessageProcessor> getMessageHandler(String messageHandlerFQN) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        if (StringUtils.isEmpty(messageHandlerFQN)) {
            throw new IllegalArgumentException("messageHandlerFQN is empty!");
        }
        return Optional.ofNullable(delegate.get(messageHandlerFQN));
    }

    public int getSize() {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        return delegate.size();
    }
}
