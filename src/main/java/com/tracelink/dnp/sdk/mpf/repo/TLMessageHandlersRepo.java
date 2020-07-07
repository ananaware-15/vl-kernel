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
 *
 * The parent class for singleton message handlers map
 *
 */
public class TLMessageHandlersRepo {

    private Map<String, TLMessageProcessor> delegate;

    public TLMessageHandlersRepo() {
        delegate = new ConcurrentHashMap<>();
    }

    /**
     * Add a message handler
     * @param messageProcessor  -   message processor
     */
    protected void addMessageHandler(TLMessageProcessor messageProcessor) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        delegate.put(messageProcessor.getFQN(), messageProcessor);
    }

    /**
     * Remove a message handler
     * @param messageProcessor  -   message processor
     */
    protected void removeMessageHandler(TLMessageProcessor messageProcessor) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        delegate.remove(messageProcessor.getFQN());
    }

    /**
     * Get a message handler
     * @param messageHandlerFQN -   message processor FQN
     * @return  Optional of TLMessageProcessor
     */
    public Optional<TLMessageProcessor> getMessageHandler(String messageHandlerFQN) {
        System.out.println("getMessageHandler: " + messageHandlerFQN + " delegate: " + delegate);
        if (delegate == null) {
            System.out.println("delegate == null: " + delegate);
            throw new IllegalStateException("delegate map is null!");
        }
        if (StringUtils.isEmpty(messageHandlerFQN)) {
            System.out.println("StringUtils.isEmpty(messageHandlerFQN) : " + delegate);
            throw new IllegalArgumentException("messageHandlerFQN is empty!");
        }
        return Optional.ofNullable(delegate.get(messageHandlerFQN));
    }

    /**
     * Get the size of the repo to indicate how many message handlers
     * @return  size
     */
    public int getSize() {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        return delegate.size();
    }
}
