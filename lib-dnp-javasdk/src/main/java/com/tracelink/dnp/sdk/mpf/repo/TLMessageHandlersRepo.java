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

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The parent class for singleton message handlers map
 */
public abstract class TLMessageHandlersRepo {
    protected final Map<String, TLMessageProcessor> delegate;
    protected final Map<String, Set<String>> messageServices = new ConcurrentHashMap<>();

    public TLMessageHandlersRepo() {
        delegate = new ConcurrentHashMap<>();
    }

    /**
     * Add a message handler
     *
     * @param messageProcessor -   message processor
     */
    protected synchronized void addMessageHandler(TLMessageProcessor messageProcessor) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        delegate.put(messageProcessor.getFQN(), messageProcessor);
    }

    /**
     * Remove a message handler
     *
     * @param messageProcessor -   message processor
     */
    protected synchronized void removeMessageHandler(TLMessageProcessor messageProcessor) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        delegate.remove(messageProcessor.getFQN());
    }

    /**
     * Get a message handler
     *
     * @param messageHandlerFQN -   message processor FQN
     * @return Optional of TLMessageProcessor
     */
    public Optional<TLMessageProcessor> getMessageHandler(String messageHandlerFQN) {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        if (StringUtils.isEmpty(messageHandlerFQN)) {
            throw new IllegalArgumentException("messageHandlerFQN is empty!");
        }
        return Optional.ofNullable(delegate.get(messageHandlerFQN));
    }

    /**
     * Get the size of the repo to indicate how many message handlers
     *
     * @return size
     */
    public int getSize() {
        if (delegate == null) {
            throw new IllegalStateException("delegate map is null!");
        }
        return delegate.size();
    }

    protected synchronized void addMessageService(String messageService, String messageType) {
        if (StringUtils.isEmpty(messageService) || StringUtils.isEmpty(messageType)) {
            String errMsg =
                    String.format("messageService: %s or messageType: %s is empty.", messageService, messageType);
            throw new IllegalArgumentException(errMsg);
        }
        messageServices.putIfAbsent(messageService, ConcurrentHashMap.newKeySet());
        messageServices.get(messageService).add(messageType);
    }

    /**
     * Check if the given message service exist in the messageHandlerRepo
     *
     * @param messageService - message service name
     * @return return true if exist otherwise return false
     */
    public boolean doesMessageServiceExist(String messageService) {
        if (StringUtils.isEmpty(messageService)) {
            throw new IllegalArgumentException("messageService is empty.");
        } else {
            return messageServices.containsKey(messageService);
        }
    }

    /**
     * Get all message services
     *
     * @return message service set
     */
    public Set<String> getAllMessageServices() {
        return new HashSet<>(messageServices.keySet());
    }
}
