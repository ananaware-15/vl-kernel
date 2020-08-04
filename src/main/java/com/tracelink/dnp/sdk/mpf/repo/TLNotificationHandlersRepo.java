/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The singleton class to store all the notification message handler processor
 *
 */
public class TLNotificationHandlersRepo extends TLMessageHandlersRepo {

    private TLNotificationHandlersRepo() {
    }

    private final Set<String> notificationMessageServices = ConcurrentHashMap.newKeySet();

    private static class TLNotificationHandlersRepoHelper {
        private static final TLNotificationHandlersRepo INSTANCE = new TLNotificationHandlersRepo();
    }

    public static TLNotificationHandlersRepo getInstance() {
        return TLNotificationHandlersRepoHelper.INSTANCE;
    }

    /**
     * Add a notification message processor
     * @param notificationProcessor     - notification message processor
     */
    public void addNotificationHandler(DnpBaseNotificationProcessor notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
    }

    /**
     * Remove a notification message processor
     * @param notificationProcessor     - notification message processor
     */
    public void removeNotificationHandler(DnpBaseNotificationProcessor notificationProcessor) {
        super.removeMessageHandler(notificationProcessor);
    }

    /**
     * Get a notification message processor based on its FQN
     * @param notificationHandlerFQN    - notification message handler FQN
     * @return  Optional of DnpBaseNotificationProcessor
     */
    public Optional<DnpBaseNotificationProcessor> getNotificationHandler(String notificationHandlerFQN) {
        return super.getMessageHandler(notificationHandlerFQN)
                .map(messageProcessor -> (DnpBaseNotificationProcessor)messageProcessor);
    }

    public Set<String> getNotificationMessageServices() {
        return notificationMessageServices;
    }

    /**
     * The method to add a notification message service
     * @param messageService    - message service FQN
     */
    public void addNotificationMessageService(String messageService) {
        if (StringUtils.isEmpty(messageService)) {
            throw new IllegalArgumentException("messageService is empty!");
        }
        notificationMessageServices.add(messageService);
    }
}
