/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.v2.handlers.TLActivityMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.TLDeciderMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.TLNotificationMessageHandlerV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.function.Function;

import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static java.util.Objects.isNull;

/**
 * The builder class to create different types of message handler processors for v2.
 */
public class DnpMessageProcessorV2Builder {
    private Vertx vertx;
    private JsonObject config;
    private String licensePlate;
    private TLDeciderMessageHandlerV2 deciderMessageHandler;
    private TLDeciderMessageHandlerRxV2 deciderMessageHandlerRx;
    private TLActivityMessageHandlerV2 activityMessageHandler;
    private TLActivityMessageHandlerRxV2 activityMessageHandlerRx;
    private TLNotificationMessageHandlerV2 notificationMessageHandler;
    private TLNotificationMessageHandlerRxV2 notificationMessageHandlerRx;
    private MessageHandlerType messageHandlerType;
    private ModuleContext moduleContext;
    private MessageHandler jsMessageHandlerInfo;
    private Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;

    /**
     * Pass Vertx to message processor
     *
     * @param vertx - Vertx
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    /**
     * Pass Module context to message processor
     *
     * @param moduleContext - module context
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    /**
     * Pass module config to message processor
     *
     * @param config - module config
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withModuleConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    /**
     * Pass licensePlate to message processor
     *
     * @param licensePlate - license plate
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Pass TLDeciderMessageHandler to non-reactive decider processor
     *
     * @param deciderMessageHandler - non-reactive decider message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLDeciderMessageHandlerV2 deciderMessageHandler) {
        preflightCheckMessageHandlerNotAssigned();
        this.deciderMessageHandler = deciderMessageHandler;
        messageHandlerType = MessageHandlerType.DECIDER;
        return this;
    }

    /**
     * Pass TLDeciderMessageHandlerRx to reactive decider processor
     *
     * @param deciderMessageHandlerRx - reactive decider message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLDeciderMessageHandlerRxV2 deciderMessageHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        this.deciderMessageHandlerRx = deciderMessageHandlerRx;
        messageHandlerType = MessageHandlerType.DECIDER_RX;
        return this;
    }

    /**
     * Pass TLActivityMessageHandler to non-reactive activity processor
     *
     * @param activityMessageHandler - non-reactive activity message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLActivityMessageHandlerV2 activityMessageHandler) {
        preflightCheckMessageHandlerNotAssigned();
        this.activityMessageHandler = activityMessageHandler;
        messageHandlerType = MessageHandlerType.ACTIVITY;
        return this;
    }

    /**
     * Pass TLActivityMessageHandlerRx to reactive activity processor
     *
     * @param activityMessageHandlerRx - reactive activity message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLActivityMessageHandlerRxV2 activityMessageHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        this.activityMessageHandlerRx = activityMessageHandlerRx;
        messageHandlerType = MessageHandlerType.ACTIVITY_RX;
        return this;
    }

    /**
     * Pass TLNotificationMessageHandler to non-reactive notification processor
     *
     * @param notificationMessageHandler - non-reactive notification message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(TLNotificationMessageHandlerV2 notificationMessageHandler) {
        preflightCheckMessageHandlerNotAssigned();
        this.notificationMessageHandler = notificationMessageHandler;
        messageHandlerType = MessageHandlerType.NOTIFICATION;
        return this;
    }

    /**
     * Pass TLNotificationMessageHandlerRx to reactive notification processor
     *
     * @param notificationMessageHandlerRx - reactive notification message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(
            TLNotificationMessageHandlerRxV2 notificationMessageHandlerRx) {
        preflightCheckMessageHandlerNotAssigned();
        this.notificationMessageHandlerRx = notificationMessageHandlerRx;
        messageHandlerType = MessageHandlerType.NOTIFICATION_RX;
        return this;
    }

    /**
     * The method to check which type of message handler that scanned,
     * use the type of the message handler to create corresponding message handler processor
     *
     * @param messageHandler - message handler class
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withMessageHandler(Object messageHandler) {
        if (messageHandler instanceof TLDeciderMessageHandlerV2) {
            return withMessageHandler((TLDeciderMessageHandlerV2) messageHandler);
        } else if (messageHandler instanceof TLDeciderMessageHandlerRxV2) {
            return withMessageHandler((TLDeciderMessageHandlerRxV2) messageHandler);
        } else if (messageHandler instanceof TLActivityMessageHandlerV2) {
            return withMessageHandler((TLActivityMessageHandlerV2) messageHandler);
        } else if (messageHandler instanceof TLActivityMessageHandlerRxV2) {
            return withMessageHandler((TLActivityMessageHandlerRxV2) messageHandler);
        } else if (messageHandler instanceof TLNotificationMessageHandlerV2) {
            return withMessageHandler((TLNotificationMessageHandlerV2) messageHandler);
        } else if (messageHandler instanceof TLNotificationMessageHandlerRxV2) {
            return withMessageHandler((TLNotificationMessageHandlerRxV2) messageHandler);
        } else {
            throw new IllegalArgumentException("Invalid message handler type.");
        }
    }

    /**
     * Pass jsMessageHandlerInfo to js message processor
     *
     * @param jsMessageHandlerInfo - jsMessageHandlerInfo that will be used by the message handler.
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withJsHandlerInfo(MessageHandler jsMessageHandlerInfo) {
        this.jsMessageHandlerInfo = jsMessageHandlerInfo;
        messageHandlerType = jsMessageHandlerInfo.getHandlerTypeAsEnum();
        return this;
    }

    /**
     * Pass poolSupplier to js message processor
     *
     * @param poolSupplier - poolSupplier that will be used by the message handler.
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV2Builder withJsContextPoolSupplier(
            Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.jsContextPoolSupplier = poolSupplier;
        return this;
    }

    public Vertx getVertx() {
        return vertx;
    }

    public JsonObject getConfig() {
        return config;
    }

    public String getLicensePlate() {
        return licensePlate;
    }

    public TLDeciderMessageHandlerV2 getDeciderMessageHandler() {
        return deciderMessageHandler;
    }

    public TLDeciderMessageHandlerRxV2 getDeciderMessageHandlerRxV2() {
        return deciderMessageHandlerRx;
    }

    public TLActivityMessageHandlerV2 getActivityMessageHandlerV2() {
        return activityMessageHandler;
    }

    public TLActivityMessageHandlerRxV2 getActivityMessageHandlerRxV2() {
        return activityMessageHandlerRx;
    }

    public TLNotificationMessageHandlerV2 getNotificationMessageHandlerV2() {
        return notificationMessageHandler;
    }

    public TLNotificationMessageHandlerRxV2 getNotificationMessageHandlerRxV2() {
        return notificationMessageHandlerRx;
    }

    public MessageHandlerType getMessageHandlerType() {
        return messageHandlerType;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public MessageHandler getJsMessageHandlerInfo() {
        return jsMessageHandlerInfo;
    }

    public Function<String, GenericReferencedObjectPool<GraalContext>> getJsContextPoolSupplier() {
        return jsContextPoolSupplier;
    }

    /**
     * Build non-reactive message processor
     *
     * @return Try of TLMessageProcessor
     */
    private Try<TLMessageProcessor> buildProcessor() {
        return Try.of(this::getTLMessageProcessor);
    }

    /**
     * Method to create different types of non-reactive message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessor() {
//        TLMessageProcessor messageProcessor;
//        switch (messageHandlerType) {
//            case DECIDER:
//                messageProcessor = new DnpDeciderProcessorNonRxV2(this);
//                break;
//            case ACTIVITY:
//                messageProcessor = new DnpActivityProcessorNonRxV2(this);
//                break;
//            case NOTIFICATION:
//                messageProcessor = new DnpNotificationProcessorNonRxV2(this);
//                break;
//            default:
//                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
//        }
//        return messageProcessor;
        return null;
    }

    /**
     * Build reactive message processor
     *
     * @return Try of TLMessageProcessor
     */
    private Try<TLMessageProcessor> buildProcessorRx() {
        return Try.of(this::getTLMessageProcessorRx);
    }

    /**
     * Method to create different types of reactive message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorRx() {
//        TLMessageProcessor messageProcessor;
//        switch (messageHandlerType) {
//            case DECIDER_RX:
//                messageProcessor = new DnpDeciderProcessorRxV2(this);
//                break;
//            case ACTIVITY_RX:
//                messageProcessor = new DnpActivityProcessorRxV2(this);
//                break;
//            case NOTIFICATION_RX:
//                messageProcessor = new DnpNotificationProcessorRxV2(this);
//                break;
//            default:
//                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
//        }
//        return messageProcessor;
        return null;
    }

    /**
     * Method to create different types of reactive message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorJs() {
//        TLMessageProcessor messageProcessor;
//        switch (messageHandlerType) {
//            case DECIDER_JS:
//                messageProcessor = new DnpDeciderProcessorJsV2(this);
//                break;
//            case ACTIVITY_JS:
//                messageProcessor = new DnpActivityProcessorJsV2(this);
//                break;
//            case NOTIFICATION_JS:
//                messageProcessor = new DnpNotificationProcessorJsV2(this);
//                break;
//            default:
//                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
//        }
//        return messageProcessor;
        return null;
    }

    private Try<TLMessageProcessor> buildProcessorJs() {
        return Try.of(this::getTLMessageProcessorJs);
    }

    private Try<Void> preflightCheckJsComponents() {
        return Try.run(() -> {
            List<String> missing = Lists.newArrayList();
            if (isNull(jsMessageHandlerInfo)) {
                missing.add("jsMessageHandlerInfo");
            }
            if (isNull(jsContextPoolSupplier)) {
                missing.add("jsContextPoolSupplier");
            }
            if (CollectionUtils.isNotEmpty(missing)) {
                throw new IllegalArgumentException("Builder missing required components: " + missing);
            }
        });
    }

    private void preflightCheckMessageHandlerNotAssigned() {
        if (messageHandlerType != null) {
            throw new IllegalArgumentException("Builder already assigned a message handler");
        }
    }

    /**
     * Check required fields for message handler creation
     *
     * @return Try of Void
     */
    private Try<Void> preflightCheck() {
        return Try.run(() -> {
            if (!ObjectUtils.allNotNull(vertx, config, licensePlate, moduleContext)
                    || (isNull(messageHandlerType))) {

                List<String> missing = Lists.newArrayList();
                if (isNull(vertx)) {
                    missing.add("vertx");
                }
                if (isNull(config)) {
                    missing.add("config");
                }
                if (isNull(moduleContext)) {
                    missing.add("moduleContext");
                }
                if (isNull(licensePlate)) {
                    missing.add("licensePlate");
                }
                if (isNull(messageHandlerType)) {
                    missing.add("messageHandlerType/messageHandlerTypeRx");
                }

                throw new IllegalArgumentException("Builder missing required components: " + missing);
            }
        });
    }

    /**
     * Build non-reactive message handler
     *
     * @return Single of TLMessageProcessor
     */
    public Single<TLMessageProcessor> buildNonRx() {
        return preflightCheck()
                .flatMap(x -> buildProcessor())
                .toSingle();
    }

    /**
     * Build reactive message handler
     *
     * @return Single of TLMessageProcessor
     */
    public Single<TLMessageProcessor> buildRx() {
        return preflightCheck()
                .flatMap(x -> buildProcessorRx())
                .toSingle();
    }

    /**
     * Build java script message handler
     *
     * @return Single of TLMessageProcessor
     */
    public Single<TLMessageProcessor> buildJs() {
        return preflightCheck()
                .flatMap(x -> preflightCheckJsComponents())
                .flatMap(x -> buildProcessorJs())
                .toSingle();
    }
}
