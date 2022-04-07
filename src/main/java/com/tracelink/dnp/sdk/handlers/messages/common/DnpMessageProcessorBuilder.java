/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.js.DnpActivityProcessorJs;
import com.tracelink.dnp.sdk.handlers.messages.js.DnpDeciderProcessorJs;
import com.tracelink.dnp.sdk.handlers.messages.js.DnpNotificationProcessorJs;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static java.util.Objects.isNull;

/**
 * The builder class to create different types of message handler processors
 */

public class DnpMessageProcessorBuilder {
    private Vertx vertx;
    private JsonObject config;
    private String licensePlate;
    private TLDeciderMessageHandler deciderMessageHandler;
    private TLDeciderMessageHandlerRx deciderMessageHandlerRx;
    private TLActivityMessageHandler activityMessageHandler;
    private TLActivityMessageHandlerRx activityMessageHandlerRx;
    private TLNotificationMessageHandler notificationMessageHandler;
    private TLNotificationMessageHandlerRx notificationMessageHandlerRx;
    private Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    private MessageHandlerType messageHandlerType;
    private ModuleContext moduleContext;
    private MessageHandler jsMessageHandlerInfo;
    private Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;
    private ScanRecord scanRecord;

    /**
     * Pass Vertx to message processor
     *
     * @param vertx - Vertx
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    /**
     * Pass Module context to message processor
     *
     * @param moduleContext - module context
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    /**
     * Pass module config to message processor
     *
     * @param config - module config
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilder withModuleConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    /**
     * Pass licensePlate to message processor
     *
     * @param licensePlate - license plate
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Pass TLDeciderMessageHandler to non-reactive decider processor
     *
     * @param deciderMessageHandler - non-reactive decider message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilder withMessageHandler(TLDeciderMessageHandler deciderMessageHandler) {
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
    public DnpMessageProcessorBuilder withMessageHandler(TLDeciderMessageHandlerRx deciderMessageHandlerRx) {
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
    public DnpMessageProcessorBuilder withMessageHandler(TLActivityMessageHandler activityMessageHandler) {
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
    public DnpMessageProcessorBuilder withMessageHandler(TLActivityMessageHandlerRx activityMessageHandlerRx) {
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
    public DnpMessageProcessorBuilder withMessageHandler(TLNotificationMessageHandler notificationMessageHandler) {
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
    public DnpMessageProcessorBuilder withMessageHandler(TLNotificationMessageHandlerRx notificationMessageHandlerRx) {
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
    public DnpMessageProcessorBuilder withMessageHandler(Object messageHandler) {
        if (messageHandler instanceof TLDeciderMessageHandler) {
            return withMessageHandler((TLDeciderMessageHandler) messageHandler);
        } else if (messageHandler instanceof TLDeciderMessageHandlerRx) {
            return withMessageHandler((TLDeciderMessageHandlerRx) messageHandler);
        } else if (messageHandler instanceof TLActivityMessageHandler) {
            return withMessageHandler((TLActivityMessageHandler) messageHandler);
        } else if (messageHandler instanceof TLActivityMessageHandlerRx) {
            return withMessageHandler((TLActivityMessageHandlerRx) messageHandler);
        } else if (messageHandler instanceof TLNotificationMessageHandler) {
            return withMessageHandler((TLNotificationMessageHandler) messageHandler);
        } else if (messageHandler instanceof TLNotificationMessageHandlerRx) {
            return withMessageHandler((TLNotificationMessageHandlerRx) messageHandler);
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
    public DnpMessageProcessorBuilder withJsHandlerInfo(MessageHandler jsMessageHandlerInfo) {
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
    public DnpMessageProcessorBuilder withJsContextPoolSupplier(
            Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.jsContextPoolSupplier = poolSupplier;
        return this;
    }

    /**
     * Pass memcachedClientDelegateMap to the processor
     *
     * @param memcachedClientDelegateMap - the mem cache client delegate
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilder withMemcachedClientDelegateMap(
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap) {
        this.memcachedClientDelegateMap = memcachedClientDelegateMap;
        return this;
    }

    public DnpMessageProcessorBuilder withScanRecord(ScanRecord scanRecord) {
        this.scanRecord = scanRecord;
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

    public TLDeciderMessageHandler getDeciderMessageHandler() {
        return deciderMessageHandler;
    }

    public TLDeciderMessageHandlerRx getDeciderMessageHandlerRx() {
        return deciderMessageHandlerRx;
    }

    public TLActivityMessageHandler getActivityMessageHandler() {
        return activityMessageHandler;
    }

    public TLActivityMessageHandlerRx getActivityMessageHandlerRx() {
        return activityMessageHandlerRx;
    }

    public TLNotificationMessageHandler getNotificationMessageHandler() {
        return notificationMessageHandler;
    }

    public TLNotificationMessageHandlerRx getNotificationMessageHandlerRx() {
        return notificationMessageHandlerRx;
    }

    public Map<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClientDelegateMap() {
        return memcachedClientDelegateMap;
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

    public ScanRecord getScanRecord() {
        return scanRecord;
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
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER:
                messageProcessor = new DnpDeciderProcessor(this);
                break;
            case ACTIVITY:
                messageProcessor = new DnpActivityProcessor(this);
                break;
            case NOTIFICATION:
                messageProcessor = new DnpNotificationProcessor(this);
                break;
            default:
                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
        }
        return messageProcessor;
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
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER_RX:
                messageProcessor = new DnpDeciderProcessorRx(this);
                break;
            case ACTIVITY_RX:
                messageProcessor = new DnpActivityProcessorRx(this);
                break;
            case NOTIFICATION_RX:
                messageProcessor = new DnpNotificationProcessorRx(this);
                break;
            default:
                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
        }
        return messageProcessor;
    }

    /**
     * Method to create different types of reactive message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorJs() {
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER_JS:
                messageProcessor = new DnpDeciderProcessorJs(this);
                break;
            case ACTIVITY_JS:
                messageProcessor = new DnpActivityProcessorJs(this);
                break;
            case NOTIFICATION_JS:
                messageProcessor = new DnpNotificationProcessorJs(this);
                break;
            default:
                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
        }
        return messageProcessor;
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
                if (isNull(memcachedClientDelegateMap)) {
                    missing.add("memcachedClientDelegateMap");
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
