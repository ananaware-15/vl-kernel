/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v1;

import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorBuilderBase;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpActivityProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpDeciderProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpNotificationProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpDeciderProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpNotificationProcessorRxV1;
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
 * The builder class to create different types of V1 message handler processors
 */

public class DnpMessageProcessorV1Builder extends DnpMessageProcessorBuilderBase {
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
    public DnpMessageProcessorV1Builder withMessageHandler(TLDeciderMessageHandler deciderMessageHandler) {
        preflightCheckMessageHandlerNotAssigned();
        this.deciderMessageHandler = deciderMessageHandler;
        messageHandlerType = MessageHandlerType.DECIDER_NONRX;
        return this;
    }

    /**
     * Pass TLDeciderMessageHandlerRx to reactive decider processor
     *
     * @param deciderMessageHandlerRx - reactive decider message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV1Builder withMessageHandler(TLDeciderMessageHandlerRx deciderMessageHandlerRx) {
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
    public DnpMessageProcessorV1Builder withMessageHandler(TLActivityMessageHandler activityMessageHandler) {
        preflightCheckMessageHandlerNotAssigned();
        this.activityMessageHandler = activityMessageHandler;
        messageHandlerType = MessageHandlerType.ACTIVITY_NONRX;
        return this;
    }

    /**
     * Pass TLActivityMessageHandlerRx to reactive activity processor
     *
     * @param activityMessageHandlerRx - reactive activity message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV1Builder withMessageHandler(TLActivityMessageHandlerRx activityMessageHandlerRx) {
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
    public DnpMessageProcessorV1Builder withMessageHandler(TLNotificationMessageHandler notificationMessageHandler) {
        preflightCheckMessageHandlerNotAssigned();
        this.notificationMessageHandler = notificationMessageHandler;
        messageHandlerType = MessageHandlerType.NOTIFICATION_NONRX;
        return this;
    }

    /**
     * Pass TLNotificationMessageHandlerRx to reactive notification processor
     *
     * @param notificationMessageHandlerRx - reactive notification message handler
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorV1Builder withMessageHandler(
            TLNotificationMessageHandlerRx notificationMessageHandlerRx) {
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
    public DnpMessageProcessorV1Builder withMessageHandler(Object messageHandler) {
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
    private Try<TLMessageProcessor> buildProcessorNonRx() {
        return Try.of(this::getTLMessageProcessorNonRx);
    }

    /**
     * Method to create different types of non-reactive message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorNonRx() {
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER_NONRX:
                messageProcessor = new DnpDeciderProcessorNonRxV1(this);
                break;
            case ACTIVITY_NONRX:
                messageProcessor = new DnpActivityProcessorNonRxV1(this);
                break;
            case NOTIFICATION_NONRX:
                messageProcessor = new DnpNotificationProcessorNonRxV1(this);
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
                messageProcessor = new DnpDeciderProcessorRxV1(this);
                break;
            case ACTIVITY_RX:
                messageProcessor = new DnpActivityProcessorRxV1(this);
                break;
            case NOTIFICATION_RX:
                messageProcessor = new DnpNotificationProcessorRxV1(this);
                break;
            default:
                throw new IllegalArgumentException("Invalid messageHandlerType: " + messageHandlerType);
        }
        return messageProcessor;
    }

    /**
     * Build Javascript message processor
     *
     * @return Try of TLMessageProcessor
     */
    private Try<TLMessageProcessor> buildProcessorJs() {
        return Try.of(this::getTLMessageProcessorJs);
    }

    /**
     * Method to create different types of Javascript message handlers
     *
     * @return TLMessageProcessor
     */
    private TLMessageProcessor getTLMessageProcessorJs() {
        TLMessageProcessor messageProcessor;
        switch (messageHandlerType) {
            case DECIDER_JS:
                messageProcessor = new DnpDeciderProcessorJsV1(this);
                break;
            case ACTIVITY_JS:
                messageProcessor = new DnpActivityProcessorJsV1(this);
                break;
            case NOTIFICATION_JS:
                messageProcessor = new DnpNotificationProcessorJsV1(this);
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
    @Override
    public Single<TLMessageProcessor> buildNonRx() {
        return preflightCheck()
                .flatMap(x -> buildProcessorNonRx())
                .toSingle();
    }

    /**
     * Build reactive message handler
     *
     * @return Single of TLMessageProcessor
     */
    @Override
    public Single<TLMessageProcessor> buildRx() {
        return preflightCheck()
                .flatMap(x -> buildProcessorRx())
                .toSingle();
    }

    /**
     * Build Javascript message handler
     *
     * @return Single of TLMessageProcessor
     */
    @Override
    public Single<TLMessageProcessor> buildJs() {
        return preflightCheck()
                .flatMap(x -> preflightCheckJsComponents())
                .flatMap(x -> buildProcessorJs())
                .toSingle();
    }
}
