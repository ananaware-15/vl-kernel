/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLMessageHandlerRxV2;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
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
import java.util.Objects;
import java.util.function.Function;

import static java.util.Objects.isNull;

/**
 * The base builder class for creating different types of message handler processors
 * Created by itopping 17Dec2021
 */
public abstract class DnpMessageProcessorBuilderBase {
    protected Vertx vertx;
    protected JsonObject config;
    protected String licensePlate;
    protected MessageHandlerType messageHandlerType;
    protected Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    protected ModuleContext moduleContext;
    protected MessageHandler jsMessageHandlerInfo;
    protected Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;
    protected ScanRecord scanRecord;
    protected TLMessagePipelineManager pipelineManager;
    private ApplicationCoordinator applicationCoordinator;

    /**
     * Pass Vertx to message processor
     *
     * @param vertx - Vertx
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilderBase withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    /**
     * Pass memcachedClientDelegateMap to the processor
     *
     * @param memcachedClientDelegateMap - the mem cache client delegate
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilderBase withMemcachedClientDelegateMap(
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap) {
        this.memcachedClientDelegateMap = memcachedClientDelegateMap;
        return this;
    }

    /**
     * Pass Module context to message processor
     *
     * @param moduleContext - module context
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilderBase withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    /**
     * Pass module config to message processor
     *
     * @param config - module config
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilderBase withModuleConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    /**
     * Pass licensePlate to message processor
     *
     * @param licensePlate - license plate
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilderBase withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Pass jsMessageHandlerInfo to js message processor
     *
     * @param jsMessageHandlerInfo - jsMessageHandlerInfo that will be used by the message handler.
     * @return DnpMessageProcessorBuilder
     */
    public DnpMessageProcessorBuilderBase withJsHandlerInfo(MessageHandler jsMessageHandlerInfo) {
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
    public DnpMessageProcessorBuilderBase withJsContextPoolSupplier(
            Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.jsContextPoolSupplier = poolSupplier;
        return this;
    }

    public DnpMessageProcessorBuilderBase withScanRecord(ScanRecord scanRecord) {
        this.scanRecord = scanRecord;
        return this;
    }

    public DnpMessageProcessorBuilderBase withPipelineManager(TLMessagePipelineManager pipelineManager) {
        this.pipelineManager = pipelineManager;
        return this;
    }

    public DnpMessageProcessorBuilderBase withApplicationCoordinator(ApplicationCoordinator coordinator) {
        this.applicationCoordinator = coordinator;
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

    public MessageHandlerType getMessageHandlerType() {
        return messageHandlerType;
    }

    public Map<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClientDelegateMap() {
        return memcachedClientDelegateMap;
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

    public TLMessagePipelineManager getPipelineManager() {
        return pipelineManager;
    }

    public ApplicationCoordinator getApplicationCoordinator() {
        return applicationCoordinator;
    }

    /**
     * Check required fields for message handler creation
     *
     * @return Try of Void
     */
    protected Try<Void> preflightCheck() {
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
                if (isNull(memcachedClientDelegateMap)) {
                    missing.add("memcachedClientDelegateMap");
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
     * Check required fields for JS message handler creation
     *
     * @return Try of Void
     */
    protected Try<Void> preflightCheckJsComponents() {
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

    /**
     * Check if the message handler has already been assigned to the builder
     */
    protected void preflightCheckMessageHandlerNotAssigned() {
        if (messageHandlerType != null) {
            throw new IllegalArgumentException("Builder already assigned a message handler");
        }
    }

    /**
     * Build non-reactive message handler
     *
     * @return Single of TLMessageProcessor
     */
    public Single<TLMessageProcessor> buildNonRx() {
        return null;
    }

    /**
     * Build reactive message handler
     *
     * @return Single of TLMessageProcessor
     */
    public abstract Single<TLMessageProcessor> buildRx();

    /**
     * Build java script message handler
     *
     * @return Single of TLMessageProcessor
     */
    public abstract Single<TLMessageProcessor> buildJs();

    /**
     * Create a Java message processor builder for the handler.
     * Version depends on the message handler object.
     *
     * @param messageHandler Message handler to build the processor around
     * @return Processor builder
     */
    public static DnpMessageProcessorBuilderBase createMessageProcessorBuilder(Object messageHandler) {
        return messageHandler instanceof TLMessageHandlerRxV2
                ? new DnpMessageProcessorV2Builder().withMessageHandler(messageHandler)
                : new DnpMessageProcessorV1Builder().withMessageHandler(messageHandler);
    }

    /**
     * Create a Javascript message processor builder for the handler.
     * Version depends on the message handler object.
     * If version value is empty or not equal to "2", uses V1
     *
     * @param handlerInfo Message handler to build the processor around
     * @return Processor builder
     */
    public static DnpMessageProcessorBuilderBase createJsMessageProcessorBuilder(MessageHandler handlerInfo) {
        return Objects.equals(handlerInfo.getHandlerVersion(), 2)
                ? new DnpMessageProcessorV2Builder().withJsHandlerInfo(handlerInfo)
                : new DnpMessageProcessorV1Builder().withJsHandlerInfo(handlerInfo);
    }
}
