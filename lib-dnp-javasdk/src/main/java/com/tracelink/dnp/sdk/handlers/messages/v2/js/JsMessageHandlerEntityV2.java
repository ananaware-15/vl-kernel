/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.MPFMessageJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Entity for handler a V2 Javascript Message handler
 * Created by itopping 22Dec2021
 *
 * @param <T> Return class for the message handler
 */
class JsMessageHandlerEntityV2<T> extends JsEntity {
    private static final String HANDLER_FUNC = "handleMessage";
    private static final List<String> DEFAULT_FUNC_EXPORTS = Lists.newArrayList(HANDLER_FUNC);

    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;
    private final TLMessagePipelineManager pipelineManager;

    static {
        registerTLObjectDeserializer();
    }

    public JsMessageHandlerEntityV2(ModuleContext moduleContext,
                                    MessageHandler handlerInfo,
                                    TLMessagePipelineManager pipelineManager,
                                    Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()), DEFAULT_FUNC_EXPORTS);
        this.poolSupplier = poolSupplier;
        this.pipelineManager = pipelineManager;
        this.name = createName(handlerInfo);
    }

    private static String createName(MessageHandler handlerInfo) {
        String[] parts = handlerInfo.getHandler().split("/");
        return parts[parts.length - 1].replace(".js", "");
    }

    public Single<T> processMessage(DnpContextJs dnpContextJs, MPFMessageJs payloadWrapper,
                                    Class<T> successReturnClass) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool,
                        dnpContextJs,
                        getExecuteTimeout(),
                        HANDLER_FUNC,
                        dnpContextJs,
                        payloadWrapper))
                .flatMap(json -> this.toMessageReturn(json, successReturnClass))
                .onErrorResumeNext(Single::error);
    }

    private Single<T> toMessageReturn(String json, Class<T> returnClass) {
        return StringUtils.isEmpty(json)
                ? null
                : Json.IMPL.decodeValue(json, returnClass).toSingle();
    }

    private long getExecuteTimeout() {
        int maxMessageProcessingTimeInMins = pipelineManager.getMessagePipelines().stream()
                .map(TLMessagePipeline::getConfig)
                .map(MessagePipeline::getMaxMessageProcessingTimeInMins)
                .filter(Objects::nonNull)
                .max(Comparator.naturalOrder())
                .orElse(0);
        return (long) maxMessageProcessingTimeInMins * 60 * 1000;     // Convert to milliseconds
    }

    /**
     * Registers a specialized Deserializer for TLObject class because it is an interface and by default
     * the mapper fails to deserialize the TLObject class.
     */
    private static void registerTLObjectDeserializer() {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addDeserializer(TLObject.class, new TLObjectDeserializer());
        Json.IMPL.getMapper().registerModule(simpleModule);
    }

    private static class TLObjectDeserializer extends StdDeserializer<TLObject> {
        protected TLObjectDeserializer() {
            super(TLObject.class);
        }

        @Override
        public TLObject deserialize(JsonParser parser, DeserializationContext ctxt) throws IOException {
            JsonNode node = parser.readValueAsTree();
            return Objects.isNull(node)
                    ? new GenericTLObject()
                    : Json.convertValue(node, GenericTLObject.class).orElseThrow(IOException::new);
        }
    }
}
