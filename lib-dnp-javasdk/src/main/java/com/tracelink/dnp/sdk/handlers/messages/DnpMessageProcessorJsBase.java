/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntityProvider;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.apache.commons.collections4.MapUtils;

import io.reactivex.Single;

/**
 * Base class for all Javascript message processors
 * Created by itopping 20Jan2022
 */
public interface DnpMessageProcessorJsBase extends ApplicationEntityProvider {

    DnpContextBuilder.BuilderType BUILDER_TYPE = DnpContextBuilder.BuilderType.JS;

    JsEntity getEntity();

    /**
     * Tries casting TLContext to DnpContextJs and returns the result.
     *
     * @param context       TLContext
     * @param defaultLogger defaultLogger
     * @return DnpContextJs
     */
    default Single<DnpContextJs> getContext(TLContext context, ContextLogger defaultLogger) {
        return Single.just(context)
                .map(DnpContextJs.class::cast)
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("Failed to get DnpContextJs", ex)))
                .doOnError(ex -> defaultLogger.error("Failed to convert TLContext to DnpContextJs", ex));
    }

    /**
     * Checks if handler enforcement is enabled for the module from configMap with default set to false
     *
     * @param moduleConfig moduleConfig
     * @return boolean that returns if handler enforcement is enabled
     */
    default boolean isEnableHandlerEnforcement(JsonObject moduleConfig) {
        return MapUtils.getBoolean(moduleConfig.getMap(), "enableHandlerEnforcement", false);
    }
}
