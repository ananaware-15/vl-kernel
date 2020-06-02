/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;

/**
 * The interface for message processor
 *
 */
public interface TLMessageProcessor {
    /**
     * Register with Message handlers Repo
     * @param context   - TLContext
     * @return Completable
     */
    Completable register(TLContext context);

    /**
     * Unregister with Message handlers Repo
     * @param context  - TLContext
     * @return Completable
     */
    Completable unregister(TLContext context);

    /**
     * Get prefix for message handlers
     * @return prefix
     */
    String getPrefix();

    /**
     * Get name for message handlers
     * @return name
     */
    String getName();

    /**
     * Handle message
     * @param mpfIntermidateMessage - input
     * @return output
     */
    Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage);

    /**
     * Get FQN for message handlers
     * @return FQN(fullyQualifiedName)
     */
    default String getFQN() {
        return disableRouting() ? getName() : getPrefix() + getName();
    }

    /**
     * Return if disable routing
     * @return disable routing or not
     */
    default boolean disableRouting() {
        return PropertiesUtils.disableRouting();
    }

    default ContextLogger createLoggerForHandler(HeadersInternalRequestHeaderV2 headers, Vertx vertx,
                                                 String handlerClassName, ModuleContext moduleContext) {
        return Utils.createLogger(vertx, headers.getDataspace(), headers.getEventName(),
                headers.getContext().getOwnerId(), handlerClassName, headers.getLicensePlate(), moduleContext);
    }
}
