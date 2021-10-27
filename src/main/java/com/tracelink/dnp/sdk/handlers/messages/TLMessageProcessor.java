/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;

import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.List;

/**
 * The interface for message processor
 */
public interface TLMessageProcessor {
    /**
     * Register with Message handlers Repo
     *
     * @param context                TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry);

    /**
     * Unregister with Message handlers Repo
     *
     * @param context                TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry);

    /**
     * Get prefix for message handlers
     *
     * @return prefix
     */
    String getPrefix();

    /**
     * Get name for message handlers
     *
     * @return name
     */
    String getName();

    /**
     * Handle message
     *
     * @param mpfIntermidateMessage - input
     * @return output
     */
    Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage);

    /**
     * Get FQN for message handlers
     *
     * @return FQN(fullyQualifiedName)
     */
    default String getFQN() {
        return disableRouting() ? getName() : getPrefix() + getName();
    }

    /**
     * Getter for moduleContext.
     *
     * @return Value of moduleContext
     */
    ModuleContext getModuleContext();

    /**
     * Return if disable routing
     *
     * @return disable routing or not
     */
    default boolean disableRouting() {
        return PropertiesUtils.disableRouting();
    }
}
