/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import org.apache.commons.lang3.NotImplementedException;

/**
 * The interface for message processor
 * @author: Andy Nie
 * Created on 2020-05-04
 */
public interface TLMessageProcessor {
    /**
     * Register with Message handlers Repo
     * @param context   TLContext
     * @return          Completable
     */
    Completable register(TLContext context);

    /**
     * Unregister with Message handlers Repo
     * @param context   TLContext
     * @return          Completable
     */
    Completable unregister(TLContext context);

    /**
     * Get prefix for message handlers
     * @return          prefix
     */
    String getPrefix();

    /**
     * Get name for message handlers
     * @return          name
     */
    String getName();

    /**
     * Get FQN for message handlers
     * @return          FQN(fullyQualifiedName)
     */
    default String getFQN() {
        return disableRouting() ? getName() : getPrefix() + getName();
    }

    /**
     * Return if disable routing
     * @return          disable routing or not
     */
    default boolean disableRouting() {
        return PropertiesUtils.disableRouting();
    }
}
