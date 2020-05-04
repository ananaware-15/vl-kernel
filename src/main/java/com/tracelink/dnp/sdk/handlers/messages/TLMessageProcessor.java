/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import io.reactivex.Completable;

/**
 * The interface for message processor
 * @author: Andy Nie
 * Created on 2020-05-04
 */
public interface TLMessageProcessor {

    String DELEMETER = ":";
    /**
     * Register with Message handlers Repo
     * @param context   TLContext
     * @return          Completable
     */
    Completable register(TLContext context, TLMessageHandlersRepo tlMessageHandlersRepo);

    /**
     * Unregister with Message handlers Repo
     * @param context   TLContext
     * @return          Completable
     */
    Completable unregister(TLContext context, TLMessageHandlersRepo tlMessageHandlersRepo);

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
        return getPrefix() + DELEMETER + getName();
    }
}
