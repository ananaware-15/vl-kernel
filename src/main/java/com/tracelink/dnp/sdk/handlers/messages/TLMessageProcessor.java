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
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import org.apache.commons.lang3.NotImplementedException;

/**
 * The interface for message processor
 * @author: Andy Nie
 * Created on 2020-05-04
 */
public interface TLMessageProcessor {
    String DELIMETER = ":";
//    /**
//     * Register with Message handlers Repo
//     * @param context   TLContext
//     * @return          Completable
//     */
//    default Completable register(TLContext context) {
//        throw new NotImplementedException("register method is not implemented");
//    }
//
//    /**
//     * Unregister with Message handlers Repo
//     * @param context   TLContext
//     * @return          Completable
//     */
//    default Completable unregister(TLContext context) {
//        throw new NotImplementedException("unregister method is not implemented");
//    }
//
//    /**
//     * Get prefix for message handlers
//     * @return          prefix
//     */
//    default String getPrefix() {
//        throw new NotImplementedException("getPrefix() method is not implemented");
//    }
//
//    /**
//     * Get name for message handlers
//     * @return          name
//     */
//    default String getName() {
//        throw new NotImplementedException("getName() method is not implemented");
//    }
//
//    /**
//     * Get FQN for message handlers
//     * @return          FQN(fullyQualifiedName)
//     */
//    default String getFQN() {
//        return getPrefix() + DELEMETER + getName();
//    }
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
        return getPrefix() + getName();
    }
}
