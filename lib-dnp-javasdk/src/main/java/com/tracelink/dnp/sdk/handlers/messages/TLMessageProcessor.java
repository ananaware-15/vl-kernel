/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.configuration.AwsClientConfiguration;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;

import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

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
     * Validates an incoming message
     *
     * @param message generic incoming MPF payload
     * @return Incoming payload
     */
    Completable validateIntermediateMessage(MPFPayloadBase message);

    /**
     * Process message interface method. Each implementing class will implement this method
     * to process the message accordingly.
     *
     * @param message generic incoming MPF Intermediate message
     * @return list of generic MPF payload messages going out
     */
    Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase message);

    /**
     * Batch processing support. This method passes all messages that are ready for processing
     *
     * @param awsClientConfiguration AwsClientConfiguration
     * @param messageProcessingIdTypePairs List of message identifier consists of a message processing id
     *                                     and a message type
     * @param contextLogger ContextLogger
     * @return Completable
     */
    Completable preCommitHook(AwsClientConfiguration awsClientConfiguration,
                              ContextLogger contextLogger,
                              List<Pair<String, String>> messageProcessingIdTypePairs);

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
