/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.micrometer.core.instrument.Timer;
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
     * Process message interface method. Each implementing class will implement this method
     * to process the message accordingly.
     *
     * @param message       generic incoming MPF Intermediate message
     * @param mpfS3Helper   Helper for s3 ops
     * @return list of generic MPF payload messages going out
     */
    Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase message, MPFS3Helper mpfS3Helper);

    /**
     * Get the timer for measuring the processing time of the given message.
     *
     * @param message   Message to measure for processing time
     * @param timerName Name to use for timer measuring processing time
     * @return Timer to track processing time for given message
     */
    Timer getProcessMessageTimer(Message message, String timerName);

    /**
     * Batch processing support. This method passes all messages that are ready for processing
     *
     * @param dnpContextRx dpnContextRx
     * @param messageProcessingIdTypePairs List of message identifier consists of a message processing id
     *                                     and a message type
     * @return Completable
     */
    Completable preCommitHook(DnpContextRx dnpContextRx,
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

    /**
     * Get the message service associated with the processor's message handler.
     *
     * @return Message Service
     */
    String getMessageService();
}
