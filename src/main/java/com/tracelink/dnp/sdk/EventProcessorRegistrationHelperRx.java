/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.JsConditionHandlerRepo;
import com.tracelink.dnp.sdk.graal.JsTransitionActionHandlerRepo;
import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.handlers.transitions.CommonTransitionEventHandler;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

/**
 * Created by jlamendola on 06Nov2020
 */
public class EventProcessorRegistrationHelperRx {

    /**
     * Registers a copy of every common event handler not specific to the module.
     *
     * @param moduleContext         Module information
     * @param configMapAsJsonObject module config
     * @param commonHelper          Contains objects needed to instantiate common helpers
     * @param defaultLogger         logger
     * @param vertx                 vertx
     * @param parent                TLApplicationVerticle
     * @param startupContext        TLContext
     * @return Completable for registration
     */
    public static Completable registerCommonEventHandlers(ModuleContext moduleContext,
                                                          JsonObject configMapAsJsonObject,
                                                          CommonEventHandlerHelper commonHelper,
                                                          ContextLogger defaultLogger,
                                                          Vertx vertx,
                                                          TLApplicationVerticle parent,
                                                          TLContext startupContext) {
        return createConditionProcessor(moduleContext, configMapAsJsonObject, commonHelper, defaultLogger, vertx,
                parent, startupContext)
                .andThen(createTransitionProcessor(moduleContext, configMapAsJsonObject, commonHelper, defaultLogger,
                        vertx, parent, startupContext));

    }

    /**
     * Creates a processor for Condition handlers.
     *
     * @param moduleContext         Module information
     * @param configMapAsJsonObject map of config
     * @param helper                Common Event Handler Helper
     * @param defaultLogger         logger
     * @param vertx                 vertx
     * @param parent                TLApplicationVerticle
     * @param startupContext        TLContext
     * @return Event Processor
     */
    private static Completable createConditionProcessor(ModuleContext moduleContext,
                                                        JsonObject configMapAsJsonObject,
                                                        CommonEventHandlerHelper helper,
                                                        ContextLogger defaultLogger,
                                                        Vertx vertx,
                                                        TLApplicationVerticle parent,
                                                        TLContext startupContext) {
        return conditionMapsEmpty(helper) ? Completable.complete()
                : Single.fromCallable(() -> new CommonConditionEventHandler(moduleContext, helper.getConditions()))
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "This not a valid condition event handler", ex))
                .flatMap(handler -> buildEventProcessor(configMapAsJsonObject, handler, vertx, parent, defaultLogger))
                .flatMapCompletable(processor -> registerEventProcessor(processor, startupContext, defaultLogger));
    }

    /**
     * Checks if there are condition handlers.
     *
     * @param helper Contains java condition handler map
     * @return true if no conditions anywhere
     */
    private static boolean conditionMapsEmpty(CommonEventHandlerHelper helper) {
        return helper.getConditions().isEmpty() && JsConditionHandlerRepo.getJsConditionHandlers().isEmpty();
    }

    /**
     * Creates a processor for Condition handlers.
     *
     * @param moduleContext         Module information
     * @param configMapAsJsonObject map of config
     * @param helper                Common Event Handler Helper
     * @param defaultLogger         logger
     * @param vertx                 vertx
     * @param parent                TLApplicationVerticle
     * @param startupContext        TLContext
     * @return Completable
     */
    private static Completable createTransitionProcessor(ModuleContext moduleContext,
                                                         JsonObject configMapAsJsonObject,
                                                         CommonEventHandlerHelper helper,
                                                         ContextLogger defaultLogger,
                                                         Vertx vertx,
                                                         TLApplicationVerticle parent,
                                                         TLContext startupContext) {
        return transitionMapsEmpty(helper) ? Completable.complete()
                : Single.fromCallable(() -> new CommonTransitionEventHandler(moduleContext, helper.getTransitions()))
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "This not a valid transition event handler", ex))
                .flatMap(handler -> buildEventProcessor(configMapAsJsonObject, handler, vertx, parent, defaultLogger))
                .flatMapCompletable(processor -> registerEventProcessor(processor, startupContext, defaultLogger));
    }

    /**
     * Checks if there are transition handlers.
     *
     * @param helper Contains java transition handler map
     * @return true if no transitions anywhere
     */
    private static boolean transitionMapsEmpty(CommonEventHandlerHelper helper) {
        return helper.getTransitions().isEmpty()
                && JsTransitionActionHandlerRepo.getJsTransitionActionHandlers().isEmpty();
    }

    /**
     * Takes a handler and registers the appropriate processor.
     *
     * @param configMapAsJsonObject map of config
     * @param handler               event handler being registered
     * @param vertx                 vertx
     * @param parent                TLApplicationVerticle
     * @param defaultLogger         logger
     * @return Event Processor
     */
    @SuppressWarnings("rawtypes")
    public static Single<DnpEventProcessorRx> buildEventProcessor(JsonObject configMapAsJsonObject,
                                                                  DnpEventHandlerRx handler,
                                                                  Vertx vertx,
                                                                  TLApplicationVerticle parent,
                                                                  ContextLogger defaultLogger) {
        return setupEventProcessorBuilder(configMapAsJsonObject, handler, vertx, parent, defaultLogger)
                .buildRx(parent.moduleContext.getPrefix());
    }

    /**
     * Builds the event processor.
     *
     * @param configMapAsJsonObject map of config
     * @param handler               event handler being registered
     * @param vertx                 vertx
     * @param parent                TLApplicationVerticle
     * @param defaultLogger         logger
     * @return Event Processor
     */
    @SuppressWarnings("rawtypes")
    public static DnpEventProcessorBuilder setupEventProcessorBuilder(JsonObject configMapAsJsonObject,
                                                                      DnpEventHandlerRx handler,
                                                                      Vertx vertx,
                                                                      TLApplicationVerticle parent,
                                                                      ContextLogger defaultLogger) {
        return new DnpEventProcessorBuilder()
                .withEventHandler(handler)
                .withVertx(vertx)
                .withModuleConfig(configMapAsJsonObject)
                .withModuleContext(parent.moduleContext)
                .withThreadPool(TLBaseVerticle.threadPool)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withVaultKeyLoader(parent.vaultKeyLoader)
                .withOpaClient(parent.getOpaClient())
                .withPolicyLoader(parent.getPolicyLoader())
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap());
    }

    /**
     * Registers an event processor.
     *
     * @param processor      Event processor being registered
     * @param startupContext TLContext
     * @param defaultLogger  Logger
     * @return Status of registration
     */
    public static Completable registerEventProcessor(TLEventProcessor processor, TLContext startupContext,
                                                     ContextLogger defaultLogger) {
        return processor.register(startupContext)
                .doOnError(ex -> defaultLogger.error("Failed to register "
                        + TLApplicationVerticle.InternalDelegate.Type.DnpRx + " event processor", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }
}
