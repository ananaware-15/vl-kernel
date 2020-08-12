/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.annotations.ScanResultHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A util class for the dnp handler and module class scan
 */
final class ScanUtils {

    private String basePackageName;
    private ContextLogger logger;

    protected ScanUtils(String basePackageName, ContextLogger logger) {
        this.basePackageName = basePackageName;
        this.logger = logger;
    }

    protected Single<Map<Class, List<Class>>> findTLHandlerClasses(Vertx rxVertx, ModuleContext moduleContext,
                                                                   AnnotationProcessor annotationProcessor) {
        Function<Class, Class> groupingFunction = handlerClass -> {
            if (TLEventHandlerReactive.class.isAssignableFrom(handlerClass)) {
                return LegacyApplicationVerticleDelegate.class;
            }
            if (TLEventHandler.class.isAssignableFrom(handlerClass)) {
                return LegacyApplicationVerticleDelegate.class;
            }
            if (DnpEventHandler.class.isAssignableFrom(handlerClass)) {
                return DnpApplicationVerticleDelegate.class;
            }
            if (DnpEventHandlerRx.class.isAssignableFrom(handlerClass)) {
                return DnpApplicationVerticleDelegateRx.class;
            }
            logger.error(handlerClass.getName() + " class does not extend any supported handlers");
            return Void.class;
        };
        logger.debug("Scanning for handlers");
        return annotationProcessor.findAnnotatedClasses(rxVertx, moduleContext.getJar(),
                basePackageName, TLHandler.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> logger.error("Encountered issues while scanning for handlers", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    protected Single<Map<Class, List<Class>>> findTLApplicationModuleClasses(Vertx rxVertx, ModuleContext moduleContext,
                                                                             AnnotationProcessor annotationProcessor) {
        Function<Class, Class> groupingFunction = moduleClass -> {
            if (ApplicationModule.class.isAssignableFrom(moduleClass)) {
                return LegacyApplicationVerticleDelegate.class;
            }
            if (DnpApplicationModule.class.isAssignableFrom(moduleClass)) {
                return DnpApplicationVerticleDelegate.class;
            }
            if (DnpApplicationModuleRx.class.isAssignableFrom(moduleClass)) {
                return DnpApplicationVerticleDelegateRx.class;
            }
            logger.error(moduleClass.getName() + " class does not extend any supported modules");
            return Void.class;
        };
        logger.debug("Scanning for modules");
        return annotationProcessor.findAnnotatedClasses(rxVertx, moduleContext.getJar(),
                basePackageName, TLApplicationModule.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> logger.error("Encountered issues while scanning for modules", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    /**
     * Scan to get all the message handler classes
     *
     * @param moduleContext       the context for the module
     * @param annotationProcessor annotation scanner
     * @return map of message handler classes that grouped by different type of InternalDelegate
     */
    protected Single<Map<Class, List<Class>>> findTLMessageHandler(Vertx rxVertx, ModuleContext moduleContext,
                                                                   AnnotationProcessor annotationProcessor) {

        Function<Class, Class> groupingFunction = messageHandlerClass -> {
            if (TLDeciderMessageHandler.class.isAssignableFrom(messageHandlerClass)
                    || TLActivityMessageHandler.class.isAssignableFrom(messageHandlerClass)
                    || TLNotificationMessageHandler.class.isAssignableFrom(messageHandlerClass)) {
                return DnpApplicationVerticleDelegate.class;
            }
            if (TLDeciderMessageHandlerRx.class.isAssignableFrom(messageHandlerClass)
                    || TLActivityMessageHandlerRx.class.isAssignableFrom(messageHandlerClass)
                    || TLNotificationMessageHandlerRx.class.isAssignableFrom(messageHandlerClass)) {
                return DnpApplicationVerticleDelegateRx.class;
            }
            logger.error(messageHandlerClass.getName() + " class does not extend any supported message handlers");
            return Void.class;
        };

        logger.debug("Scanning for message handlers");
        return annotationProcessor.findAnnotatedClasses(rxVertx, moduleContext.getJar(),
                basePackageName, TLMessageHandler.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> logger.error("Encountered issues while scanning for message handlers", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    /**
     * Method to scan event handler, message handler and TLApplicationModule
     *
     * @param moduleContext       - module context
     * @param annotationProcessor - annotationProcessor
     * @return a single of helper class to carry all scanned result
     */
    protected Single<ScanResultHelper> scanForAnnotations(Vertx rxVertx, ModuleContext moduleContext,
                                                          AnnotationProcessor annotationProcessor) {
        Single<Map<Class, List<Class>>> eventHandlersMap =
                findTLHandlerClasses(rxVertx, moduleContext, annotationProcessor);
        Single<Map<Class, List<Class>>> modulesMap =
                findTLApplicationModuleClasses(rxVertx, moduleContext, annotationProcessor);
        // Scan to find message handlers
        Single<Map<Class, List<Class>>> messageHandlersMap =
                findTLMessageHandler(rxVertx, moduleContext, annotationProcessor);

        return Single.zip(eventHandlersMap, modulesMap, messageHandlersMap, (events, modules, messages) -> {
            ScanResultHelper scanResultHelper = new ScanResultHelper()
                    .withEventHandlersMap(events)
                    .withModulesMap(modules)
                    .withMessageHandlersMap(messages);
            return scanResultHelper;
        });
    }
}
