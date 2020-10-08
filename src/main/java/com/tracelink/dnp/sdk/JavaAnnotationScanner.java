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
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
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
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A util class for the dnp handler and module class scan
 */
@SuppressWarnings("rawtypes")
public class JavaAnnotationScanner {

    private final String basePackageName;
    private final ContextLogger logger;

    public JavaAnnotationScanner(String basePackageName, ContextLogger logger) {
        this.basePackageName = basePackageName;
        this.logger = logger;
    }

    /**
     * Scan for all classes that are annotated to be application modules or event/message handlers.
     *
     * @param rxVertx             - Vertx instance
     * @param moduleContext       - module context
     * @param annotationProcessor - annotationProcessor
     * @return a single of helper class to carry all scanned result
     */
    public Single<ScanResultHelper> scanForAnnotations(Vertx rxVertx,
                                                       ModuleContext moduleContext,
                                                       AnnotationProcessor annotationProcessor) {
        Single<Map<Class, List<Class>>> eventHandlersMap =
                findEventHandlerClasses(rxVertx, moduleContext, annotationProcessor);
        Single<Map<Class, List<Class>>> modulesMap =
                findApplicationModuleClasses(rxVertx, moduleContext, annotationProcessor);
        // Scan to find message handlers
        Single<Map<Class, List<Class>>> messageHandlersMap =
                findMessageHandlerClasses(rxVertx, moduleContext, annotationProcessor);
        //Scan for common event handler info
        Single<Map<Class, CommonEventHandlerHelper>> commonHelperMap = getCommonEventHandlerHelper(
                rxVertx, moduleContext, annotationProcessor);

        return Single.zip(eventHandlersMap, modulesMap, messageHandlersMap, commonHelperMap,
                (events, modules, messages, commonHelper) ->
                        new ScanResultHelper()
                                .withEventHandlersMap(events)
                                .withModulesMap(modules)
                                .withMessageHandlersMap(messages)
                                .withCommonHandlerInfo(commonHelper));
    }

    private Single<Map<Class, List<Class>>> findEventHandlerClasses(Vertx rxVertx,
                                                                    ModuleContext moduleContext,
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

        logger.debug("Scanning for event handlers");
        return annotationProcessor.findAnnotatedClasses(rxVertx, moduleContext.getJar(),
                basePackageName, TLHandler.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> logger.error("Encountered issues while scanning for handlers", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    private Single<Map<Class, List<Class>>> findApplicationModuleClasses(Vertx rxVertx,
                                                                         ModuleContext moduleContext,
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
    private Single<Map<Class, List<Class>>> findMessageHandlerClasses(Vertx rxVertx,
                                                                      ModuleContext moduleContext,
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
     * Builds common event handler info with a map of classes.
     *
     * @param rxVertx             - Vertx module object
     * @param moduleContext       - module context
     * @param annotationProcessor - annotationProcessor
     * @return Map of aplication verticle with the common evnet info
     */
    private Single<Map<Class, CommonEventHandlerHelper>> getCommonEventHandlerHelper(
            Vertx rxVertx,
            ModuleContext moduleContext,
            AnnotationProcessor annotationProcessor) {

        Single<Map<TransitionKey, Object>> conditionsMap = buildTransitionMap(rxVertx, moduleContext,
                annotationProcessor, TLConditionHandler.class, getConditionKeyFunction());
        Single<Map<TransitionKey, Object>> transitionsMap = buildTransitionMap(rxVertx, moduleContext,
                annotationProcessor, TLTransitionEventHandler.class, getTransitionKeyFunction());
        return Single.zip(conditionsMap, transitionsMap, (conditions, transitions) -> new CommonEventHandlerHelper()
                .withTransitions(transitions)
                .withConditions(conditions))
                .map(commonHelper -> Map.of(DnpApplicationVerticleDelegateRx.class, commonHelper));
    }

    /**
     * Scans classes for annotated handlers and builds a map of everything found.
     *
     * @param rxVertx             Vertx module object
     * @param moduleContext       module context
     * @param annotationProcessor Scans annotations
     * @param annotation          Type of annotation to process
     * @param keyFunction         create a key for the handler
     * @return Map of handlers
     */
    private Single<Map<TransitionKey, Object>> buildTransitionMap(Vertx rxVertx,
                                                                  ModuleContext moduleContext,
                                                                  AnnotationProcessor annotationProcessor,
                                                                  Class<? extends Annotation> annotation,
                                                                  Function<Class, TransitionKey> keyFunction) {
        return annotationProcessor
                .findAnnotatedClasses(rxVertx, moduleContext.getJar(), basePackageName, annotation)
                .map(classes -> classes.stream()
                        .collect(Collectors.toMap(keyFunction,
                                transition -> Try.of(() -> transition.getDeclaredConstructor().newInstance())
                                        .getOrElseGet(Try::failure))))
                .map(annotationMap -> {
                    annotationMap.entrySet().stream()
                            .filter(entry -> entry.getValue().getClass().isAssignableFrom(Try.class))
                            .map(Map.Entry::getKey)
                            .forEach(key -> logger.error("Annotated class with params " + key
                                    + " could not be instantiated. There needs to be a public default constructor."));
                    annotationMap.values().removeIf(value -> value.getClass().isAssignableFrom(Try.class));
                    return annotationMap;
                })
                .doOnError(err -> logger.error("Encountered issues while scanning for annotated classes", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    /**
     * Gets the function necessary to populate the key for a map of condition handlers.
     *
     * @return key function
     */
    private Function<Class, TransitionKey> getConditionKeyFunction() {
        return annotatedClass -> AnnotationProcessor
                .getAnnotation(annotatedClass, TLConditionHandler.class)
                .map(handler -> new TransitionKey(handler.fromState(),
                        handler.toState(), handler.objectType())).get();
    }

    /**
     * Gets the function necessary to populate the key for a map of transition handlers.
     *
     * @return key function
     */
    private Function<Class, TransitionKey> getTransitionKeyFunction() {
        return annotatedClass -> AnnotationProcessor
                .getAnnotation(annotatedClass, TLTransitionEventHandler.class)
                .map(handler -> new TransitionKey(handler.fromState(),
                        handler.toState(), handler.objectType())).get();
    }
}
