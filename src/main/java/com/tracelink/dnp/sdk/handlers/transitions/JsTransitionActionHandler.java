/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.transitions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.utils.JsUtils;

import io.reactivex.Completable;
import org.apache.commons.lang3.StringUtils;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import io.reactivex.Single;

/**
 * Implemented by a javascript class that handles condition checking.
 */
public class JsTransitionActionHandler extends JsEntity {
    private final TransitionEventHandlerInfo transitionHandlerInfo;
    private final String name;
    private final Function<String, GraalContextPool> poolSupplier;
    private GraalContextPool graalContextPool;
    private final TLTransitionEventHandler annotationData;
    private static final String TRIGGER_FUNC = "triggerTransition";
    private static final List<String> DEFAULT_FUNC_EXPORTS =
            Lists.newArrayList(TRIGGER_FUNC);

    /**
     * Instantiates a new Js condition handler.
     *
     * @param moduleContext         Module information
     * @param sourceCodeLocation    the source code location
     * @param transitionHandlerInfo the condition handler info
     * @param poolSupplier          the graal context pool
     * @param fileMonitor           Detects changes to file and applies them in runtime
     */
    public JsTransitionActionHandler(ModuleContext moduleContext,
                                     String sourceCodeLocation,
                                     TransitionEventHandlerInfo transitionHandlerInfo,
                                     Function<String, GraalContextPool> poolSupplier,
                                     FileMonitor fileMonitor) {
        super(sourceCodeLocation, DEFAULT_FUNC_EXPORTS, moduleContext);
        this.name = StringUtils.joinWith(":", transitionHandlerInfo.getFromState(), transitionHandlerInfo.toString(),
                transitionHandlerInfo.getObjectType());
        this.transitionHandlerInfo = transitionHandlerInfo;
        this.poolSupplier = poolSupplier;
        this.graalContextPool = poolSupplier.apply(name);
        ModuleConfigMonitor.register(moduleContext, this::onConfigChange);

        Optional.ofNullable(fileMonitor)
                .ifPresent(fm -> fm.notifyOnUpdate(sourceCodeLocation, this::reloadSourceFile));

        this.annotationData = new TLTransitionEventHandler() {

            @Override
            public Class<? extends Annotation> annotationType() {
                return TLTransitionEventHandler.class;
            }

            @Override
            public String fromState() {
                return transitionHandlerInfo.getFromState();
            }

            @Override
            public String toState() {
                return transitionHandlerInfo.getToState();
            }

            @Override
            public String objectType() {
                return transitionHandlerInfo.getObjectType();
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return transitionHandlerInfo.getEnforcementPoints();
            }
        };
    }

    /**
     * Gets condition handler info.
     *
     * @return the condition handler info
     */
    public TransitionEventHandlerInfo getTransitionHandlerInfo() {
        return transitionHandlerInfo;
    }

    /**
     * Gets graal context pool.
     *
     * @return the graal context pool
     */
    public GraalContextPool getGraalContextPool() {
        return graalContextPool;
    }

    /**
     * Gets annotation data.
     *
     * @return the annotation data
     */
    public TLTransitionEventHandler getAnnotationData() {
        return annotationData;
    }

    /**
     * Updates the context pool from the supplier.
     *
     * @param configMap Configuration
     */
    private Completable onConfigChange(Map<String, Object> configMap) {
        return Completable.fromAction(() -> graalContextPool = poolSupplier.apply(name));
    }

    /**
     * Performs operations involving a transition for JS.
     *
     * @param context DNP Context
     * @param transition transition details
     * @return true if the transition succeeds
     */
    public Single<Boolean> triggerTransition(DnpContextJs context, CommonTransitionV1 transition) {
        return asyncExecute(graalContextPool, context, TRIGGER_FUNC, context,
                JsUtils.wrapAnyObjectForJavaScript(transition)).map(Boolean::valueOf);
    }
}
