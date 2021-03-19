/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.conditions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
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
public class JsConditionHandler extends JsEntity {
    private final ConditionEventHandlerInfo conditionHandlerInfo;
    private final String name;
    private final Function<String, GraalContextPool> poolSupplier;
    private GraalContextPool graalContextPool;
    private final TLConditionHandler annotationData;
    private static final String EVAL_COND_FUNC = "evaluateCondition";
    private static final List<String> DEFAULT_FUNC_EXPORTS =
            Lists.newArrayList(EVAL_COND_FUNC);

    /**
     * Instantiates a new Js condition handler.
     *
     * @param moduleContext        Module information
     * @param sourceCodeLocation   the source code location
     * @param conditionHandlerInfo the condition handler info
     * @param poolSupplier         the graal context pool
     * @param fileMonitor          Detects changes to file and applies them in runtime
     */
    public JsConditionHandler(ModuleContext moduleContext,
                              String sourceCodeLocation,
                              ConditionEventHandlerInfo conditionHandlerInfo,
                              Function<String, GraalContextPool> poolSupplier,
                              FileMonitor fileMonitor) {
        super(sourceCodeLocation, DEFAULT_FUNC_EXPORTS, moduleContext);
        this.name = StringUtils.joinWith(":", conditionHandlerInfo.getFromState(), conditionHandlerInfo.toString(),
                conditionHandlerInfo.getObjectType());
        this.conditionHandlerInfo = conditionHandlerInfo;
        this.poolSupplier = poolSupplier;
        this.graalContextPool = poolSupplier.apply(name);
        ModuleConfigMonitor.register(moduleContext, this::onConfigChange);

        Optional.ofNullable(fileMonitor)
                .ifPresent(fm -> fm.notifyOnUpdate(sourceCodeLocation, this::reloadSourceFile));

        this.annotationData = new TLConditionHandler() {

            @Override
            public Class<? extends Annotation> annotationType() {
                return TLConditionHandler.class;
            }

            @Override
            public String fromState() {
                return conditionHandlerInfo.getFromState();
            }

            @Override
            public String toState() {
                return conditionHandlerInfo.getToState();
            }

            @Override
            public String objectType() {
                return conditionHandlerInfo.getObjectType();
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return conditionHandlerInfo.getEnforcementPoints();
            }
        };
    }

    /**
     * Gets condition handler info.
     *
     * @return the condition handler info
     */
    public ConditionEventHandlerInfo getConditionHandlerInfo() {
        return conditionHandlerInfo;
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
    public TLConditionHandler getAnnotationData() {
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
     * Performs operations involving a condition for JS.
     *
     * @param context DNP Context
     * @param condition condition details
     * @return true if the condition is valid
     */
    public Single<Boolean> evaluateCondition(DnpContextJs context, CommonConditionV1 condition) {
        return asyncExecute(graalContextPool, context, EVAL_COND_FUNC, context,
                JsUtils.wrapAnyObjectForJavaScript(condition)).map(Boolean::valueOf);
    }
}
