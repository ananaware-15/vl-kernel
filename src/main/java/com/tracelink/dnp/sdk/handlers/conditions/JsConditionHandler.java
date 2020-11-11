/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.conditions;

import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.utils.JsUtils;

import java.lang.annotation.Annotation;

import io.reactivex.Single;

/**
 * Implemented by a javascript class that handles condition checking.
 */
public class JsConditionHandler extends JsEntity {
    private final ConditionEventHandlerInfo conditionHandlerInfo;
    private final GraalContextPool graalContextPool;
    private final TLConditionHandler annotationData;

    /**
     * Instantiates a new Js condition handler.
     *
     * @param sourceCodeLocation   the source code location
     * @param conditionHandlerInfo the condition handler info
     * @param graalContextPool     the graal context pool
     */
    public JsConditionHandler(String sourceCodeLocation,
                              ConditionEventHandlerInfo conditionHandlerInfo,
                              GraalContextPool graalContextPool) {
        super(sourceCodeLocation);
        this.conditionHandlerInfo = conditionHandlerInfo;
        this.graalContextPool = graalContextPool;
        this.annotationData = new TLConditionHandler() {

            @Override
            public Class<? extends Annotation> annotationType() {
                return null;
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
                return conditionHandlerInfo.getObjectType().get(0);
            }

            @Override
            public String[] uses() {
                return new String[0];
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
     * Performs operations involving a condition for JS.
     *
     * @param context DNP Context
     * @param condition condition details
     * @return true if the condition is valid
     */
    public Single<Boolean> evaluateCondition(DnpContextJs context, CommonConditionV1 condition) {
        return execute(graalContextPool, context, "evaluateCondition", context,
                JsUtils.wrapAnyObjectForJavaScript(condition)).toSingle().map(Boolean::valueOf);
    }
}
