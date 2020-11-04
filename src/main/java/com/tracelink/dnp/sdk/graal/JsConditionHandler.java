/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;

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
     * @param annotationData       the annotation data
     */
    public JsConditionHandler(String sourceCodeLocation,
                              ConditionEventHandlerInfo conditionHandlerInfo,
                              GraalContextPool graalContextPool,
                              TLConditionHandler annotationData) {
        super(sourceCodeLocation);
        this.conditionHandlerInfo = conditionHandlerInfo;
        this.graalContextPool = graalContextPool;
        this.annotationData = annotationData;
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
    public boolean evaluateCondition(DnpContextJs context, TLObject condition) {
        return true;
    }
}
