/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;

/**
 * Implemented by a javascript class that handles condition checking.
 */
public class JsTransitionActionHandler extends JsEntity {
    private final TransitionEventHandlerInfo transitionHandlerInfo;
    private final GraalContextPool graalContextPool;
    private final TLTransitionEventHandler annotationData;

    /**
     * Instantiates a new Js condition handler.
     *
     * @param sourceCodeLocation   the source code location
     * @param transitionHandlerInfo the condition handler info
     * @param graalContextPool     the graal context pool
     * @param annotationData       the annotation data
     */
    public JsTransitionActionHandler(String sourceCodeLocation,
                                     TransitionEventHandlerInfo transitionHandlerInfo,
                                     GraalContextPool graalContextPool,
                                     TLTransitionEventHandler annotationData) {
        super(sourceCodeLocation);
        this.transitionHandlerInfo = transitionHandlerInfo;
        this.graalContextPool = graalContextPool;
        this.annotationData = annotationData;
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
     * Performs operations involving a transition for JS.
     *
     * @param context DNP Context
     * @param transition transition details
     * @return true if the transition succeeds
     */
    public boolean triggerTransition(DnpContextJs context, TLObject transition) {
        return true;
    }
}
