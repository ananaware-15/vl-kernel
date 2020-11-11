/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.transitions;

import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.utils.JsUtils;

import java.lang.annotation.Annotation;

import io.reactivex.Single;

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
     */
    public JsTransitionActionHandler(String sourceCodeLocation,
                                     TransitionEventHandlerInfo transitionHandlerInfo,
                                     GraalContextPool graalContextPool) {
        super(sourceCodeLocation);
        this.transitionHandlerInfo = transitionHandlerInfo;
        this.graalContextPool = graalContextPool;
        this.annotationData = new TLTransitionEventHandler() {

            @Override
            public Class<? extends Annotation> annotationType() {
                return null;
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
                return transitionHandlerInfo.getObjectType().get(0);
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
    public Single<Boolean> triggerTransition(DnpContextJs context, CommonTransitionV1 transition) {
        return execute(graalContextPool, context, "triggerTransition", context,
                JsUtils.wrapAnyObjectForJavaScript(transition)).toSingle().map(Boolean::valueOf);
    }
}
