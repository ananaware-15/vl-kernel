/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.transitions;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.handlers.transitions.TLTransition;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionresponsev1.Data;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.ApplicationVerticleType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.utils.TransitionKey;

import java.util.HashMap;
import java.util.Map;

import io.reactivex.Single;

/**
 * Handles delegation of transition events triggered by state changes in worldview.
 */
@TLHandler(
        input = "common:transition:v1",
        output = "common:transition-response:v1"
)
public class CommonTransitionEventHandler
        extends DnpEventHandlerRx<CommonTransitionV1, CommonTransitionResponseV1> {

    private final ModuleContext moduleContext;
    private final Map<TransitionKey, Object> transitionMap;
    private final CommonTransitionEventHandlerHelper helper;

    /**
     * Instantiates a new Common transition event handler.
     */
    public CommonTransitionEventHandler() {
        transitionMap = new HashMap<>();
        moduleContext = null;
        helper = new CommonTransitionEventHandlerHelperRx(moduleContext, transitionMap);
    }

    /**
     * Instantiates a new Common transition event handler.
     *
     * @param moduleContext Module information
     * @param transitionMap the transition map
     * @param type          DnpJs or DnpRx
     */
    public CommonTransitionEventHandler(ModuleContext moduleContext,
                                        Map<TransitionKey, Object> transitionMap,
                                        ApplicationVerticleType type) {
        this.moduleContext = moduleContext;
        this.transitionMap = transitionMap;
        this.helper = type == ApplicationVerticleType.DnpJs
                ? new CommonTransitionEventHandlerHelperJs(moduleContext, transitionMap)
                : new CommonTransitionEventHandlerHelperRx(moduleContext, transitionMap);
    }

    @Override
    public Single<CommonTransitionResponseV1> processEvent(DnpContextRx context, CommonTransitionV1 event) {
        return Single.just(event)
                .map(requestEvent -> {
                    context.log().debug("Workflow: CommonTransitionEventHandler got invoked");
                    return getTransitionKey(event);
                })
                .flatMap(transitionKey -> {
                    Single<Boolean> result = Single.just(true);
                    context.log().debug("Workflow: CommonTransitionEventHandler Before checking Map");
                    if (transitionMap.containsKey(transitionKey)) {
                        result = helper.handleTransition(context, transitionKey, event);
                    } else {
                        context.log().debug("Workflow: transition map does not contain key: {}",
                                transitionKey.toString());
                    }
                    return result;
                })
                .map(evaluation -> new CommonTransitionResponseV1()
                        .withData(new Data().withIsTransitionSuccess(evaluation)));

    }

    /**
     * Uses data from the transition request to form a key that only one handler will recognize.
     *
     * @param event transition data
     * @return key to identify proper handler
     */
    private TransitionKey getTransitionKey(CommonTransitionV1 event) {
        return new TransitionKey(event.getData().getFromState().getBaseState(),
                event.getData().getToState().getBaseState(), event.getData().getObjectType());
    }

    private abstract static class CommonTransitionEventHandlerHelper {
        protected final ModuleContext moduleContext;
        protected final Map<TransitionKey, Object> transitionMap;

        public CommonTransitionEventHandlerHelper(ModuleContext moduleContext,
                                                  Map<TransitionKey, Object> transitionMap) {
            this.moduleContext = moduleContext;
            this.transitionMap = transitionMap;
        }

        public abstract Single<Boolean> handleTransition(DnpContextRx context, TransitionKey key,
                                                         CommonTransitionV1 event);
    }

    private static class CommonTransitionEventHandlerHelperRx extends CommonTransitionEventHandlerHelper {

        public CommonTransitionEventHandlerHelperRx(ModuleContext moduleContext,
                                                    Map<TransitionKey, Object> transitionMap) {
            super(moduleContext, transitionMap);
        }

        @Override
        public Single<Boolean> handleTransition(DnpContextRx context, TransitionKey key, CommonTransitionV1 event) {
            context.log().debug("Workflow: CommonTransitionEventHandlerRx Map contains key");
            TLTransition transition = (TLTransition) transitionMap.get(key);
            return transition.triggerTransition(context, event);
        }
    }

    private static class CommonTransitionEventHandlerHelperJs extends CommonTransitionEventHandlerHelper {

        public CommonTransitionEventHandlerHelperJs(ModuleContext moduleContext,
                                                    Map<TransitionKey, Object> transitionMap) {
            super(moduleContext, transitionMap);
        }

        @Override
        public Single<Boolean> handleTransition(DnpContextRx context, TransitionKey key, CommonTransitionV1 event) {
            context.log().debug("Workflow: CommonTransitionEventHandlerJs Map contains key");
            JsTransitionActionHandlerEntity handler = (JsTransitionActionHandlerEntity) transitionMap.get(key);
            return handler.triggerTransition(new DnpContextJs(context, moduleContext), event);
        }
    }
}
