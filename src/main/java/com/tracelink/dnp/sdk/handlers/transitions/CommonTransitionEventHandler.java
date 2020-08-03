/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.transitions;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.conditions.TLCondition;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.handlers.transitions.TLTransition;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionresponsev1.Data;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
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
public class CommonTransitionEventHandler extends DnpEventHandlerRx<CommonTransitionV1, CommonTransitionResponseV1> {
    private Map<TransitionKey, Object> transitionMap;

    /**
     * Instantiates a new Common transition event handler.
     */
    public CommonTransitionEventHandler() {
        transitionMap = new HashMap<>();
    }

    /**
     * Instantiates a new Common transition event handler.
     *
     * @param transitionMap the transition map
     */
    public CommonTransitionEventHandler(Map<TransitionKey, Object> transitionMap) {
        this.transitionMap = transitionMap;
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
                        context.log().debug("Workflow: CommonTransitionEventHandler Map contains key");
                        TLTransition transition = (TLTransition) transitionMap.get(transitionKey);
                        result = transition.triggerTransition(context, event);
                    }
                    return result;
                })
                .map(evaluation -> new CommonTransitionResponseV1()
                        .withData(new Data().withIsTransitionSuccess(evaluation)));

    }

    private TransitionKey getTransitionKey(CommonTransitionV1 event) {
        return new TransitionKey(event.getData().getFromState().getBaseState(),
                event.getData().getToState().getBaseState(), event.getData().getObjectType());
    }
}
