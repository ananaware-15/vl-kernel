/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.conditions;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.conditions.TLCondition;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionresponsev1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.JsConditionHandler;
import com.tracelink.dnp.sdk.graal.JsConditionHandlerRepo;
import com.tracelink.dnp.sdk.utils.TransitionKey;

import java.util.HashMap;
import java.util.Map;

import io.reactivex.Single;

/**
 * Handles condition events for passing or failing transitions based on condition evaluation.
 */
@TLHandler(
        input = "common:condition:v1",
        output = "common:condition-response:v1"
)
public class CommonConditionEventHandler extends DnpEventHandlerRx<CommonConditionV1, CommonConditionResponseV1> {

    ModuleContext moduleContext;
    Map<TransitionKey, Object> conditionMap;

    /**
     * Default Constructor.
     */
    public CommonConditionEventHandler() {
        conditionMap = new HashMap<>();
    }


    /**
     * Instantiates a new Common condition event handler.
     *
     * @param moduleContext Module information
     * @param conditionMap  the condition map
     */
    public CommonConditionEventHandler(ModuleContext moduleContext,
                                       Map<TransitionKey, Object> conditionMap) {
        this.moduleContext = moduleContext;
        this.conditionMap = conditionMap;
    }

    @Override
    public Single<CommonConditionResponseV1> processEvent(DnpContextRx context, CommonConditionV1 event) {
        return Single.just(event)
                .map(requestEvent -> {
                    context.log().debug("Workflow: CommonConditionEventHandler got invoked");
                    return getConditionKey(event);
                })
                .flatMap(conditionKey -> {
                    Single<Boolean> result = Single.just(true);
                    context.log().debug("Workflow: CommonConditionEventHandler Before checking Map");
                    if (conditionMap.containsKey(conditionKey)) {
                        context.log().debug("Workflow: CommonConditionEventHandler Map contains key");
                        TLCondition condition = (TLCondition) conditionMap.get(conditionKey);
                        result = condition.evaluateCondition(context, event);
                    } else if (JsConditionHandlerRepo.getJsConditionHandlers().containsKey(conditionKey)) {
                        context.log().debug("Workflow: JsConditionHandlerRepo Map contains key");
                        JsConditionHandler handler = JsConditionHandlerRepo.getJsConditionHandler(conditionKey);
                        result = handler.evaluateCondition(new DnpContextJs(context, moduleContext), event);
                    }
                    return result;
                })
                .map(evaluation -> new CommonConditionResponseV1()
                        .withData(new Data().withIsConditionSuccess(evaluation)));

    }

    private TransitionKey getConditionKey(CommonConditionV1 event) {
        return new TransitionKey(event.getData().getFromState().getBaseState(),
                event.getData().getToState().getBaseState(), event.getData().getObjectType());
    }
}
