/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.conditions;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionresponsev1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;

import java.util.Map;

import io.reactivex.Single;

/**
 * Handles condition events for passing or failing transitions based on condition evaluation.
 */
@TLHandler(
        input = "common:condition:v1",
        output = "common:condition-response:v1"
)
public class TLConditionEventHandler extends DnpEventHandlerRx<CommonConditionV1, CommonConditionResponseV1> {

    Map<ConditionKey, Object> conditionMap;

    /**
     * Default Constructor.
     */
    public TLConditionEventHandler() {
    }


    public TLConditionEventHandler(Map<ConditionKey, Object> conditionMap) {
        this.conditionMap = conditionMap;
    }

    @Override
    public Single<CommonConditionResponseV1> processEvent(DnpContextRx context, CommonConditionV1 event) {
        return getConditionFromMap(event)
                .map( object-> object )
                .evaluateCondition(context, event)
                .map(evaluation -> new CommonConditionResponseV1().withData(new Data().withIsConditionSuccess(evaluation)));
    }

    private Single<Object> getConditionFromMap(CommonConditionV1 event) {
        ConditionKey key = new ConditionKey(event.getData().getFromState().getBaseState(),
                event.getData().getToState().getBaseState(), event.getData().getObjectType());
        Object condition = conditionMap.getOrDefault(key, new Object());
        return Single.just(condition);
    }
}
