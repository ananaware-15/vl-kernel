/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.conditions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.function.Function;

/**
 * Implemented by a javascript class that handles condition checking.
 */
public class JsConditionHandlerEntity extends JsEntity {
    private static final String EVAL_COND_FUNC = "evaluateCondition";
    private static final List<String> DEFAULT_FUNC_EXPORTS = Lists.newArrayList(EVAL_COND_FUNC);

    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

    /**
     * Instantiates a new Js condition handler.
     *
     * @param sourceCodeLocation   the source code location
     * @param conditionHandlerInfo the condition handler info
     * @param poolSupplier         the graal context pool
     */
    public JsConditionHandlerEntity(String sourceCodeLocation,
                                    ConditionEventHandlerInfo conditionHandlerInfo,
                                    Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        super(createName(conditionHandlerInfo), sourceCodeLocation, DEFAULT_FUNC_EXPORTS);
        this.poolSupplier = poolSupplier;
    }

    /**
     * Performs operations involving a condition for JS.
     *
     * @param context DNP Context
     * @param condition condition details
     * @return true if the condition is valid
     */
    public Single<Boolean> evaluateCondition(DnpContextJs context, CommonConditionV1 condition) {
        return Single.just(getName())
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, context, EVAL_COND_FUNC, context, condition))
                .map(Boolean::valueOf);
    }

    private static String createName(ConditionEventHandlerInfo conditionHandlerInfo) {
        return StringUtils.joinWith(":",
                conditionHandlerInfo.getFromState(),
                conditionHandlerInfo.toString(),
                conditionHandlerInfo.getObjectType());
    }
}
