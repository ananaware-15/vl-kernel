package com.tracelink.dnp.sdk.handlers.conditions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.handlers.JavaScriptCondTransEntity;
import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import io.reactivex.Single;

import java.util.List;

public class DnpConditionProcessorJs {

    private static final String EVAL_COND_FUNC = "evaluateCondition";
    private static final List<String> DEFAULT_EXPORTS = Lists.newArrayList(EVAL_COND_FUNC);

    private final ApplicationCoordinator coordinator;
    private final JavaScriptCondTransEntity entity;

    /**
     * Construct DnpConditionProcessorJs.
     *
     * @param moduleContext        - Module context
     * @param conditionHandlerInfo - Handler information
     * @param coordinator          - Application coordinator
     */
    public DnpConditionProcessorJs(ModuleContext moduleContext,
                                   ConditionEventHandlerInfo conditionHandlerInfo,
                                   ApplicationCoordinator coordinator) {

        this.coordinator = coordinator;
        this.entity = new JavaScriptCondTransEntity(moduleContext, conditionHandlerInfo, DEFAULT_EXPORTS);
    }

    /**
     * Handle condition event.
     *
     * @param context - DNP context
     * @param event   - Condition event
     * @return Condition evaluate result
     */
    public Single<Boolean> handleEvent(DnpContextJs context, CommonConditionV1 event) {
        return coordinator.executeEntity(entity, context, 0L, EVAL_COND_FUNC, context, event);
    }
}
