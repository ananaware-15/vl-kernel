package com.tracelink.dnp.sdk.handlers.conditions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.JavaScriptCondTransEntity;
import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

public class DnpConditionProcessorJs {

    private static final String EVAL_COND_FUNC = "evaluateCondition";
    private static final List<String> DEFAULT_EXPORTS = Lists.newArrayList(EVAL_COND_FUNC);

    private final ApplicationCoordinator coordinator;
    private final JavaScriptCondTransEntity entity;
    private final JsConditionHandlerEntity handler;

    /**
     * Construct DnpConditionProcessorJs.
     *
     * @param moduleContext        - Module context
     * @param conditionHandlerInfo - Handler information
     * @param coordinator          - Application coordinator
     * @param poolSupplier         - Context pool supplier
     */
    public DnpConditionProcessorJs(ModuleContext moduleContext,
                                   ConditionEventHandlerInfo conditionHandlerInfo,
                                   ApplicationCoordinator coordinator,
                                   Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {

        this.coordinator = coordinator;
        if (Objects.nonNull(coordinator)) {
            entity = new JavaScriptCondTransEntity(moduleContext, conditionHandlerInfo, DEFAULT_EXPORTS);
        } else {
            entity = null;
        }

        String location = StringUtils
                .joinWith("/", moduleContext.getDeployedAt(), conditionHandlerInfo.getHandler());
        this.handler = new JsConditionHandlerEntity(location, conditionHandlerInfo, poolSupplier);
    }

    /**
     * Handle condition event.
     *
     * @param context - DNP context
     * @param event   - Condition event
     * @return Condition evaluate result
     */
    public Single<Boolean> handleEvent(DnpContextJs context, CommonConditionV1 event) {
        if (Objects.nonNull(entity)) {
            return coordinator.executeEntity(entity, context, 0L, EVAL_COND_FUNC, context, event);
        } else {
            return handler.evaluateCondition(context, event);
        }
    }

    public JsEntity getEntity() {
        return handler;
    }
}
