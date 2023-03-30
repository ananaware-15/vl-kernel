package com.tracelink.dnp.sdk.handlers.transitions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.JavaScriptCondTransEntity;
import com.tracelink.dnp.sdk.models.moduledef.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

public class DnpTransitionProcessorJs {

    private static final String TRIGGER_FUNC = "triggerTransition";
    private static final List<String> DEFAULT_EXPORTS = Lists.newArrayList(TRIGGER_FUNC);

    private final ApplicationCoordinator coordinator;
    private final JavaScriptCondTransEntity entity;
    private final JsTransitionActionHandlerEntity handler;

    /**
     * Construct DnpTransitionProcessorJs.
     *
     * @param moduleContext         - Module context
     * @param transitionHandlerInfo - Handler info
     * @param coordinator           - Application coordinator
     * @param poolSupplier          - Context pool supplier
     */
    public DnpTransitionProcessorJs(ModuleContext moduleContext,
                                    TransitionEventHandlerInfo transitionHandlerInfo,
                                    ApplicationCoordinator coordinator,
                                    Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {

        this.coordinator = coordinator;
        if (Objects.nonNull(coordinator)) {
            entity = new JavaScriptCondTransEntity(moduleContext, transitionHandlerInfo, DEFAULT_EXPORTS);
        } else {
            entity = null;
        }

        String location = StringUtils
                .joinWith("/", moduleContext.getDeployedAt(), transitionHandlerInfo.getHandler());
        this.handler = new JsTransitionActionHandlerEntity(location, transitionHandlerInfo, poolSupplier);
    }

    /**
     * Handle transition event.
     *
     * @param context - DNP context
     * @param event   - Transition event
     * @return Transition evaluate result
     */
    public Single<Boolean> handleEvent(DnpContextJs context, CommonTransitionV1 event) {
        if (Objects.nonNull(entity)) {
            return coordinator.executeEntity(entity, context, 0L, TRIGGER_FUNC, context, event);
        } else {
            return handler.triggerTransition(context, event);
        }
    }

    public JsEntity getEntity() {
        return handler;
    }
}
