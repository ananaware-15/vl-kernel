package com.tracelink.dnp.sdk.handlers.transitions;

import com.google.common.collect.Lists;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.handlers.JavaScriptCondTransEntity;
import com.tracelink.dnp.sdk.models.moduledef.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import io.reactivex.Single;

import java.util.List;

public class DnpTransitionProcessorJs {

    private static final String TRIGGER_FUNC = "triggerTransition";
    private static final List<String> DEFAULT_EXPORTS = Lists.newArrayList(TRIGGER_FUNC);

    private final ApplicationCoordinator coordinator;
    private final JavaScriptCondTransEntity entity;

    /**
     * Construct DnpTransitionProcessorJs.
     *
     * @param moduleContext         - Module context
     * @param transitionHandlerInfo - Handler info
     * @param coordinator           - Application coordinator
     */
    public DnpTransitionProcessorJs(ModuleContext moduleContext,
                                    TransitionEventHandlerInfo transitionHandlerInfo,
                                    ApplicationCoordinator coordinator) {

        this.coordinator = coordinator;
        this.entity = new JavaScriptCondTransEntity(moduleContext, transitionHandlerInfo, DEFAULT_EXPORTS);
    }

    /**
     * Handle transition event.
     *
     * @param context - DNP context
     * @param event   - Transition event
     * @return Transition evaluate result
     */
    public Single<Boolean> handleEvent(DnpContextJs context, CommonTransitionV1 event) {
        return coordinator.executeEntity(entity, context, 0L, TRIGGER_FUNC, context, event);
    }
}
