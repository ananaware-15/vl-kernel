package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.LeadershipAcquiredEventListener;
import com.tracelink.dnp.api.context.synchronize.LeadershipLostEventListener;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "LeadershipEventListener")
class LeadershipEventListenerJsImpl
        implements LeadershipAcquiredEventListener, LeadershipLostEventListener {

    private final Value listener;
    private final ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;

    LeadershipEventListenerJsImpl(Value listener,
                                  ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.listener = listener;
        this.contextRef = contextRef;
    }

    @JsFunction(description = "Callback for when leadership is acquired",
            parameters = {
                    @JsParameter(name = "name", type = String.class, description = "Leader name")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void onAcquired(String name) {
        invokeCallback(name, "onAcquired");
    }

    @JsFunction(description = "Callback for when leadership is lost",
            parameters = {
                    @JsParameter(name = "name", type = String.class, description = "Leader name")
            },
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void onLost(String name) {
        invokeCallback(name, "onLost");
    }

    private void invokeCallback(String name, String callbackName) {
        if (contextRef.isActive() && listener.hasMember(callbackName)) {
            var context = contextRef.contents();
            context.enter();
            try {
                listener.getMember(callbackName).execute(name);
            } finally {
                context.leave();
            }
        }
    }
}
