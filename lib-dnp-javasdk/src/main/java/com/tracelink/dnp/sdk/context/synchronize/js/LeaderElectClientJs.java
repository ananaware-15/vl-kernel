package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.LeadershipAcquiredEventListener;
import com.tracelink.dnp.api.context.synchronize.LeadershipEventListener;
import com.tracelink.dnp.api.context.synchronize.LeadershipLostEventListener;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.models.js.JsEmptyCallbackToVoid;
import org.graalvm.polyglot.HostAccess;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

@JsClass(displayName = "LeaderElectClient")
public class LeaderElectClientJs implements LeaderElectClient {

    private final LeaderElectClient delegate;
    private final ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;
    private final AtomicBoolean refIncrement = new AtomicBoolean(false);

    public LeaderElectClientJs(LeaderElectClient delegate,
                               ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.delegate = delegate;
        this.contextRef = contextRef;
    }

    /**
     * Add a callback to be notified when this instance becomes the leader.
     *
     * @param electionListener - Callback
     * @return The current LeaderElectClient, for chaining
     */
    @JsFunction(description = "Add a callback to be notified when this instance becomes the leader.",
            parameters = {
                    @JsParameter(type = JsEmptyCallbackToVoid.class,
                            name = "electionListener",
                            description = "Callback")
            },
            returnType = @JsReturnType(type = LeaderElectClientJs.class,
                    description = "The current LeaderElectClient, for chaining"))
    @Override
    @HostAccess.Export
    public LeaderElectClient addElectionListener(ElectionListener electionListener) {
        if (refIncrement.compareAndSet(false, true)) {
            // Only retain once even if multiple listeners are added
            contextRef.retain();
        }

        delegate.addElectionListener(new ElectionListenerJsImpl(electionListener, contextRef));
        return this;
    }

    /**
     * Adds a leadership event listener.
     *
     * @param listener - Leadership event listener.
     * @return The current LeaderElectClient, for chaining
     */
    @Override
    @HostAccess.Export
    public LeaderElectClient addListener(LeadershipEventListener listener) {
        if (refIncrement.compareAndSet(false, true)) {
            // Only retain once even if multiple listeners are added
            contextRef.retain();
        }

        delegate.addListener(new LeadershipEventListenerJsImpl(listener, contextRef));
        return this;
    }

    /**
     * Attempt to become the leader.  Only needs to be done once at startup.
     * If leadership is acquired all registered {@code ElectionListener} callbacks will be called.
     *
     * @return The current LeaderElectClient, for chaining
     */
    @JsFunction(description = "Attempt to become the leader.  Only needs to be done once at startup.  "
            + "If leadership is acquired all registered ElectionListener callbacks will be called.",
            parameters = {},
            returnType = @JsReturnType(type = LeaderElectClientJs.class,
                    description = "The current LeaderElectClient, for chaining"))
    @Override
    @HostAccess.Export
    public LeaderElectClient tryAcquire() {
        delegate.tryAcquire();
        return this;
    }

    /**
     * Get whether this instance is the leader.
     *
     * @return True if this instance is the leader; false otherwise
     */
    @JsFunction(description = "Get whether this instance is the leader.",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class))
    @Override
    @HostAccess.Export
    public boolean isLeader() {
        return delegate.isLeader();
    }

    /**
     * Close the client, giving up leadership if currently the leader.
     */
    @JsFunction(description = "Close the client, giving up leadership if currently the leader.",
            parameters = {},
            returnType = @JsReturnType(type = Void.class))
    @Override
    @HostAccess.Export
    public void close() {
        delegate.close();
        if (refIncrement.compareAndSet(true, false)) {
            contextRef.release();
        }
    }

    private static class ElectionListenerJsImpl implements ElectionListener {
        private final ElectionListener listener;
        private final ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;

        ElectionListenerJsImpl(ElectionListener listener,
                               ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
            this.listener = listener;
            this.contextRef = contextRef;
        }

        @Override
        public void onElected() {
            if (contextRef.isActive()) {
                var context = contextRef.contents();
                context.enter();
                try {
                    listener.onElected();
                } finally {
                    context.leave();
                }
            }
        }
    }

    private static class LeadershipEventListenerJsImpl
            implements LeadershipAcquiredEventListener, LeadershipLostEventListener {

        private final LeadershipEventListener listener;
        private final ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;

        LeadershipEventListenerJsImpl(LeadershipEventListener listener,
                                      ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
            this.listener = listener;
            this.contextRef = contextRef;
        }

        @Override
        public void onAcquired(String name) {
            if (listener instanceof LeadershipAcquiredEventListener) {
                LeadershipAcquiredEventListener eventListener = (LeadershipAcquiredEventListener) listener;
                invokeCallback(name, eventListener::onAcquired);
            }
        }

        @Override
        public void onLost(String name) {
            if (listener instanceof LeadershipLostEventListener) {
                LeadershipLostEventListener eventListener = (LeadershipLostEventListener) listener;
                invokeCallback(name, eventListener::onLost);
            }
        }

        private void invokeCallback(String name, Consumer<String> callback) {
            if (contextRef.isActive()) {
                var context = contextRef.contents();
                context.enter();
                try {
                    callback.accept(name);
                } finally {
                    context.leave();
                }
            }

        }
    }
}
