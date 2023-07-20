package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.js.JsEmptyCallbackToVoid;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "LeaderElectClient")
public class LeaderElectClientJs implements LeaderElectClient {

    private final LeaderElectClient delegate;

    public LeaderElectClientJs(LeaderElectClient delegate) {
        this.delegate = delegate;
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
        delegate.addElectionListener(electionListener);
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
    }
}
