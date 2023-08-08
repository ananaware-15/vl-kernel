package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import io.reactivex.Completable;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "LockClient")
public class LockClientJs {

    private final LockClientRx delegate;
    private final JsJava jsJava;

    /**
     * Construct LockClientJs.
     *
     * @param delegate - LockClientRx delegate
     * @param jsJava   - JsJava instance
     */
    public LockClientJs(LockClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Try to acquire the lock using the default timeout.
     *
     * @return On success the current lock; otherwise error
     */
    @JsFunction(description = "Try to acquire the lock using the default timeout",
            parameters = {},
            returnType = @JsReturnType(type = JsPromise.class,
                    genericType = LockClientJs.class,
                    description = "On success the current lock; otherwise error"))
    @HostAccess.Export
    public Value tryAcquire() {
        return tryAcquire(LockClientRx.DEFAULT_WAIT_TIME, LockClientRx.DEFAULT_WAIT_TIME_UNIT.name());
    }

    /**
     * Try to acquire the lock.
     *
     * @param waitTime      - Amount of time to wait for the lock if not immediately available
     * @param waitTimeUnits - Wait time units
     * @return On success the current lock; otherwise error
     */
    @JsFunction(description = "Try to acquire the lock",
            parameters = {
                    @JsParameter(type = Integer.class,
                            name = "waitTime",
                            description = "Amount of time to wait for the lock if not immediately available"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "waitTimeUnits",
                            description = "Wait time units")
            },
            returnType = @JsReturnType(type = JsPromise.class,
                    genericType = LockClientJs.class,
                    description = "On success the current lock; otherwise error"))
    @HostAccess.Export
    public Value tryAcquire(int waitTime, String waitTimeUnits) {
        var result = delegate.tryAcquire(waitTime, JsTimeUnit.convert(waitTimeUnits))
                .map(ign -> this);
        return jsJava.toPromise(result);
    }

    /**
     * Release the lock.
     */
    @JsFunction(description = "Release the lock",
            parameters = {},
            returnType = @JsReturnType(type = JsPromise.class,
                    description = "An empty promise that completes when the lock release has finished"))
    @HostAccess.Export
    public Value release() {
        Completable result = delegate.release();
        return jsJava.toCompletable(result);
    }
}
