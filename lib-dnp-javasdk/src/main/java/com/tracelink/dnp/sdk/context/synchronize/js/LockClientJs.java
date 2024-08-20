package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.models.js.JsTimeUnit;
import com.tracelink.dnp.sdk.models.js.JsVoid;
import io.reactivex.Completable;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.api.context.synchronize.rx.LockClientRx.DEFAULT_LEASE_TIME;
import static com.tracelink.dnp.api.context.synchronize.rx.LockClientRx.DEFAULT_TIME_UNIT;
import static com.tracelink.dnp.api.context.synchronize.rx.LockClientRx.DEFAULT_WAIT_TIME;

@JsClass(displayName = "LockClient")
public class LockClientJs {

    private final LockClientRx delegate;
    private final PolyglotInterop interop;

    /**
     * Construct LockClientJs.
     *
     * @param delegate - LockClientRx delegate
     * @param interop  - Polyglot interop
     */
    public LockClientJs(LockClientRx delegate, PolyglotInterop interop) {
        this.delegate = delegate;
        this.interop = interop;
    }

    /**
     * Try to acquire the lock using the default timeout and lease time.
     *
     * @return On success the current lock; otherwise error
     */
    @JsFunction(description = "Try to acquire the lock using the default timeout and lease time",
            parameters = {},
            returnType = @JsReturnType(type = Promise.class,
                    genericType = LockClientJs.class,
                    description = "On success the current lock; otherwise error"))
    @HostAccess.Export
    public Value tryAcquire() {
        return tryAcquire(DEFAULT_WAIT_TIME, DEFAULT_LEASE_TIME, DEFAULT_TIME_UNIT.name());
    }

    /**
     * Try to acquire the lock with the default lease time.
     *
     * @param waitTime     - Amount of time to wait for the lock if not immediately available
     * @param waitTimeUnit - Wait time units
     * @return On success the current lock; otherwise error
     */
    @JsFunction(description = "Try to acquire the lock with the default lease time",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "waitTime",
                            description = "Amount of time to wait for the lock if not immediately available"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "waitTimeUnit",
                            description = "Wait time units")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = LockClientJs.class,
                    description = "On success the current lock; otherwise error"))
    @HostAccess.Export
    public Value tryAcquire(long waitTime, String waitTimeUnit) {
        TimeUnit timeUnit = JsTimeUnit.convert(waitTimeUnit);
        long leaseTIme = timeUnit.convert(DEFAULT_LEASE_TIME, DEFAULT_TIME_UNIT);
        return tryAcquire(waitTime, leaseTIme, waitTimeUnit);
    }

    /**
     * Try to acquire the lock.
     *
     * @param waitTime  - Amount of time to wait for the lock if not immediately available
     * @param leaseTime - Amount of time to lease the lock, before it is automatically released
     * @param timeUnits - Wait and lease time units
     * @return On success the current lock; otherwise error
     */
    @JsFunction(description = "Try to acquire the lock",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "waitTime",
                            description = "Amount of time to wait for the lock if not immediately available"),
                    @JsParameter(type = Long.class,
                            name = "leaseTime",
                            description = "Amount of time to lease the lock, before it is automatically released"),
                    @JsParameter(type = JsTimeUnit.class,
                            name = "timeUnits",
                            description = "Wait and lease time units")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = LockClientJs.class,
                    description = "On success the current lock; otherwise error"))
    @HostAccess.Export
    public Value tryAcquire(long waitTime, long leaseTime, String timeUnits) {
        var result = delegate.tryAcquire(waitTime, leaseTime, JsTimeUnit.convert(timeUnits))
                .map(ign -> this);
        return interop.toAsyncAny(result);
    }

    /**
     * Release the lock.
     *
     * @return Promise
     */
    @JsFunction(description = "Release the lock",
            parameters = {},
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsVoid.class,
                    description = "An empty promise that completes when the lock release has finished"))
    @HostAccess.Export
    public Value release() {
        Completable result = delegate.release();
        return interop.toAsyncEmpty(result);
    }
}
