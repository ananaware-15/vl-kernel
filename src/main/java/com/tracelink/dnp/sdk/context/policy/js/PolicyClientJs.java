package com.tracelink.dnp.sdk.context.policy.js;

import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJs.CreatePromiseFunction;
import com.tracelink.dnp.sdk.context.js.JsPromiseBoolean;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class PolicyClientJs {

    private final PolicyClientRx delegate;
    private final CreatePromiseFunction createPromiseFunction;

    public PolicyClientJs(PolicyClientRx delegate, CreatePromiseFunction createPromiseFunction) {
        this.delegate = delegate;
        this.createPromiseFunction = createPromiseFunction;
    }

    /**
     * Verify policy.
     *
     * @param policyName - Name of policy to verify
     * @return A promise of the response
     */
    @HostAccess.Export
    public Value verify(String policyName) {
        Single<Boolean> result = delegate.verify(policyName);
        return createPromise(result);
    }

    /**
     * Verify policy.
     *
     * @param policyName - Name of policy to verify
     * @param jsonObject - Additional information
     * @return A promise of the response
     */
    @HostAccess.Export
    public Value verify(String policyName, JsonObject jsonObject) {
        Single<Boolean> result = delegate.verify(policyName, jsonObject);
        return createPromise(result);
    }

    /**
     * Verify policy, called natively by Java.
     *
     * @param policyName - Name of policy to verify
     * @return Result of the verification
     */
    public Single<Boolean> nativeVerify(String policyName) {
        return delegate.verify(policyName);
    }

    /**
     * Verify policy, called natively by Java.
     *
     * @param policyName - Name of policy to verify
     * @param jsonObject - Additional information
     * @return Result of the verification
     */
    public Single<Boolean> nativeVerify(String policyName, JsonObject jsonObject) {
        return delegate.verify(policyName, jsonObject);
    }

    private Value createPromise(Single<Boolean> result) {
        JsPromise executor = new JsPromiseBoolean(result);
        return createPromiseFunction.create(executor);
    }
}
