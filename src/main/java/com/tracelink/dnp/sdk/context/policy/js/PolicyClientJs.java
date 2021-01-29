package com.tracelink.dnp.sdk.context.policy.js;

import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.context.js.JsPromiseBoolean;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class PolicyClientJs {

    private final PolicyClientRx delegate;
    private final JsJava jsJava;

    public PolicyClientJs(PolicyClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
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
        com.tracelink.dnp.utils.parser.JsonObject tlJsonObject = new
                com.tracelink.dnp.utils.parser.JsonObject(jsonObject.getMap());

        Single<Boolean> result = delegate.verify(policyName, tlJsonObject);
        return createPromise(result);
    }

    /**
     * Get the underlying native Java client.
     *
     * @return Java policy client
     */
    public PolicyClientRx nativeClient() {
        return delegate;
    }

    private Value createPromise(Single<Boolean> result) {
        JsPromise executor = new JsPromiseBoolean(result, jsJava.getModuleContext());
        return jsJava.createPromise(executor);
    }
}
