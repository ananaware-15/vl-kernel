package com.tracelink.dnp.sdk.context.policy.js;

import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.context.js.JsJava;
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
        return jsJava.toPromiseBoolean(result);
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
        com.tracelink.dnp.utils.parser.JsonObject tlJsonObject =
                com.tracelink.dnp.utils.parser.JsonObject.of(jsonObject.getMap());

        Single<Boolean> result = delegate.verify(policyName, tlJsonObject);
        return jsJava.toPromiseBoolean(result);
    }

    /**
     * Evaluate policy.
     *
     * @param policyName - Name of policy to verify
     * @return A promise of whole evaluation response
     */
    @HostAccess.Export
    public Value evaluate(String policyName) {
        Single<com.tracelink.dnp.utils.parser.JsonObject> result = delegate.evaluate(policyName);
        return jsJava.toPromiseJson(result);
    }

    /**
     * Evaluate policy.
     *
     * @param policyName - Name of policy to verify
     * @param jsonObject - Additional information
     * @return A promise of the whole evaluation response
     */
    @HostAccess.Export
    public Value evaluate(String policyName, JsonObject jsonObject) {
        com.tracelink.dnp.utils.parser.JsonObject tlJsonObject =
                com.tracelink.dnp.utils.parser.JsonObject.of(jsonObject.getMap());

        Single<com.tracelink.dnp.utils.parser.JsonObject> result = delegate.evaluate(policyName, tlJsonObject);
        return jsJava.toPromiseJson(result);
    }

    /**
     * Get the underlying native Java client.
     *
     * @return Java policy client
     */
    public PolicyClientRx nativeClient() {
        return delegate;
    }
}
