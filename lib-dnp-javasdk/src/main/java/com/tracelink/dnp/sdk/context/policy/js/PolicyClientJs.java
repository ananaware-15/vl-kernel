package com.tracelink.dnp.sdk.context.policy.js;

import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "PolicyClient")
public class PolicyClientJs {

    private final PolicyClientRx delegate;
    private final PolyglotInterop jsJava;

    public PolicyClientJs(PolicyClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Verify policy.
     *
     * @param policyName - Name of policy to verify
     * @return A promise of the response
     */
    @JsFunction(description = "Verify policy",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "policyName",
                            description = "Name of policy to verify")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Boolean.class,
                    description = "Boolean promise of whether policy was able to be verified"))
    @HostAccess.Export
    public Value verify(String policyName) {
        Single<Boolean> result = delegate.verify(policyName);
        return jsJava.toAsyncBoolean(result);
    }

    /**
     * Verify policy.
     *
     * @param policyName - Name of policy to verify
     * @param jsonObject - Additional information
     * @return A promise of the response
     */
    @JsFunction(description = "Verify policy",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "policyName",
                            description = "Name of policy to verify"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "additionalInfo",
                            description = "Additional information")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Boolean.class,
                    description = "Boolean promise of whether policy + info was able to be verified"))
    @HostAccess.Export
    public Value verify(String policyName, JsonObject jsonObject) {
        com.tracelink.dnp.utils.parser.JsonObject tlJsonObject =
                com.tracelink.dnp.utils.parser.JsonObject.of(jsonObject.getMap());

        Single<Boolean> result = delegate.verify(policyName, tlJsonObject);
        return jsJava.toAsyncBoolean(result);
    }

    /**
     * Evaluate policy.
     *
     * @param policyName - Name of policy to verify
     * @return A promise of whole evaluation response
     */
    @JsFunction(description = "Evaluate policy",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "policyName",
                            description = "Name of policy to evaluate")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "Object promise of whole evaluation response"))
    @HostAccess.Export
    public Value evaluate(String policyName) {
        Single<com.tracelink.dnp.utils.parser.JsonObject> result = delegate.evaluate(policyName);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Evaluate policy.
     *
     * @param policyName - Name of policy to verify
     * @param jsonObject - Additional information
     * @return A promise of the whole evaluation response
     */
    @JsFunction(description = "Evaluate policy",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "policyName",
                            description = "Name of policy to evaluate"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "additionalInfo",
                            description = "Additional information")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "Object promise of whole evaluation response"))
    @HostAccess.Export
    public Value evaluate(String policyName, JsonObject jsonObject) {
        com.tracelink.dnp.utils.parser.JsonObject tlJsonObject =
                com.tracelink.dnp.utils.parser.JsonObject.of(jsonObject.getMap());

        Single<com.tracelink.dnp.utils.parser.JsonObject> result = delegate.evaluate(policyName, tlJsonObject);
        return jsJava.toAsyncObject(result);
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
