package com.tracelink.dnp.sdk.context.policy;

import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;

public class DnpPolicyClientImpl implements PolicyClient {
    private final DnpOpaInput dnpOpaInput;
    private final SolutionClient solutionClient;

    /**
     * @param builder        context builder
     * @param tokenClient    auth token client
     * @param solutionClient solution client
     */
    public DnpPolicyClientImpl(DnpContextBuilder builder,
                               TLAuthzTokenClient tokenClient,
                               SolutionClient solutionClient) {
        JsonObject tokenJson = tokenClient.getAuthzClaims();
        HeadersInternalRequestHeaderV2 headers = builder.getHeader();
        Map<String, Object> moduleConfig = builder.getModuleContext().getConfigMap();
        this.dnpOpaInput = DnpOpaInput.generate(tokenJson, headers, moduleConfig);
        this.solutionClient = solutionClient;
    }

    @Override
    public Try<Boolean> verify(String policyName) {
        PolicyVerifier verifier = PolicyVerifier.getInstance();
        return ScheduledRxUtils.tryFromSingle(verifier.verify(dnpOpaInput,
                solutionClient.id(),
                policyName));
    }

    @Override
    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, jsonObject);
        PolicyVerifier verifier = PolicyVerifier.getInstance();
        return ScheduledRxUtils.tryFromSingle(verifier.verify(dnpOpaInputWithData,
                solutionClient.id(),
                policyName));
    }

    @Override
    public Try<JsonObject> evaluate(String policyName) {
        return Try.of(() -> PolicyVerifier.getInstance().evaluate(this.dnpOpaInput,
                this.solutionClient.id(),
                policyName)
                .map(jsonobject -> com.tracelink.dnp.utils.parser.JsonObject.of(jsonobject.getMap()))
                .blockingGet());
    }

    @Override
    public Try<JsonObject> evaluate(String policyName, JsonObject data) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, data);
        return Try.of(() -> PolicyVerifier.getInstance().evaluate(dnpOpaInputWithData,
                this.solutionClient.id(),
                policyName)
                .map(jsonobject -> com.tracelink.dnp.utils.parser.JsonObject.of(jsonobject.getMap()))
                .blockingGet());
    }
}
