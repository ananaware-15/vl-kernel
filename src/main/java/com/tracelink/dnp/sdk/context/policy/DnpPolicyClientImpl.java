package com.tracelink.dnp.sdk.context.policy;

import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;

public class DnpPolicyClientImpl implements PolicyClient {
    private final DnpOpaInput dnpOpaInput;
    private final SolutionClientImpl solutionClient;

    /**
     * @param builder           context builder
     * @param tokenClient       auth token client
     * @param solutionClient    solution client
     */
    public DnpPolicyClientImpl(DnpContextBuilder builder,
                               TLAuthzTokenClient tokenClient,
                               SolutionClientImpl solutionClient) {
        JsonObject tokenJson = tokenClient.getAuthzClaims();
        HeadersInternalRequestHeaderV2 headers = builder.getHeader();
        Map<String, Object> moduleConfig = builder.getModuleContext().getConfigMap();
        this.dnpOpaInput = DnpOpaInput.generate(tokenJson, headers, moduleConfig);
        this.solutionClient = solutionClient;
    }

    @Override
    public Try<Boolean> verify(String policyName) {
        return Try.of(() -> PolicyVerifier.getInstance().verify(this.dnpOpaInput,
                this.solutionClient.id(),
                policyName)
                .blockingGet());
    }

    @Override
    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, jsonObject);
        return Try.of(() -> PolicyVerifier.getInstance().verify(dnpOpaInputWithData,
                this.solutionClient.id(),
                policyName)
                .blockingGet());
    }
}
