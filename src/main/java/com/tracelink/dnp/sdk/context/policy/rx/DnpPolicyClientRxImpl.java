package com.tracelink.dnp.sdk.context.policy.rx;

import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

import java.util.Map;

public class DnpPolicyClientRxImpl implements PolicyClientRx {
    private final DnpOpaInput dnpOpaInput;
    private final SolutionClient solutionClient;
    private final PolicyVerifier policyVerifier;

    /**
     * @param builder        context builder
     * @param tokenClient    auth token client
     * @param solutionClient solution client
     */
    public DnpPolicyClientRxImpl(DnpContextBuilder builder,
                                 TLAuthzTokenClient tokenClient,
                                 SolutionClient solutionClient) {
        JsonObject tokenJson = tokenClient.getAuthzClaims();
        HeadersInternalRequestHeaderV2 headers = builder.getHeader();
        Map<String, Object> moduleConfig = builder.getModuleContext().getConfigMap();
        this.dnpOpaInput = DnpOpaInput.generate(tokenJson, headers, moduleConfig, builder.getLogger());
        this.policyVerifier = builder.getPolicyVerifier();
        this.solutionClient = solutionClient;
    }

    @Override
    public Single<Boolean> verify(String policyName) {
        return policyVerifier.verify(this.dnpOpaInput, this.solutionClient.id(), policyName)
                .observeOn(Schedulers.io());
    }

    @Override
    public Single<Boolean> verify(String policyName, JsonObject jsonObject) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, jsonObject);
        return policyVerifier.verify(dnpOpaInputWithData, this.solutionClient.id(), policyName)
                .observeOn(Schedulers.io());
    }

    @Override
    public Single<JsonObject> evaluate(String policyName) {
        return policyVerifier.evaluate(this.dnpOpaInput, this.solutionClient.id(), policyName)
                .map(jsonobject -> com.tracelink.dnp.utils.parser.JsonObject.of(jsonobject.getMap()))
                .observeOn(Schedulers.io());
    }

    @Override
    public Single<JsonObject> evaluate(String policyName, JsonObject data) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, data);
        return policyVerifier.evaluate(dnpOpaInputWithData, this.solutionClient.id(), policyName)
                .map(jsonobject -> com.tracelink.dnp.utils.parser.JsonObject.of(jsonobject.getMap()))
                .observeOn(Schedulers.io());
    }
}
