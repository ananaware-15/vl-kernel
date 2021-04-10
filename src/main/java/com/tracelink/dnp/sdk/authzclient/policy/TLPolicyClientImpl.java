package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.utils.parser.JsonObject;

//to be removed when old Context is not supported any more
@Deprecated
public class TLPolicyClientImpl implements PolicyClient {
    private DnpPolicyClientImpl dnpPolicyClient;

    /**
     * @param builder           context builder
     * @param tokenClient       authz token client
     * @param solutionClient    solution client
     */
    public TLPolicyClientImpl(DnpContextBuilder builder,
                              TLAuthzTokenClient tokenClient,
                              SolutionClientImpl solutionClient) {
        dnpPolicyClient = new DnpPolicyClientImpl(builder, tokenClient, solutionClient);
    }

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        return dnpPolicyClient.verify(policyName).orElse(false);
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        return dnpPolicyClient.verify(policyName, data).orElse(false);
    }
}
