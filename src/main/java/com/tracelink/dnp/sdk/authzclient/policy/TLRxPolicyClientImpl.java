package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

//to be removed when old Context is not supported any more
@Deprecated
public class TLRxPolicyClientImpl implements RxPolicyClient {
    private final DnpPolicyClientRxImpl dnpPolicyClient;

    /**
     * @param builder           context builder
     * @param tokenClient       authz token client
     * @param solutionClient    solution client
     */
    public TLRxPolicyClientImpl(DnpContextBuilder builder,
                                TLAuthzTokenClient tokenClient,
                                SolutionClient solutionClient) {
        dnpPolicyClient = new DnpPolicyClientRxImpl(builder, tokenClient, solutionClient);
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context) {
        return dnpPolicyClient.verify(policyName)
                .observeOn(Schedulers.io());
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context, JsonObject data) {
        return dnpPolicyClient.verify(policyName, data)
                .observeOn(Schedulers.io());
    }
}
