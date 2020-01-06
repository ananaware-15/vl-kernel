package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyCilent;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;

public class TLAuthzClient implements AuthzClient {

    private PolicyCilent policyCilent;
    private RxPolicyClient rxPolicyClient;

    /**
     * Constructor initialize values
     */
    public TLAuthzClient() {
        policyCilent = new TLPolicyClientImpl();
        rxPolicyClient = new TLRxPolicyClientImpl();
    }

    /**
     * Get Reactive policy client
     *
     * @return Rx policy Client
     */
    @Override
    public PolicyCilent policyClient() {
        return policyCilent;
    }

    /**
     * Get Reactive policy client
     *
     * @return Rx policy Client
     */
    @Override
    public RxPolicyClient rxPolicyClient() {
        return rxPolicyClient;
    }
}
