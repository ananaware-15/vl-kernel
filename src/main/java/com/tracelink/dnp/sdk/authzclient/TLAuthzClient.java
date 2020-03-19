package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;

public class TLAuthzClient implements AuthzClient {

    private PolicyClient policyClient;
    private RxPolicyClient rxPolicyClient;

    /**
     * Constructor initialize values
     */
    public TLAuthzClient() {
        policyClient = new TLPolicyClientImpl();
        rxPolicyClient = new TLRxPolicyClientImpl();
    }

    /**
     * Get Reactive policy client
     *
     * @return Rx policy Client
     */
    @Override
    public PolicyClient policyClient() {
        return policyClient;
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
