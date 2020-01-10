package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyCilent;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
import io.vertx.reactivex.core.Vertx;

public class TLAuthzClient implements AuthzClient {

    private PolicyCilent policyCilent;
    private RxPolicyClient rxPolicyClient;
    private TLOpaClient opaClient;
    private static final int OPA_CLIENT_PORT = 8181;

    /**
     * Constructor initialize values
     * @param vertx vertx from application
     * @param jwtAuthzToken authz token from incoming request
     */
    public TLAuthzClient(Vertx vertx, String jwtAuthzToken) {
        opaClient = new TLOpaClient(OPA_CLIENT_PORT, vertx);
        String authzToken = decodeAuthzToken(jwtAuthzToken);
        policyCilent = new TLPolicyClientImpl(opaClient, authzToken);
        rxPolicyClient = new TLRxPolicyClientImpl(opaClient, authzToken);
    }

    /**
     * Get Non-Reactive policy client
     *
     * @return non reactive policy Client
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

    private String decodeAuthzToken(String jwtAuthzToken) {
        //TODO: get certificate and decode authz token into plain text
        return jwtAuthzToken;
    }
}
