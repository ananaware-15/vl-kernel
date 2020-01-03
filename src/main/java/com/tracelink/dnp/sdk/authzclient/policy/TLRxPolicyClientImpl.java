package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TLRxPolicyClientImpl implements RxPolicyClient {

    private Logger logger = LoggerFactory.getLogger(TLRxPolicyClientImpl.class);
    private PolicyUtils policyUtils;
    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String PRINCIPLE_CLAIM_KEY = "principle";
    private static final String OPA_RESPONSE_KEY = "result";

    private String authzToken;

    public TLRxPolicyClientImpl(TLOpaClient opaClient, String authzToken) {
        this.policyUtils = new PolicyUtils(opaClient);
        this.authzToken = authzToken;
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context) throws HttpCodedException {
        return Single.just(true);
    }

    @Override
    public Single<Boolean> verify(String policyName, JsonObject data) throws HttpCodedException {
        return Single.just(true);
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        return Single.just(true);
    }
}
