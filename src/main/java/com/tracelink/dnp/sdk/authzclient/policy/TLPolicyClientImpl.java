package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyCilent;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TLPolicyClientImpl implements PolicyCilent {

    private Logger logger = LoggerFactory.getLogger(TLPolicyClientImpl.class);
    private TLOpaClient opaClient;
    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String PRINCIPLE_CLAIM_KEY = "principle";
    private static final String OPA_RESPONSE_KEY = "result";

    private String authzToken;

    public TLPolicyClientImpl(TLOpaClient opaClient, String authzToken) {
        this.opaClient = opaClient;
        this.authzToken = authzToken;
    }

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        return true;
    }

    @Override
    public Boolean verify(String policyName, JsonObject data) throws HttpCodedException {
        return true;
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        return true;
    }

}
