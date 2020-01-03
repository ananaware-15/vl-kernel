package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyCilent;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.List;

public class TLPolicyClientImpl implements PolicyCilent {

    private Logger logger = LoggerFactory.getLogger(TLPolicyClientImpl.class);
    private PolicyUtils policyUtils;
    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String OPA_RESPONSE_KEY = "result";

    private String authzToken;

    public TLPolicyClientImpl(TLOpaClient opaClient, String authzToken) {
        this.policyUtils = new PolicyUtils(opaClient);
        this.authzToken = authzToken;
    }

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        //TODO: build input from context

        return true;
    }

    @Override
    public Boolean verify(String policyName, JsonObject data) throws HttpCodedException {
        //TODO: build input from data
        return true;
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        //TODO: build input from context and data
        return true;
    }
}
