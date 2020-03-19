package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.utils.parser.JsonObject;

public class TLPolicyClientImpl implements PolicyClient {

    public TLPolicyClientImpl() {}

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
