package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

public class TLRxPolicyClientImpl implements RxPolicyClient {

    public TLRxPolicyClientImpl() {}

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
