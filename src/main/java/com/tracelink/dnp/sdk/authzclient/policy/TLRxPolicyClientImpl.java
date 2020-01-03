package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TLRxPolicyClientImpl implements RxPolicyClient {

    private Logger logger = LoggerFactory.getLogger(TLRxPolicyClientImpl.class);
    private TLOpaClient opaClient;
    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String PRINCIPLE_CLAIM_KEY = "principle";
    private static final String OPA_RESPONSE_KEY = "result";

    private String authzToken;

    public TLRxPolicyClientImpl(TLOpaClient opaClient, String authzToken) {
        this.opaClient = opaClient;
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
    
    private Single<Boolean> verifySinglePolicy(String policyPackageName, String data) {
        return opaClient.getDataWithInput(policyPackageName, data)
                .map(response -> {
                    if (response.equals(EMPTY_OPA_RESPONSE)) {
                        throw new HttpCodedException(HandlerErrorCode._403_FORBIDDEN, "Policy not found, deny by default");
                    } else {
                        //result will be in the format of: {"result":true}
                        return JsonObject.fromJson(response)
                                .map(res -> res.getBoolean(OPA_RESPONSE_KEY))
                                .orElse(false);
                    }
                });
    }
}
