package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

public class TLPolicyClientImpl implements PolicyClient {

    public TLPolicyClientImpl() {}

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        var sendSingle = verifyRx(policyName, context);
        return Try.of(sendSingle::blockingGet)
                .orElseThrow(this::mapException);
    }

    @Override
    public Boolean verify(String policyName, JsonObject data) throws HttpCodedException {
        var sendSingle = verifyRx(policyName, data);
        return Try.of(sendSingle::blockingGet)
                .orElseThrow(this::mapException);
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        var sendSingle = verifyRx(policyName, context, data);
        return Try.of(sendSingle::blockingGet)
                .orElseThrow(this::mapException);
    }

    @Override
    public Single<Boolean> verifyRx(String policyName, Context context) throws HttpCodedException {
        return Single.just(true);
    }

    @Override
    public Single<Boolean> verifyRx(String policyName, JsonObject data) throws HttpCodedException {
        return Single.just(true);
    }

    @Override
    public Single<Boolean> verifyRx(String policyName, Context context, JsonObject data) throws HttpCodedException {
        return Single.just(true);
    }

    private HttpCodedException mapException(Throwable error) {
        if (error instanceof HttpCodedException
                && ((HttpCodedException) error).getErrorCode().equals(HandlerErrorCode._403_FORBIDDEN)) {
            return new HttpCodedException(HandlerErrorCode._403_FORBIDDEN, error);
        } else {
            return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, error);
        }
    }
}
