package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import java.util.Iterator;
import java.util.List;

public class TLPolicyClientImpl implements PolicyClient {

    private PolicyUtils policyUtils;
    private ContextLogger defaultLogger;
    private String authzToken;

    private String fromMethod = null;

    /**
     *
     * @param opaClient opa client
     * @param authzToken authz token
     * @param src src method
     * @param logger logger
     */
    public TLPolicyClientImpl(TLOpaClient opaClient, String authzToken, String src, ContextLogger logger) {
        this.fromMethod = src;
        this.policyUtils = new PolicyUtils(opaClient,logger);
        this.authzToken = authzToken;
        this.defaultLogger = logger;
    }

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context,
                authzToken, fromMethod));
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    //TODO leaving it here until removed from api contract, not to be provided as functionality
    @Override
    public Boolean verify(String policyName, JsonObject data) throws HttpCodedException {
        return false;
//        TLOpaInput opaInputJson = new TLOpaInput(data);
//        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context,
                authzToken, fromMethod), data);
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    private Boolean verifyMultiplePolicies(TLOpaInput opaInputJson, String policyName) throws HttpCodedException {
        defaultLogger.info("NonRx- verifyMultiplePolicies(): start ... ");
        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName));

        if (availablePolicies.size() == 0) {
            defaultLogger.info("No policy found with policy name: " + policyName);
            return false;
        }

        for (String curPolicy : availablePolicies) {
            Boolean curVerificationRes = Try.of(() -> policyUtils
                    .verifySinglePolicy(curPolicy, opaInputJson.toJson().toString())
                    .doOnError(err -> defaultLogger.error("failed to verify policy " + err))
                    .blockingGet())
                    .orElseThrow(ex ->
                            new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, ex.getMessage()));
            if (!curVerificationRes) {
                return false;
            }
        }

//        Iterator<String> policyIterator = availablePolicies.iterator();
//        while (policyIterator.hasNext()) {
//            String curPolicy = policyIterator.next();
//            Boolean curVerificationRes = Try.of(() -> policyUtils
//                    .verifySinglePolicy(curPolicy, opaInputJson.toJson().toString())
//                    .doOnError(err -> defaultLogger.error("failed to verify policy "+ err))
//                    .blockingGet())
//                    .orElseThrow(ex ->
//                            new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, ex.getMessage()));
//            if (!curVerificationRes) {
//                return false;
//            }
//        }

        return true;
    }
}
