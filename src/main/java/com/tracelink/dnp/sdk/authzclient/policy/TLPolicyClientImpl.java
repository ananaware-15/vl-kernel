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

import java.util.List;

public class TLPolicyClientImpl implements PolicyClient {

    private PolicyUtils policyUtils;
    private ContextLogger defaultLogger;
    private String authzToken;

    private String fromMethod = null;
    private TLPolicyLoader policyLoader;

    /**
     *
     * @param opaClient opa client
     * @param policyLoader The policy loader
     * @param authzToken authz token
     * @param src source method
     * @param logger logger
     */
    public TLPolicyClientImpl(TLOpaClient opaClient, TLPolicyLoader policyLoader,
            String authzToken, String src, ContextLogger logger) {
        this.defaultLogger = logger;
        this.fromMethod = src;
        this.policyUtils = new PolicyUtils(opaClient,logger);
        this.authzToken = authzToken;
        this.policyLoader = policyLoader;
    }

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context,
                authzToken, fromMethod));
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context,
                authzToken, fromMethod), data);
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    private Boolean verifyMultiplePolicies(TLOpaInput opaInputJson, String policyName) throws HttpCodedException {
        defaultLogger.debug("NonRx-verifyMultiplePolicies(): policy to verify {}", policyName);
        defaultLogger.debug("NonRx-verifyMultiplePolicies(): input to  verify {}", opaInputJson.toJson().toString());
        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(policyLoader.searchPolicyEndWith(policyName));

        defaultLogger.debug("Available policies {} ", availablePolicies.size());

        if (availablePolicies.size() == 0) {
            defaultLogger.debug("No policy found with policy name {} ", policyName);
            return false;
        }

        for (String curPolicy : availablePolicies) {
            Boolean curVerificationRes = Try.of(() -> policyUtils
                    .verifySinglePolicy(curPolicy, opaInputJson.toJson().toString())
                    .doOnError(err -> defaultLogger.error("Failed to verify policy ", err))
                    .blockingGet())
                    .orElseThrow(ex ->
                            new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, ex.getMessage()));
            if (!curVerificationRes) {
                return false;
            }
        }
        return true;
    }
}
