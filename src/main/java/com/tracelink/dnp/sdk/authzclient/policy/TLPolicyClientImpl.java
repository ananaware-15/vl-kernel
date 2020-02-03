package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;
import java.util.List;

public class TLPolicyClientImpl implements PolicyClient {

    private Logger logger = LoggerFactory.getLogger(TLPolicyClientImpl.class);
    private PolicyUtils policyUtils;

    private String authzToken;

    private String fromSource = null;

    /**
     *
     * @param opaClient opa client
     * @param authzToken authz token
     * @param src src method
     */
    public TLPolicyClientImpl(TLOpaClient opaClient, String authzToken, String src) {
        this.fromSource = src;
        this.policyUtils = new PolicyUtils(opaClient);
        this.authzToken = authzToken;
    }

    @Override
    public Boolean verify(String policyName, Context context) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context,
                authzToken, fromSource));
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    @Override
    public Boolean verify(String policyName, JsonObject data) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(data);
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    @Override
    public Boolean verify(String policyName, Context context, JsonObject data) throws HttpCodedException {
        TLOpaInput opaInputJson = new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context,
                authzToken, fromSource), data);
        return verifyMultiplePolicies(opaInputJson, policyName);
    }

    private Boolean verifyMultiplePolicies(TLOpaInput opaInputJson, String policyName) throws HttpCodedException {
        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName));

        if (availablePolicies.size() == 0) {
            logger.debug("No policy found with policy name: " + policyName);
            return false;
        }

        Iterator<String> policyIterator = availablePolicies.iterator();
        while (policyIterator.hasNext()) {
            String curPolicy = policyIterator.next();
            Boolean curVerificationRes = Try.of(() -> policyUtils
                    .verifySinglePolicy(curPolicy, opaInputJson.toJson().toString())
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
