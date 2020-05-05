package com.tracelink.dnp.sdk.authzclient.policy;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.utils.DnpOpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.List;

public class DnpPolicyClientImpl implements PolicyClient {

    private ContextLogger logger;
    private EventInfo eventInfo;
    private DnpContextBuilder builder;
    private JsonObject tokenJson;

    /**
     *
     * @param builder context builder
     * @param tokenClient auth token client
     */
    public DnpPolicyClientImpl(DnpContextBuilder builder, TLAuthzTokenClient tokenClient) {
        logger = builder.getLogger();
        this.eventInfo = EventInfo.builder().withCurrentEventTopic(builder.getHeader().getEventName())
                .withCallingMethod(builder.getHeader().getFromMethod())
                .withRequestDataspace(builder.getHeader().getDataspace()).build();
        this.builder = builder;
        this.tokenJson = tokenClient.getAuthzClaims();
    }

    @Override
    public Try<Boolean> verify(String policyName) {
        logger.debug("verifyPolicy with name.." + policyName);
        DnpOpaInput opaInputJson = new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo));
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        logger.debug("verifyPolicy with additional data.." + policyName);
        DnpOpaInput opaInputJson = new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo),
                jsonObject);
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Boolean verifyMultiplePolicies(DnpOpaInput opaInputJson, String policyName) throws DnpException {
        logger.debug("NonRx- verifyMultiplePolicies(): start ... ");
        PolicyUtils policyUtils = initialize(builder);
        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName));

        logger.info("Available policies: {} ", availablePolicies.size());

        if (availablePolicies.size() == 0) {
            logger.info("No policy found with policy name: {}", policyName);
            return false;
        }

        for (String curPolicy : availablePolicies) {
            Boolean curVerificationRes = Try.of(() -> policyUtils
                    .verifySinglePolicy(curPolicy, opaInputJson.toJson().toString())
                    .doOnError(err -> logger.error("Failed to verify policy:" + err))
                    .blockingGet())
                    .orElseThrow(ex -> new InternalServerErrorException("Internal server error", ex));
            if (!curVerificationRes) {
                return false;
            }
        }
        return true;
    }

    private PolicyUtils initialize(DnpContextBuilder builder) {
        logger.debug("initialize the OPA Client ..");
        TLOpaClient opaClient =  new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, builder.getVertx());
        return new PolicyUtils(opaClient,logger);
    }
}
