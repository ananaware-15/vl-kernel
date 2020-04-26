package com.tracelink.dnp.sdk.authzclient.policy;


import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.DnpOpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.List;

public class DnpPolicyClientImpl implements PolicyClient {

    private String signedAuthorizationToken;
    private ContextLogger logger;
    private EventInfo eventInfo;
    private PolicyUtils policyUtils;
    private JwtParser jwtParser;

    public DnpPolicyClientImpl(DnpContextBuilder builder) {
        logger = builder.getLogger();
        signedAuthorizationToken = builder.getHeader().getContext().getAuthzToken();
        eventInfo = EventInfo.builder().withCurrentEventTopic(builder.getHeader().getEventName())
                .withCallingMethod(builder.getHeader().getFromMethod())
                .withRequestDataspace(builder.getHeader().getDataspace()).build();
        policyUtils = initialize(builder);
        jwtParser = new JwtParser(logger);
    }

    @Override
    public Try<Boolean> verify(String policyName, DnpContext dnpContext) {
        var decodedToken = jwtParser.validateDecodeToken(signedAuthorizationToken);
        DnpOpaInput opaInputJson = new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(decodedToken, eventInfo));
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Try<Boolean> verify(String policyName, DnpContext dnpContext, JsonObject jsonObject) {
        var decodedToken = jwtParser.validateDecodeToken(signedAuthorizationToken);
        DnpOpaInput opaInputJson = new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(decodedToken, eventInfo),
                jsonObject);
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    public Try<Boolean> verify(String policyName) {
        var decodedToken = jwtParser.validateDecodeToken(signedAuthorizationToken);
        DnpOpaInput opaInputJson = new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(decodedToken, eventInfo));
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        var decodedToken = jwtParser.validateDecodeToken(signedAuthorizationToken);
        DnpOpaInput opaInputJson = new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(decodedToken,eventInfo),
                jsonObject);
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Boolean verifyMultiplePolicies(DnpOpaInput opaInputJson, String policyName) throws DnpException {
        logger.info("NonRx- verifyMultiplePolicies(): start ... ");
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
        TLOpaClient opaClient =  new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, builder.getVertx());
        return new PolicyUtils(opaClient,logger);
    }
}
