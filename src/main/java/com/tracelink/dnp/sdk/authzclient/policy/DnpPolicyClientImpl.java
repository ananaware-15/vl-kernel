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
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;

public class DnpPolicyClientImpl implements PolicyClient {

    private final ContextLogger logger;
    private final EventInfo eventInfo;
    private final Vertx vertx;
    private final JsonObject tokenJson;
    private final Map<String, Object> moduleConfig;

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
        this.vertx = builder.getVertx();
        this.tokenJson = tokenClient.getAuthzClaims();
        this.moduleConfig = builder.getModuleContext().getConfigMap();
    }

    @Override
    public Try<Boolean> verify(String policyName) {
        logger.debug("verifyPolicy with name.." + policyName);
        DnpOpaInput opaInputJson =
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo, moduleConfig));
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        logger.debug("verifyPolicy with additional data.." + policyName);
        DnpOpaInput opaInputJson =
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo, moduleConfig), jsonObject);
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Boolean verifyMultiplePolicies(DnpOpaInput opaInputJson, String policyName) throws DnpException {
        logger.debug("NonRx- verifyMultiplePolicies(): start ... ");
        PolicyUtils policyUtils = initialize();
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

    private PolicyUtils initialize() {
        logger.debug("initialize the OPA Client ..");
        TLOpaClient opaClient =  new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, vertx);
        return new PolicyUtils(opaClient,logger);
    }
}
