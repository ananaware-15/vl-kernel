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
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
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
    private TLOpaClient opaClient;
    private String appName;
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";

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
        this.appName = builder.getModuleContext().getAppName();
    }

    @Override
    public Try<Boolean> verify(String policyName) {
        DnpOpaInput opaInputJson =
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo, moduleConfig));
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        DnpOpaInput opaInputJson =
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo, moduleConfig), jsonObject);
        return Try.of(() -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Boolean verifyMultiplePolicies(DnpOpaInput opaInputJson, String policyName) throws DnpException {
        logger.debug("NonRx-verifyMultiplePolicies(): policy to verify {}", policyName);
        logger.debug("NonRx-verifyMultiplePolicies(): input to verify {}", opaInputJson.toJson().toString());
        PolicyUtils policyUtils = initialize();

        Map<String, String> currPolicyMap = TLPolicyLoader.getCurrentPolicies();
        if (appName.equals(AUTHZ_MANAGER_APP_NAME) && currPolicyMap.size() == 0) {
            opaClient.getAllPolicies()
                    .doOnError(err ->
                            logger.error("Error in calling opa", err)
                    )
                    .flatMap(policies -> OpaUtils.getPoliciesFromOpa(policies, currPolicyMap))
                    .doOnSuccess(resp ->
                            logger.info("loaded {} policies" + resp.size())
                    ).blockingGet();
        }

        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName));

        logger.debug("Available policies {} ", availablePolicies.size());

        if (availablePolicies.size() == 0) {
            logger.debug("No policy found with policy name {} ", policyName);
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
        opaClient = new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, vertx);
        return new PolicyUtils(opaClient,logger);
    }
}
