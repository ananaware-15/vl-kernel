package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.utils.DnpOpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;

public class DnpPolicyClientRxImpl implements PolicyClientRx {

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
    public DnpPolicyClientRxImpl(DnpContextBuilder builder, TLAuthzTokenClient tokenClient) {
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
    public Single<Boolean> verify(String policyName) {
        return Single.fromCallable(() ->
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo, moduleConfig)))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Single<Boolean> verify(String policyName, JsonObject jsonObject) {
        return Single.fromCallable(() ->
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo, moduleConfig), jsonObject))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Single<Boolean> verifyMultiplePolicies(DnpOpaInput opaInputJson, String policyName) {
        logger.debug("Rx-verifyMultiplePolicies(): policy to verify {}", policyName);
        logger.debug("Rx-verifyMultiplePolicies(): input to  verify {}", opaInputJson.toJson().toString());
        PolicyUtils policyUtils = initialize();

        if (opaInputJson == null) {
            return Single.just(false);
        }

        return Single.just(TLPolicyLoader.getCurrentPolicies())
                .flatMap(currPolicyMap -> {
                    if (appName.equals(AUTHZ_MANAGER_APP_NAME) && currPolicyMap.size() == 0) {
                        return opaClient.getAllPolicies()
                                .doOnError(err ->
                                        logger.error("Error in calling opa", err)
                                )
                                .flatMap(policies -> OpaUtils.getPoliciesFromOpa(policies, currPolicyMap))
                                .doOnSuccess(resp ->
                                        logger.info("loaded {} policies" + resp.size())
                                );
                    } else {
                        return Single.just(currPolicyMap);
                    }
                })
                .doOnSuccess(TLPolicyLoader::setCurrentPolicies)
                .map(currPolicyMap -> policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName)))
                .flatMap(availablePolicies -> {
                    logger.info("Available policies {} "
                            + availablePolicies.size());
                    if (availablePolicies.size() != 0) {
                        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson, policyUtils))
                                .concatMapEager(this::processSingleCall)
                                .all(result -> result);
                    } else {
                        return Single.just(false);
                    }
                });
    }

    private Iterable<Observable<Boolean>> genMultiCalls(List<String> availablePolicies, DnpOpaInput opaInputJson,
                                                        PolicyUtils policyUtils) {
        List<Observable<Boolean>> multiVerifications = Lists.newArrayList();
        availablePolicies.forEach(policy -> multiVerifications
                .add(policyUtils.verifySinglePolicy(policy, opaInputJson.toJson().toString()).toObservable()));
        return multiVerifications;
    }

    private Observable<Boolean> processSingleCall(Observable<Boolean> singleCall) {
        return singleCall
                .map(callResult -> callResult);
    }

    private PolicyUtils initialize() {
        logger.debug("initialize the OPA Client ..");
        opaClient = new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT,vertx);
        return new PolicyUtils(opaClient,logger);
    }
}
