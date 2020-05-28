package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;

public class TLRxPolicyClientImpl implements RxPolicyClient {

    private PolicyUtils policyUtils;
    private ContextLogger defaultLogger;
    private String authzToken;

    private String fromMethod = null;
    private TLOpaClient opaClient;
    private String appName;
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";


    /**
     *
     * @param opaClient opa client
     * @param authzToken authz token
     * @param src source method
     * @param logger logger
     * @param appName current appName
     */
    public TLRxPolicyClientImpl(TLOpaClient opaClient, String authzToken, String src, ContextLogger logger,
                                String appName) {
        this.defaultLogger = logger;
        this.fromMethod = src;
        this.policyUtils = new PolicyUtils(opaClient,logger);
        this.authzToken = authzToken;
        this.opaClient = opaClient;
        this.appName = appName;
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context) {
        return Single.fromCallable(() -> new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context, authzToken,
                fromMethod)))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context, JsonObject data) {
        return Single.fromCallable(() -> new TLOpaInput(
                OpaUtils.generateFullAuthorizationInfo(context, authzToken, fromMethod), data))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Single<Boolean> verifyMultiplePolicies(TLOpaInput opaInputJson, String policyName) {
        defaultLogger.info("Rx-verifyMultiplePolicies(): policy to verify {}", policyName);
        defaultLogger.debug("Rx-verifyMultiplePolicies(): input to verify {}", opaInputJson.toJson().toString());

        if (opaInputJson == null) {
            return Single.just(false);
        }

        return Single.just(TLPolicyLoader.getCurrentPolicies())
                .flatMap(currPolicyMap -> {
                    defaultLogger.debug("Currently loaded policies map size: " + currPolicyMap.size());
                    defaultLogger.debug("Currently running app name is: " + appName);
                    if (appName.equalsIgnoreCase(AUTHZ_MANAGER_APP_NAME) && currPolicyMap.size() == 0) {
                        defaultLogger.debug("Going to fetch policies from OPA");
                        return opaClient.getAllPolicies()
                                .doOnError(err -> defaultLogger.error("Error in calling OPA client", err))
                                .flatMap(policies -> OpaUtils.getPoliciesFromOpa(policies, currPolicyMap))
                                .doOnError(err -> defaultLogger.error("Failed to fetch policies from OPA", err))
                                .doOnSuccess(resp -> defaultLogger.debug("loaded policies from OPA: " + resp.size()));
                    } else {
                        defaultLogger.debug("Map already has policies: " + currPolicyMap.size());
                        return Single.just(currPolicyMap);
                    }
                })
                .doOnSuccess(TLPolicyLoader::setCurrentPolicies)
                .map(currPolicyMap -> policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName)))
                .flatMap(availablePolicies -> {
                    defaultLogger.debug("Available policies:" + availablePolicies.size());
                    if (availablePolicies.size() != 0) {
                        defaultLogger.debug("Available policies shouldn't be zero:" + availablePolicies.size());
                        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson))
                                .concatMapEager(this::processSingleCall)
                                .all(result -> result);
                    } else {
                        defaultLogger.debug("No policies found returning default FALSE:");
                        return Single.just(false);
                    }
                });
    }

    private Iterable<Observable<Boolean>> genMultiCalls(List<String> availablePolicies, TLOpaInput opaInputJson) {
        defaultLogger.debug("genMultiCalls(): with input: " + opaInputJson.toJson());
        defaultLogger.debug("genMultiCalls(): with total policies to verify: " + availablePolicies.size());
        List<Observable<Boolean>> multiVerifications = Lists.newArrayList();
        availablePolicies.forEach(policy -> multiVerifications
                .add(policyUtils.verifySinglePolicy(policy, opaInputJson.toJson().toString()).toObservable()));
        return multiVerifications;
    }

    private Observable<Boolean> processSingleCall(Observable<Boolean> singleCall) {
        defaultLogger.debug("processSingleCall(): single call");
        return singleCall
                .map(callResult -> callResult);
    }
}
