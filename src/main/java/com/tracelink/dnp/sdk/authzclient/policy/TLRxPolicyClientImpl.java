package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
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
     */
    public TLRxPolicyClientImpl(TLOpaClient opaClient, String authzToken, String src, ContextLogger logger) {
        this.defaultLogger = logger;
        this.fromMethod = src;
        this.policyUtils = new PolicyUtils(opaClient,logger);
        this.authzToken = authzToken;
        this.opaClient = opaClient;
        this.appName = EventUtils.parseFromMethod(src).getAppName();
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
                    if (appName.equals(AUTHZ_MANAGER_APP_NAME) && currPolicyMap.size() == 0) {
                        return opaClient.getAllPolicies()
                                .doOnError(err ->
                                        defaultLogger.error("Error in calling opa", err)
                                )
                                .flatMap(policies -> OpaUtils.getPoliciesFromOpa(policies, currPolicyMap))
                                .doOnSuccess(resp ->
                                        defaultLogger.info("loaded {} policies" + resp.size())
                                );
                    } else {
                        return Single.just(currPolicyMap);
                    }
                })
                .doOnSuccess(TLPolicyLoader::setCurrentPolicies)
                .map(currPolicyMap -> policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName)))
                .flatMap(availablePolicies -> {
                    defaultLogger.info("Available policies {} "
                            + availablePolicies.size());
                    if (availablePolicies.size() != 0) {
                        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson))
                                .concatMapEager(this::processSingleCall)
                                .all(result -> result);
                    } else {
                        return Single.just(false);
                    }
                });
    }

    private Iterable<Observable<Boolean>> genMultiCalls(List<String> availablePolicies, TLOpaInput opaInputJson) {
        List<Observable<Boolean>> multiVerifications = Lists.newArrayList();
        availablePolicies.forEach(policy -> multiVerifications
                .add(policyUtils.verifySinglePolicy(policy, opaInputJson.toJson().toString()).toObservable()));
        return multiVerifications;
    }

    private Observable<Boolean> processSingleCall(Observable<Boolean> singleCall) {
        return singleCall
                .map(callResult -> callResult);
    }
}
