package com.tracelink.dnp.sdk.authzclient.policy;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaInput;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;
import java.util.List;

public class TLRxPolicyClientImpl implements RxPolicyClient {

    private PolicyUtils policyUtils;
    private ContextLogger defaultLogger;
    private String authzToken;

    private String fromMethod = null;

    /**
     *
     * @param opaClient opa client
     * @param authzToken authz token
     * @param src source method
     * @param logger logger
     */
    public TLRxPolicyClientImpl(TLOpaClient opaClient, String authzToken, String src,ContextLogger logger) {
        this.fromMethod = src;
        this.policyUtils = new PolicyUtils(opaClient,logger);
        this.authzToken = authzToken;
        this.defaultLogger = logger;
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context) {
        return Single.fromCallable(() -> new TLOpaInput(OpaUtils.generateFullAuthorizationInfo(context, authzToken,
                fromMethod)))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    //TODO leaving it here until removed from api contract, not to be provided as functionality
    @Override
    public Single<Boolean> verify(String policyName, JsonObject data) {
        return Single.just(false);
    }

    @Override
    public Single<Boolean> verify(String policyName, Context context, JsonObject data) {
        return Single.fromCallable(() -> new TLOpaInput(
                OpaUtils.generateFullAuthorizationInfo(context, authzToken, fromMethod), data))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Single<Boolean> verifyMultiplePolicies(TLOpaInput opaInputJson, String policyName) {
        defaultLogger.info("Rx-verifyMultiplePolicies(): start ... ");

        if (opaInputJson == null) {
            return Single.just(false);
        }

        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName));

        defaultLogger.info("Available policies : " + availablePolicies.size());

        if (availablePolicies.size() == 0) {
            defaultLogger.info("No policy found with policy name: " + policyName);
            return Single.just(false);
        }

        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson))
                .concatMapEager(this::processSingleCall)
                .all(result -> result);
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
