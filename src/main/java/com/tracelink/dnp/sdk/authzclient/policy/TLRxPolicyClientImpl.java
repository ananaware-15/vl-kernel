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
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public class TLRxPolicyClientImpl implements RxPolicyClient {

    private PolicyUtils policyUtils;
    private ContextLogger defaultLogger;
    private String authzToken;

    private String fromMethod = null;
    private TLOpaClient opaClient;

    /**
     *
     * @param opaClient opa client
     * @param authzToken authz token
     * @param src source method
     * @param logger logger
     */
    public TLRxPolicyClientImpl(TLOpaClient opaClient, String authzToken, String src,ContextLogger logger) {
        this.defaultLogger = logger;
        this.fromMethod = src;
        this.policyUtils = new PolicyUtils(opaClient,logger);
        this.authzToken = authzToken;
        this.opaClient = opaClient;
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
        defaultLogger.info("Rx-verifyMultiplePolicies(): input to  verify {}", opaInputJson.toJson().toString());

        if (opaInputJson == null) {
            return Single.just(false);
        }

        return Single.just(TLPolicyLoader.getCurrentPolicies())
                .flatMap(currPolicyMap -> {
                    defaultLogger.info("Available policies {} " + currPolicyMap.size());
                    if (currPolicyMap.size() == 0) {
                        return opaClient.getAllPolicies()
                                .doOnError(err -> defaultLogger.error("Error in calling opa", err))
                                .flatMap(x -> getPoliciesFromOpa(x, currPolicyMap))
                                .doOnSuccess(resp -> defaultLogger.info("response is :"));
                    } else {
                        return Single.just(currPolicyMap);
                    }
                })
                .doOnSuccess(TLPolicyLoader::setCurrentPolicies)
                .map(currPolicyMap -> policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName)))
                .flatMap(availablePolicies -> {
                    defaultLogger.info("Available policies {} " + availablePolicies.size());
                    if (availablePolicies.size() != 0) {
                        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson))
                                .concatMapEager(this::processSingleCall)
                                .all(result -> result);
                    } else {
                        defaultLogger.info("Available policies {} " + availablePolicies.size());
                        return Single.just(false);
                    }
                });

//
//        Map<String, String> currPolicyMap = TLPolicyLoader.getCurrentPolicies();
//        defaultLogger.info("Size before update " +  TLPolicyLoader.getCurrentPolicies().size());
//        if (currPolicyMap.size() == 0) {
//            opaClient.getAllPolicies()
//                    .doOnError(err -> defaultLogger.error("Error in calling opa", err))
//                    .flatMap(x -> getPoliciesFromOpa(x, currPolicyMap))
//                    .doOnSuccess(resp -> defaultLogger.info("response is :"))
//                    .ignoreElement()
//                    .subscribe();
//        }
//
//
//        TLPolicyLoader.setCurrentPolicies(currPolicyMap);
//        defaultLogger.info("Size after update " + TLPolicyLoader.getCurrentPolicies().size());
//
//        List<String> availablePolicies = policyUtils.sortAvailablePolicies(
//                TLPolicyLoader.searchPolicyEndWith(policyName));
//
//        defaultLogger.info("Available policies {} " + availablePolicies.size());
//
//        if (availablePolicies.size() == 0) {
//            defaultLogger.info("No policy found with policy name {} ", policyName);
//            return Single.just(false);
//        }
//
//        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson))
//                .concatMapEager(this::processSingleCall)
//                .all(result -> result);
    }

    /**
     *
     * @param policies policies from opa
     * @param currPolicyMap  the current policy map from TLPolicyLoader
     * @return completable
     */
    private Single<Map<String, String>> getPoliciesFromOpa(io.vertx.core.json.JsonObject policies,
                                                           Map<String, String> currPolicyMap) {
        defaultLogger.info("getPoliciesFromOpa(): initial map size" + currPolicyMap.size());
        io.vertx.core.json.JsonObject object = io.vertx.core.json.JsonObject.mapFrom(policies);
        JsonArray results = object.getJsonArray("result");
        defaultLogger.info("Json Array size:" + results.size());
        return Observable.fromIterable(results)
                .filter(Objects::nonNull)
                .doOnNext(doc -> {
                    var id = ((io.vertx.core.json.JsonObject) doc).getString("id");
                    currPolicyMap.put(UUID.randomUUID().toString(), id);
                }).ignoreElements().andThen(Single.defer(() -> Single.just(currPolicyMap)));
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
