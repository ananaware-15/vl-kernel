package com.tracelink.dnp.sdk.authzclient.policy;


import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.utils.DnpOpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;

public class DnpPolicyClientRxImpl implements PolicyClientRx {

    private ContextLogger logger;
    private EventInfo eventInfo;
    private DnpContextBuilder builder;
    private JsonObject tokenJson;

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
        this.builder = builder;
        this.tokenJson = tokenClient.getAuthzClaims();
    }

    @Override
    public Single<Boolean> verify(String policyName) {
        logger.debug("verifyPolicy with name.." + policyName);
        return Single.fromCallable(() ->
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo)))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    @Override
    public Single<Boolean> verify(String policyName, JsonObject jsonObject) {
        logger.debug("verifyPolicy with additional data.." + policyName);
        return Single.fromCallable(() ->
                new DnpOpaInput(DnpOpaUtils.generatePolicyInputPayload(tokenJson, eventInfo), jsonObject))
                .flatMap(opaInputJson -> verifyMultiplePolicies(opaInputJson, policyName));
    }

    private Single<Boolean> verifyMultiplePolicies(DnpOpaInput opaInputJson, String policyName) {
        logger.debug("Rx-verifyMultiplePolicies(): start ... ");

        PolicyUtils policyUtils = initialize(builder);

        if (opaInputJson == null) {
            return Single.just(false);
        }

        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(TLPolicyLoader.searchPolicyEndWith(policyName));

        logger.info("Available policies : " + availablePolicies.size());

        if (availablePolicies.size() == 0) {
            logger.info("No policy found with policy name: " + policyName);
            return Single.just(false);
        }

        return Observable.fromIterable(genMultiCalls(availablePolicies, opaInputJson, policyUtils))
                .concatMapEager(this::processSingleCall)
                .all(result -> result);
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

    private PolicyUtils initialize(DnpContextBuilder builder) {
        logger.debug("initialize the OPA Client ..");
        TLOpaClient opaClient =  new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, builder.getVertx());
        return new PolicyUtils(opaClient,logger);
    }
}
