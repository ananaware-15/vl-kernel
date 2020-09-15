package com.tracelink.dnp.sdk.context.policy.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.EventInfo;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.utils.DnpOpaUtils;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.List;
import java.util.Map;

public class DnpPolicyClientRxImpl implements PolicyClientRx {

    private final ContextLogger logger;
    private final EventInfo eventInfo;
    private final JsonObject tokenJson;
    private final Map<String, Object> moduleConfig;
    private TLOpaClient opaClient;
    private TLPolicyLoader policyLoader;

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
        this.tokenJson = tokenClient.getAuthzClaims();
        this.moduleConfig = builder.getModuleContext().getConfigMap();
        this.opaClient = builder.getOpaClient();
        this.policyLoader = builder.getPolicyLoader();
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
        if (opaInputJson == null) {
            return Single.just(false);
        }

        logger.debug("Rx-verifyMultiplePolicies(): policy to verify {}", policyName);
        logger.debug("Rx-verifyMultiplePolicies(): input to  verify {}", opaInputJson.toJson().toString());
        PolicyUtils policyUtils = initialize();

        List<String> availablePolicies
                = policyUtils.sortAvailablePolicies(policyLoader.searchPolicyEndWith(policyName));

        logger.debug("Available policies {} ", availablePolicies.size());

        if (availablePolicies.size() == 0) {
            logger.debug("No policy found with policy name {} ", policyName);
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

    private PolicyUtils initialize() {
        logger.debug("initialize the OPA Client ..");
        return new PolicyUtils(opaClient,logger);
    }
}
