package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.ArrayUtils;

import java.util.List;
import java.util.Objects;

public class PolicyVerifier {
    private static final String OPA_RESPONSE_KEY = "result";
    private static PolicyVerifier INSTANCE;
    private final ContextLogger logger;
    private final TLOpaClient opaClient;
    private InternalVerifier internalVerifier;

    /**
     * @param opa    the opa client
     * @param logger the logger
     */
    private PolicyVerifier(TLOpaClient opa, ContextLogger logger) {
        this.logger = logger;
        opaClient = opa;
        this.internalVerifier = new StartupVerifier(this);
    }

    public static synchronized void init(TLOpaClient opa, ContextLogger logger) {
        INSTANCE = new PolicyVerifier(opa, logger);
    }

    public static PolicyVerifier getInstance() {
        return INSTANCE;
    }

    public Single<Boolean> verify(DnpOpaInput opaInputJson, String... policyNames) {
        return internalVerifier.verify(opaInputJson, policyNames);
    }

    private Single<Boolean> doVerify(DnpOpaInput opaInputJson, String... policyNames) {
        if (Objects.nonNull(opaInputJson) && ArrayUtils.isNotEmpty(policyNames)) {
            String opaInput = opaInputJson.toJson().toString();
            return Observable.fromIterable(List.of(policyNames))
                    .flatMap(policyName -> verifySinglePolicy(policyName, opaInput).toObservable())
                    .reduce(true, (bool1, bool2) -> bool1 && bool2);
        }
        return Single.just(false);
    }

    private Single<Boolean> verifySinglePolicy(String policyPackageName, String data) {
        logger.debug("verifySinglePolicy: policy input payload data {}", data);
        return opaClient.queryDataWithInput(policyPackageName + ".allow", data)
                .map(response -> {
                    if (response.isEmpty()) {
                        logger.debug("Policy not found, deny by default");
                        return false;
                    } else {
                        //result will be in the format of: {"result":true}
                        logger.debug("Policy verification result of {} {}", policyPackageName, response);
                        return response.getBoolean(OPA_RESPONSE_KEY, false);
                    }
                });
    }

    private interface InternalVerifier {
        Single<Boolean> verify(DnpOpaInput opaInputJson, String... policyNames);
    }

    //this class is to allow the base apps(owned by Prometheus) to operate by default without policies
    //until Authz builds the policies bundles for them an their opa containers downloads them.
    private class StartupVerifier implements InternalVerifier {

        private PolicyVerifier parent;

        private StartupVerifier(PolicyVerifier policyVerifier) {
            this.parent = policyVerifier;
        }

        @Override
        public Single<Boolean> verify(DnpOpaInput opaInputJson, String... policyNames) {
            if (opaInputJson.hasPrometheusAsOwner()) {
                return opaClient.getDataForPath("localId")
                        .flatMap(policies -> {
                            if (!policies.isEmpty() && !policies.getJsonObject("result").isEmpty()) {
                                //opa now has policies so switching parent internal verifier to the default verifier
                                logger.info("Switching to default policy verifier");
                                parent.internalVerifier = parent::doVerify;
                                return parent.doVerify(opaInputJson, policyNames);
                            } else {
                                logger.warn("There are still no policies in OPA");
                                return Single.just(true);
                            }
                        })
                        .doOnError(error -> logger.error("Startup verifier failed ", error));
            }
            //the operating app is not owned by Prometheus therefore
            //switching parent internal verifier to the default verifier
            logger.info("Switching to default policy verifier");
            parent.internalVerifier = parent::doVerify;
            return parent.doVerify(opaInputJson, policyNames);
        }
    }
}
