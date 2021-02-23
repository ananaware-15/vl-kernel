package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.Objects;

public class PolicyVerifier {
    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String OPA_RESPONSE_KEY = "result";
    private ContextLogger logger;
    private TLOpaClient opaClient;
    private InternalVerifier internalVerifier;

    /**
     * @param opa    the opa client
     * @param logger the logger
     */
    public PolicyVerifier(TLOpaClient opa, ContextLogger logger) {
        this.logger = logger;
        opaClient = opa;
        this.internalVerifier = new StartupVerifier(this);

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
        return opaClient.getDataWithInput(policyPackageName + ".allow", data)
                .map(response -> {
                    if (response.equals(EMPTY_OPA_RESPONSE)) {
                        logger.debug("Policy not found, deny by default");
                        return false;
                    } else {
                        //result will be in the format of: {"result":true}
                        logger.debug("Policy verification result of {} {}", policyPackageName, response);
                        return JsonObject.fromJson(response)
                                .map(res -> res.getBoolean(OPA_RESPONSE_KEY))
                                .orElse(false);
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
                return opaClient.getAllPolicies()
                        .flatMap(policies -> {
                            int count = ObjectUtils.defaultIfNull(policies.getJsonArray("result").size(), 0);
                            if (count > 0) {
                                //opa now has policies so switching parent internal verifier to the default verifier
                                parent.internalVerifier = parent::doVerify;
                                return parent.doVerify(opaInputJson, policyNames);
                            } else {
                                return Single.just(true);
                            }
                        });
            }
            //the operating app is not owned by Prometheus therefore
            //switching parent internal verifier to the default verifier
            parent.internalVerifier = parent::doVerify;
            return parent.doVerify(opaInputJson, policyNames);
        }
    }
}
