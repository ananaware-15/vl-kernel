package com.tracelink.dnp.sdk.authzclient.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.List;

public class PolicyUtils {

    private TLOpaClient opaClient;
    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String OPA_RESPONSE_KEY = "result";
    private static final String SYSTEM_POLICY = "system";
    private static final String APPLICATION_POLICY = "application";
    private ContextLogger defaultLogger;
    /**
     * Constructor
     * @param opa OPA instance
     * @param logger logger instance
     */

    public PolicyUtils(TLOpaClient opa,ContextLogger logger) {
        this.defaultLogger = logger;
        opaClient = opa;
    }

    class PolicyAttrs {
        String type;
        /**
         * Constructor
         * @param policyFullName full policy name
         */

        PolicyAttrs(String policyFullName) {
            String[] policyAttrs = policyFullName.split("\\.");
            type = policyAttrs[0];
        }
    }

    /**
     * Sort full policy names
     * @param unsortedPolicies unsorted policy names
     * @return list of sorted policies
     */
    public List<String> sortAvailablePolicies(List<String> unsortedPolicies) {
        defaultLogger.info("unsorted policies size .." + unsortedPolicies.size());
        unsortedPolicies.sort((p1, p2) -> {
            PolicyAttrs policyAttrs1 = new PolicyAttrs(p1);
            PolicyAttrs policyAttrs2 = new PolicyAttrs(p2);

            if (!policyAttrs1.type.equals(policyAttrs2.type)) {
                return policyAttrs1.type.equals(SYSTEM_POLICY) && policyAttrs2.type.equals(APPLICATION_POLICY) ? 1 : 0;
            } else {
                return 0;
            }
        });
        return unsortedPolicies;
    }

    /**
     * Verify specific policy by full policy name, and input
     * @param policyPackageName full policy name
     * @param data input for opa verification
     * @return true means allow, false means deny
     */
    public Single<Boolean> verifySinglePolicy(String policyPackageName, String data) {
        defaultLogger.info("verifySinglePolicy(): start ...");
        defaultLogger.info("data" + data.length());
        return opaClient.getDataWithInput(policyPackageName + ".allow", data)
                .map(response -> {
                    if (response.equals(EMPTY_OPA_RESPONSE)) {
                        defaultLogger.debug("Policy not found, deny by default");
                        return false;
                    } else {
                        //result will be in the format of: {"result":true}
                        defaultLogger.debug("Policy verification result of " + policyPackageName + ": " + response);
                        return JsonObject.fromJson(response)
                                .map(res -> res.getBoolean(OPA_RESPONSE_KEY))
                                .orElse(false);
                    }
                });
    }

}
