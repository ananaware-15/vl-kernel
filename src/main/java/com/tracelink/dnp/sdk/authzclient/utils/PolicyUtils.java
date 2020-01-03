package com.tracelink.dnp.sdk.authzclient.utils;

import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.List;

public class PolicyUtils {

    private TLOpaClient opaClient;

    private static final String EMPTY_OPA_RESPONSE = "{}";
    private static final String OPA_RESPONSE_KEY = "result";
    private static final String SYSTEM_POLICY = "System";
    private static final String APPLICATION_POLICY = "Application";
    private static final String ANY = "ANY";

    public PolicyUtils(TLOpaClient opa) {
        opaClient = opa;
    }

    class PolicyAttrs {
        String type;
        String environment;
        String dataspace;
        String appName;
        public PolicyAttrs(String policyFullName) {
            String[] policyAttrs = policyFullName.split("\\.");
            type = policyAttrs[0];
            environment = policyAttrs[1];
            dataspace = policyAttrs[2];
            appName = policyAttrs[3];
        }
    }

    public List<String> sortAvailablePolicies(List<String> unsortedPolicies) {
        unsortedPolicies.sort((p1, p2) -> {
            PolicyAttrs policyAttrs1 = new PolicyAttrs(p1);
            PolicyAttrs policyAttrs2 = new PolicyAttrs(p2);

            if (!policyAttrs1.type.equals(policyAttrs2.type)) {
                return policyAttrs1.type.equals(SYSTEM_POLICY) && policyAttrs2.type.equals(APPLICATION_POLICY) ? 1 : 0;
            } else if (!policyAttrs1.environment.equals(policyAttrs2.environment)) {
                return policyAttrs1.environment.equals(ANY) ? 1 : -1;
            } else if (!policyAttrs1.dataspace.equals(policyAttrs2.dataspace)) {
                return policyAttrs1.dataspace.equals(ANY) ? 1 : -1;
            } else if (!policyAttrs1.appName.equals(policyAttrs2.appName)) {
                return policyAttrs1.appName.equals(ANY) ? 1 : -1;
            } else {
                return 0;
            }
        });
        return unsortedPolicies;
    }

    public Single<Boolean> verifySinglePolicy(String policyPackageName, String data) {
        return opaClient.getDataWithInput(policyPackageName, data)
                .map(response -> {
                    if (response.equals(EMPTY_OPA_RESPONSE)) {
                        throw new HttpCodedException(HandlerErrorCode._403_FORBIDDEN, "Policy not found, deny by default");
                    } else {
                        //result will be in the format of: {"result":true}
                        return JsonObject.fromJson(response)
                                .map(res -> res.getBoolean(OPA_RESPONSE_KEY))
                                .orElse(false);
                    }
                });
    }
}
