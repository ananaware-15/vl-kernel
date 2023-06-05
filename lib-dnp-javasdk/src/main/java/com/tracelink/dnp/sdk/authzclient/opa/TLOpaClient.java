package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.List;
import java.util.Map;

public interface TLOpaClient {

    /**
     * Get a document that requires input.
     *
     * @param input input (must be in json format)
     * @return calculated document
     */
    Single<JsonObject> queryEvaluatorWithInput(String input);

    /**
     * @return a Boolean denoting if the bundle is active and there is at least one policy.
     */
    Single<Boolean> isOpaReady();

    /**
     * @param policiesFullName the policy full name.
     * @return a map containing the policy name and the policy content if found.
     */
    Single<Map<String, String>> getPoliciesRawContent(List<String> policiesFullName);
}
