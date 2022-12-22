package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.List;

public interface TLOpaClient {

    /**
     * Get a document that requires input.
     *
     * @param dataPath path of requested document
     * @param input    input (must be in json format)
     * @return calculated document
     */
    Single<JsonObject> queryDataWithInput(String dataPath, String input);

    /**
     * @param dataPath the data path.
     * @return a json object contained at the specified data path.
     */
    Single<JsonObject> getDataForPath(String dataPath);

    /**
     * @param policiesFullName the policy full name.
     * @return a json object containing the specified policy.
     */
    Single<List<String>> getPoliciesRawContent(List<String> policiesFullName);

    /**
     * @param policyFullName the policy full name.
     * @return a json object containing the specified policy.
     */
    Single<String> getPolicyRawContent(String policyFullName);

    /**
     * @param policyFullName the policy full name.
     * @return a json object containing the specified policy.
     */
    Single<JsonObject> getPolicy(String policyFullName);
}
