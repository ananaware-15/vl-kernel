package com.tracelink.dnp.sdk.authzclient.utils;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collector;

public class OpaUtils {

    private static final String CLUSTER = "cluster";
    private static final String EMPTY = "empty";
    private static final String APPLICATION_ID = "applicationId";
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();

    /**
     * Generate full authorization info from context and current environment, application info
     * @param context context from incoming request
     * @param authzToken authzToken from incoming request
     * @param caller calling method
     * @return full authorization info in json format
     */
    public static String generateFullAuthorizationInfo(Context context, String authzToken, String caller) {
        JsonObject fullAuthzInfoJson = new JsonObject();
        fullAuthzInfoJson.put("environment", generateEnvironmentInfo(context));
        fullAuthzInfoJson.put("action", generateActionInfo(context));
        fullAuthzInfoJson.put("principal", JsonObject.fromJson(authzToken).get());
        fullAuthzInfoJson.put("origin", generateOriginInformation(caller));
        return fullAuthzInfoJson.toString();
    }

    private static JsonObject generateEnvironmentInfo(Context context) {
        JsonObject envJson = new JsonObject();
        envJson.put("environment", Optional.ofNullable(ENVIRONMENT).orElse(EMPTY));
        envJson.put("cluster", Optional.ofNullable(context.configuration().get(CLUSTER))
                .orElse(EMPTY).toString());
        envJson.put("applicationName", context.eventHeaders().appName());
        envJson.put("dataspace", context.eventHeaders().dataspace());
        envJson.put("currentTimeMillis", System.currentTimeMillis());
        envJson.put("applicationId", Optional.ofNullable(context.configuration().get(APPLICATION_ID))
                .orElse(EMPTY).toString());
        return envJson;
    }

    private static JsonObject generateActionInfo(Context context) {
        JsonObject actionJson = new JsonObject();
        actionJson.put("currentMethod", context.eventHeaders().eventTopic());
        return actionJson;
    }

    private static JsonObject generateOriginInformation(String origin) {
        JsonObject originJson = new JsonObject();
        EventUtils.FromMethodInfo fromMethodInfo = EventUtils.parseFromMethod(origin);
        originJson.put("fromMethod", fromMethodInfo.getEventName());
        originJson.put("appName", fromMethodInfo.getAppName());
        originJson.put("environment", fromMethodInfo.getEnvironment());
        return originJson;
    }

    /**
     *
     * @param policies policies from opa
     * @param currPolicyMap  the current policy map from TLPolicyLoader
     * @return completable
     */
    public static Single<Map<String, String>> parsePolicies(io.vertx.core.json.JsonObject policies,
                                                            Map<String, String> currPolicyMap) {
        JsonArray results = policies.getJsonArray("result");

        return results.stream()
                .filter(Objects::nonNull)
                .map(io.vertx.core.json.JsonObject.class::cast)
                .map(policy -> policy.getString("id"))
                .peek(id -> currPolicyMap.put(UUID.randomUUID().toString(), id))
                .findAny()
                .map(x -> Single.defer(() -> Single.just(currPolicyMap)))
                .orElseGet(() -> Single.error(new IllegalArgumentException("No policies found in OPA")));
    }
}
