package com.tracelink.dnp.sdk.authzclient.utils;

import com.tracelink.dnp.sdk.authzclient.policy.EventInfo;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

public class DnpOpaUtils {
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final String CLUSTER = "cluster";
    private static final String EMPTY = "empty";
    private static final String APPLICATION_ID = "applicationId";

    /**
     * Generate full authorization info from context and current environment, application info
     * @param token     - authzToken from incoming request
     * @param eventInfo - Event information instance
     * @param configMap - Module configuration
     * @return full authorization info in json format
     */
    public static String generatePolicyInputPayload(JsonObject token,
                                                    EventInfo eventInfo,
                                                    Map<String, Object> configMap) {
        JsonObject policyPayload = new JsonObject();
        policyPayload.put("environment", generateEnvironmentInfo(eventInfo, configMap));
        policyPayload.put("action", generateActionInfo(eventInfo));
        policyPayload.put("principal", token);
        policyPayload.put("origin", generateOriginInformation(eventInfo.getCallingMethod()));
        return policyPayload.toString();
    }

    private static JsonObject generateEnvironmentInfo(EventInfo info, Map<String, Object> configMap) {
        return Try.of(() -> buildEnvironmentObject(configMap, info)).orElse(new JsonObject());
    }

    private static JsonObject buildEnvironmentObject(Map<String, Object> config, EventInfo info) {
        JsonObject envJson = new JsonObject();
        envJson.put("environment", Optional.ofNullable(ENVIRONMENT).orElse(EMPTY));
        envJson.put("cluster", Optional.ofNullable(config.get(CLUSTER)).orElse(EMPTY).toString());
        envJson.put("applicationName", config.get("appName"));
        envJson.put("dataspace", info.getRequestDataspace());
        envJson.put("currentTimeMillis", System.currentTimeMillis());
        envJson.put("applicationId", Optional.ofNullable(config.get(APPLICATION_ID)).orElse(EMPTY).toString());
        return envJson;

    }

    private static JsonObject generateActionInfo(EventInfo info) {
        JsonObject actionJson = new JsonObject();
        actionJson.put("currentMethod", info.getCurrentEventTopic());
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

}
