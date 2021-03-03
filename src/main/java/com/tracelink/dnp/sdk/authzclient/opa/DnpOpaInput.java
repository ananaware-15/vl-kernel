package com.tracelink.dnp.sdk.authzclient.opa;


import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Optional;

public class DnpOpaInput {
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final String CLUSTER = "cluster";
    private static final String EMPTY = "empty";
    private static final String APPLICATION_ID = "applicationId";

    private static final String AUTHORIZATION_KEY = "authorization";
    private static final String DATA_KEY = "data";
    private final JsonObject authorizationSection;
    private final JsonObject dataSection;


    /**
     * DnpOpaInput constructor
     *
     * @param authorizationSection The authz related information that will be used in verification
     * @param dataSection          The external data that will be used in verification
     */
    private DnpOpaInput(JsonObject authorizationSection, JsonObject dataSection) {
        this.authorizationSection = authorizationSection;
        this.dataSection = dataSection;
    }

    /**
     * @return true if the owner is Prometheus
     */
    public boolean hasPrometheusAsOwner() {
        List<String> appMemberships = authorizationSection.at("principal.ApplicationMemberships",
                TypeReferences.LIST_STRING);
        if (CollectionUtils.isNotEmpty(appMemberships)) {
            return new JsonArray(appMemberships)
                    .stream()
                    .map(JsonObject::mapFrom)
                    .filter(Try::isSuccess)
                    .map(Try::get)
                    .map(appMembership -> appMembership.getString("applicationOwner"))
                    .filter(StringUtils::isNotEmpty)
                    .anyMatch(GlobalConstants.PROMETHEUS_OWNER_ID::equals);
        }

        return false;
    }

    /**
     * Convert TLOpaInput instance to JsonObject
     *
     * @return json format input for OPA to use
     */
    public JsonObject toJson() {
        JsonObject inputPayload = new JsonObject();
        if (this.authorizationSection != null) {
            inputPayload.put(AUTHORIZATION_KEY, authorizationSection);
        }

        if (this.dataSection != null) {
            inputPayload.put(DATA_KEY, dataSection);
        }

        return new JsonObject().put("input", inputPayload);
    }

    public static DnpOpaInput generate(DnpOpaInput dnpOpaInput, JsonObject data) {
        return new DnpOpaInput(dnpOpaInput.authorizationSection, data);
    }

    public static DnpOpaInput generate(JsonObject authzToken,
                                       EventInfo eventInfo,
                                       Map<String, Object> configMap,
                                       Map<String, Object> stackInfo) {
        return new DnpOpaInput(generateAuthorizationSection(authzToken, eventInfo, configMap, stackInfo), null);
    }

    /**
     * Generate full authorization info from context and current environment, application info
     *
     * @param authzToken - authzToken from incoming request
     * @param eventInfo  - Event information instance
     * @param configMap  - Module configuration
     * @param stackMap   - Stack information
     * @return full authorization info in json format
     */
    static JsonObject generateAuthorizationSection(JsonObject authzToken,
                                                   EventInfo eventInfo,
                                                   Map<String, Object> configMap,
                                                   Map<String, Object> stackMap) {
        JsonObject policyPayload = new JsonObject();
        policyPayload.put("environment", generateEnvironmentInfo(eventInfo, configMap));
        policyPayload.put("action", generateActionInfo(eventInfo));
        policyPayload.put("principal", authzToken);
        policyPayload.put("origin", generateOriginInformation(eventInfo.getCallingMethod()));
        policyPayload.put("stack", generateStackInfo(stackMap));
        return policyPayload;
    }

    private static JsonObject generateStackInfo(Map<String, Object> stackMap) {
        JsonObject stackJson = new JsonObject();
        if (stackMap == null) {
            return stackJson;
        }
        for (int i = 0; i < stackMap.size(); ++i) {
            String index = String.valueOf(i);
            stackJson.put(index, stackMap.get(index));
        }
        return stackJson;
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
        if (StringUtils.isNotEmpty(origin)) {
            EventUtils.FromMethodInfo fromMethodInfo = EventUtils.parseFromMethod(origin);
            originJson.put("fromMethod", fromMethodInfo.getEventName());
            originJson.put("appName", fromMethodInfo.getAppName());
            originJson.put("environment", fromMethodInfo.getEnvironment());
        }
        return originJson;
    }
}
