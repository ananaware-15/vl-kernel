package com.tracelink.dnp.sdk.authzclient.opa;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class DnpOpaInput {
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final String CLUSTER = "cluster";
    private static final String EMPTY = "empty";
    private static final String APPLICATION_ID = "applicationId";

    private static final String AUTHORIZATION_KEY = "authorization";
    private static final String DATA_KEY = "data";
    private static final String INITIATE_SOLUTION_TOPIC = "solution-builder:initiate-solution";
    private static final Set<String> SPECIAL_PERMISSIONS = Set.of(INITIATE_SOLUTION_TOPIC);
    private final JsonObject authorizationSection;
    private final JsonObject dataSection;
    private final String ownerId;
    private final ContextLogger logger;
    private final HeadersInternalRequestHeaderV2 internalHeader;

    /**
     * DnpOpaInput constructor
     *
     * @param authorizationSection The authz related information that will be used in verification
     * @param dataSection          The external data that will be used in verification
     * @param ownerId              The application owner id
     */
    private DnpOpaInput(JsonObject authorizationSection,
                        JsonObject dataSection,
                        String ownerId,
                        ContextLogger logger,
                        HeadersInternalRequestHeaderV2 internalHeader) {
        this.authorizationSection = authorizationSection;
        this.dataSection = dataSection;
        this.ownerId = ownerId;
        this.logger = logger;
        this.internalHeader = internalHeader;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    /**
     * @return true if the owner of the app is Prometheus
     */
    public boolean isAppOwnedByPrometheus() {
        return GlobalConstants.PROMETHEUS_OWNER_ID.equals(ownerId);
    }

    /**
     * @return true if the company of this user is Prometheus
     */
    public boolean userBelongsToPrometheusCompany() {
        return Optional.ofNullable(authorizationSection.getJsonObject("principal"))
                .map(principal -> principal.getJsonArray("CompanyMemberships"))
                .filter(companies -> companies.size() == 1)
                .map(companies -> companies.getJsonObject(0))
                .map(company -> company.getString("networkNodeId"))
                .map(GlobalConstants.PROMETHEUS_OWNER_ID::equals)
                .orElse(false);
    }

    /**
     * @return true if the user has a special role/permission that is permitted
     */
    public boolean userHasSpecialPermission() {
        Map<String, Object> stack = internalHeader.getStack();
        String requesterStackEntry1 = (String) stack.get("1");
        String requesterStackEntry2 = (String) stack.get("2");

        String currentAppName = internalHeader.getContext().getAppName();

        String appName1 = CallStackUtils.getAppName(requesterStackEntry1);
        String appName2 = CallStackUtils.getAppName(requesterStackEntry2);

        if (!currentAppName.equals(appName1) && !currentAppName.equals(appName2)) {
            // App name of either previous or second previous stack entry should always match the current app name
            // in this scenario
            logger.debug("Invalid app names in stack, special permission not found.");
            return false;
        }
        // Check for permitted event topic in stack history - this logic will be more generalized in the future
        Set<String> stackTopicNames = IntStream.range(0, stack.size())
                .mapToObj(i -> (String) stack.get(String.valueOf(i)))
                .map(CallStackUtils::getEventOrMessageTopicName)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());

        if (!stackTopicNames.contains(appendVersionToEventTopic(INITIATE_SOLUTION_TOPIC, 2))) {
            logger.debug("Permitted API missing in stack, special permission not found.");
            return false;
        }
        return findAppMembership(currentAppName, GlobalConstants.PROMETHEUS_OWNER_ID)
                .map(this::findSpecialPermission)
                .orElse(false);
    }

    private Optional<JsonObject> findAppMembership(String appName, String appOwnerId) {
        return Optional.ofNullable(authorizationSection.getJsonObject("principal"))
                .map(principal -> principal.getJsonArray("ApplicationMemberships"))
                .flatMap(appMemberships -> IntStream.range(0, appMemberships.size())
                        .mapToObj(appMemberships::getJsonObject)
                        .filter(membership -> appName.equals(membership.getString("applicationName")))
                        .filter(membership -> appOwnerId.equals(
                                membership.getString("applicationOwnerNetworkNodeId")))
                        .findAny());
    }

    private boolean findSpecialPermission(JsonObject appMembership) {
        JsonArray roles = appMembership.getJsonArray("roles");
        return IntStream.range(0, roles.size())
                .mapToObj(roles::getJsonObject)
                .anyMatch(role -> {
                    JsonArray permissions = role.getJsonArray("permissions");
                    return IntStream.range(0, permissions.size())
                            .mapToObj(permissions::getJsonObject)
                            .anyMatch(permission ->
                                    SPECIAL_PERMISSIONS.contains(permission.getString("permissionName")));
                });

    }

    private String appendVersionToEventTopic(String eventTopic, int version) {
        return eventTopic + ":v" + version;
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

        if (this.logger.getLicensePlate() != null) {
            inputPayload.put("licensePlate", this.logger.getLicensePlate());
        }

        return new JsonObject().put("input", inputPayload);
    }

    /**
     * Regenerate an existing DnpOpaInput.
     *
     * @param dnpOpaInput existing DnpOpaInput
     * @param data        data section of request
     * @return a DnpOpaInput
     */
    public static DnpOpaInput generate(DnpOpaInput dnpOpaInput, JsonObject data) {
        return new DnpOpaInput(dnpOpaInput.authorizationSection, data, dnpOpaInput.ownerId, dnpOpaInput.logger,
                dnpOpaInput.internalHeader);
    }

    /**
     * Generate a new DnpOpaInput.
     *
     * @param authzToken the authz token
     * @param headers    the headers
     * @param configMap  the config map
     * @param logger     the context logger
     * @return a DnpOpaInput
     */
    public static DnpOpaInput generate(JsonObject authzToken,
                                       HeadersInternalRequestHeaderV2 headers,
                                       Map<String, Object> configMap,
                                       ContextLogger logger) {
        return new DnpOpaInput(generateAuthorizationSection(authzToken, headers, configMap),
                null,
                headers.getContext().getOwnerId(),
                logger,
                headers);
    }

    /**
     * Generate full authorization info from context and current environment, application info
     *
     * @param authzToken - authzToken from incoming request
     * @param headers    - Headers (Internal request header V2)
     * @param configMap  - Module configuration
     * @return full authorization info in json format
     */
    static JsonObject generateAuthorizationSection(JsonObject authzToken,
                                                   HeadersInternalRequestHeaderV2 headers,
                                                   Map<String, Object> configMap) {
        JsonObject policyPayload = new JsonObject();
        policyPayload.put("environment", generateEnvironmentInfo(headers, configMap));
        policyPayload.put("action", generateActionInfo(headers));
        policyPayload.put("principal", authzToken);
        policyPayload.put("origin", generateOriginInformation(headers));
        policyPayload.put("stack", generateStackInfo(headers.getStack()));
        return policyPayload;
    }

    private static JsonObject generateStackInfo(Map<String, Object> stackMap) {
        return Objects.isNull(stackMap)
               ? new JsonObject()
               : JsonObject.of(stackMap);
    }

    private static JsonObject generateEnvironmentInfo(HeadersInternalRequestHeaderV2 headers,
                                                      Map<String, Object> configMap) {
        return Try.of(() -> buildEnvironmentObject(configMap, headers)).orElse(new JsonObject());
    }

    private static JsonObject buildEnvironmentObject(Map<String, Object> config,
                                                     HeadersInternalRequestHeaderV2 headers) {
        JsonObject envJson = new JsonObject();
        envJson.put("environment", Optional.ofNullable(ENVIRONMENT).orElse(EMPTY));
        envJson.put("cluster", Optional.ofNullable(config.get(CLUSTER)).orElse(EMPTY).toString());
        envJson.put("applicationName", config.get("appName"));
        envJson.put("dataspace", headers.getDataspace());
        envJson.put("currentTimeMillis", System.currentTimeMillis());
        envJson.put("applicationId", Optional.ofNullable(config.get(APPLICATION_ID)).orElse(EMPTY).toString());
        envJson.put("ownerId", headers.getContext().getOwnerId());
        envJson.put("contextualOwnerId", headers.getContextualOwner());
        envJson.put("processNetworkId", headers.getProcessNetworkId());
        return envJson;

    }

    private static JsonObject generateActionInfo(HeadersInternalRequestHeaderV2 headers) {
        JsonObject actionJson = new JsonObject();
        actionJson.put("currentMethod", headers.getEventName());
        return actionJson;
    }

    private static JsonObject generateOriginInformation(HeadersInternalRequestHeaderV2 headers) {
        JsonObject originJson = new JsonObject();
        String origin = headers.getFromMethod();
        if (StringUtils.isNotEmpty(origin)) {
            EventUtils.FromMethodInfo fromMethodInfo = EventUtils.parseFromMethod(origin);
            originJson.put("fromMethod", fromMethodInfo.getEventName());
            originJson.put("appName", fromMethodInfo.getAppName());
            originJson.put("environment", fromMethodInfo.getEnvironment());
        }
        return originJson;
    }
}
