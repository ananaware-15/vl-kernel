package com.tracelink.dnp.sdk.authzclient.opa;


import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.authorization.tokenv4.ApplicationMembership;
import com.tracelink.dnp.pojos.authorization.tokenv4.CompanyMembership;
import com.tracelink.dnp.pojos.authorization.tokenv4.ProcessNetworkMembership;
import com.tracelink.dnp.pojos.authorization.tokenv4.Roles;
import com.tracelink.dnp.pojos.authorization.tokenv4.User;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.impl.DefaultClaims;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.adminutils.authorization.PermissionUtils.generateObjectOperationPermissionName;
import static com.tracelink.dnp.sdk.authzclient.AuthzConstants.TokenClaimKeyName.USER;
import static com.tracelink.dnp.sdk.context.headers.membership.accessrole.AccessRoleImpl.getAccessRoleV2;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.CONDITION_HANDLER_EVENT;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.CONFIGURE_REMOTE_DEBUG;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.ENV_MANAGER_APP_NAME;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.LIBRARY_SOURCE_EVENT_NAME;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.CONFIGURE_HOT_RELOAD;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.MODULE_SOURCE_EVENT_NAME;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.TRANSACTION_MAIN_HANDLER_MESSAGE;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.TRANSACTION_TRANSITION_HANDLER_MESSAGE;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.TRANSITION_HANDLER_EVENT;
import static com.tracelink.dnp.sdk.context.transport.EventClientBase.TWR_ERROR_ROUTING__HANDLER_MESSAGE;

public class DnpOpaInput {
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final String CLUSTER = "cluster";
    private static final String EMPTY = "empty";
    private static final String APPLICATION_ID = "applicationId";

    private static final String AUTHORIZATION_KEY = "authorization";
    private static final String DATA_KEY = "data";
    private static final String INITIATE_SOLUTION_TOPIC = "solution-builder:initiate-solution";
    private static final Set<String> SPECIAL_PERMISSIONS = Set.of(INITIATE_SOLUTION_TOPIC);
    private static final Set<String> WORKFLOW_COMMON_HANDLERS = Set.of(
            CONDITION_HANDLER_EVENT,
            TRANSITION_HANDLER_EVENT);
    private static final Set<String> TRANSACTION_WORKFLOW_COMMON_HANDLERS = Set.of(
            TRANSACTION_MAIN_HANDLER_MESSAGE,
            TRANSACTION_TRANSITION_HANDLER_MESSAGE,
            TWR_ERROR_ROUTING__HANDLER_MESSAGE);
    private static final Set<String> SYSTEM_DEBUG_HANDLERS = Set.of(
            LIBRARY_SOURCE_EVENT_NAME,
            MODULE_SOURCE_EVENT_NAME,
            CONFIGURE_HOT_RELOAD,
            CONFIGURE_REMOTE_DEBUG);

    private static final Map<String, Set<String>> PASS_FREE_MAP_FOR_BASE_APPS =
            Map.ofEntries(
                    Map.entry("network-administration:get-solutionIds-by-appId",
                            Set.of("authorization-manager")),
                    Map.entry("network-administration:query-applicationInstantiatesService",
                            Set.of("authorization-manager", "solution-builder")),
                    Map.entry("network-administration:query-networkNodeRelationshipProcessNetwork",
                            Set.of("authorization-manager")),
                    Map.entry("network-administration:query-processNetworkAssociatesSolution",
                            Set.of("authorization-manager")),
                    Map.entry("network-administration:query-serviceAssociatesSolution",
                            Set.of("authorization-manager")),
                    Map.entry("environment-manager:query-deploymentInformation",
                            Set.of("authorization-manager")),
                    Map.entry("environment-manager:read-deploymentInformation",
                            Set.of("authorization-manager")),
                    Map.entry("authorization-manager:active-solution-messageService:network-administration:"
                                    + "msg-solution-activated",
                            Set.of("network-administration")),
                    Map.entry("network-administration:read-service",
                            Set.of("network-administration", "solution-builder")),
                    Map.entry("network-administration:batch-read-service",
                            Set.of("network-administration")),
                    Map.entry("application-manager:query-application",
                            Set.of("solution-builder")),
                    Map.entry("network-administration:query-service",
                            Set.of("solution-builder")),
                    Map.entry("network-administration:get-solutionId",
                            Set.of("solution-builder")),
                    Map.entry("network-administration:read-processNetwork",
                            Set.of("solution-builder")),
                    Map.entry("network-administration:activate-solution",
                            Set.of("solution-builder")),
                    Map.entry("authorization-manager:import-solutionpackage-activity-authorization-manager"
                                    + "-message-service-v2:authorization-manager:import-solutionpackage"
                                    + "-activity-request",
                            Set.of("solution-builder")),
                    Map.entry("authorization-manager:validation-solutionpackage-activity-authorization-manager"
                                    + "-message-service-v2:authorization-manager:validation-solutionpackage"
                                    + "-activity-request",
                            Set.of("solution-builder")),
                    Map.entry("network-administration:import-solutionpackage-activity-network-administration"
                                    + "-message-service-v2:network-administration:import-solutionpackage"
                                    + "-activity-request",
                            Set.of("solution-builder")),
                    Map.entry("network-administration:validation-solutionpackage-activity-network-administration"
                                    + "-message-service-v2:network-administration:validation-solutionpackage"
                                    + "-activity-request",
                            Set.of("solution-builder"))
            );

    private static final JsonObject DATA_SECTION_FOR_DERIVED_STANDARD_OPERATION_PERMISSION = new JsonObject()
            .put("includesMappedStandardObjectOperationPermission", true);
    private static final String VERSIONLESS_PATTERN = "([\\w:-]+):v\\d+";
    private final JsonObject authorizationSection;
    private final JsonObject dataSection;
    private final String ownerId;
    private final ContextLogger logger;
    private final HeadersInternalRequestHeaderV2 internalHeader;
    private String processingOperationPermission;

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
        this.ownerId = ownerId;
        this.logger = logger;
        this.internalHeader = internalHeader;
        this.dataSection = computePermissionAndReturnDefaultData(dataSection);
    }

    private JsonObject computePermissionAndReturnDefaultData(JsonObject dataSection) {
        //attempt to compute the operation permission based on the received necessary headers
        String objHeader = StringUtils.defaultIfEmpty(internalHeader.getBusinessObject(),
                internalHeader.getBaseObjectType());
        if (StringUtils.isNoneBlank(objHeader, internalHeader.getOperationType())) {
            String[] objectOperationSplit = StringUtils.split(objHeader, ":");
            if (objectOperationSplit.length > 1) {
                this.processingOperationPermission = generateObjectOperationPermissionName(
                        objectOperationSplit[0],
                        objectOperationSplit[1],
                        internalHeader.getOperationType());
                return dataSection instanceof HandlerVerificationContext ? null : dataSection;
            } else {
                logger.error("BaseType/subType header " + objHeader + " doesn't follow pattern <appName>:<objectType>");
            }
        }

        //generate the standard operation permission if possible
        if (StringUtils.isBlank(this.processingOperationPermission)
                && Objects.nonNull(dataSection) && dataSection instanceof HandlerVerificationContext) {
            var eventNameInfo = EventUtils.StandardEventNameInfo.parse(
                    ((HandlerVerificationContext) dataSection).getEventHandlerName());
            if (Objects.nonNull(eventNameInfo)) {
                this.processingOperationPermission = generateObjectOperationPermissionName(
                        eventNameInfo.getAppName(),
                        eventNameInfo.getObjectTypeName(),
                        eventNameInfo.getEventType().getOperationPermissionName());
                return DATA_SECTION_FOR_DERIVED_STANDARD_OPERATION_PERMISSION;
            }
            return null;
        }

        return dataSection;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    DnpOpaInput withSolutionId(String solutionId) {
        this.authorizationSection.getJsonObject("environment")
                .put("solutionId", solutionId);
        return this;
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
                .map(principal -> principal.at("CompanyMemberships", CompanyMembership[].class))
                .filter(companies -> companies.length == 1)
                .map(companies -> companies[0])
                .map(CompanyMembership::getNetworkNodeId)
                .map(GlobalConstants.PROMETHEUS_OWNER_ID::equals)
                .orElse(false);
    }

    /**
     * Determines if the passed in handler name is a workflow common handler and if this app called it.
     *
     * @param handlerName the name of the handler.
     * @return true if the handlerName is a workflow common handler and it was called by this app.
     */
    public boolean isWorkflowCommonInvokedByThisApp(String handlerName) {
        return WORKFLOW_COMMON_HANDLERS.contains(handlerName)
                && isCurrentAppLastCallingApp();
    }

    /**
     * Determines if the passed in handler name is a Transaction common handler.
     *
     * @param handlerName the name of the handler.
     * @return true if the handlerName is a transaction common handler.
     */
    public boolean isTransactionWorkflowCommonInvokedByThisApp(String handlerName) {
        return TRANSACTION_WORKFLOW_COMMON_HANDLERS.contains(handlerName);
    }

    /**
     * Determines if the passed in handler name is a system debug handler and if environment-manager called it.
     *
     * @param handlerName the name of the handler.
     * @return true if the handlerName is a system debug handler and it was called by environment-manager app.
     */
    public boolean isSystemDebugInvokedByEnvManager(String handlerName) {
        return SYSTEM_DEBUG_HANDLERS.contains(handlerName)
                && isLastCallingApp(ENV_MANAGER_APP_NAME);
    }

    private boolean isCurrentAppLastCallingApp() {
        return isLastCallingApp(internalHeader.getContext().getAppName());
    }

    private boolean isLastCallingApp(String expectedAppName) {
        Map<String, Object> stack = internalHeader.getStack();
        if (MapUtils.isNotEmpty(stack) && stack.size() >= 2) {
            var lastEntry = (String) stack.get(String.valueOf(stack.size() - 2));
            return StringUtils.equals(expectedAppName, CallStackUtils.getAppName(lastEntry));
        }
        return false;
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

    /**
     * TL-17227
     * This method is designed to be a temporary solution to a more complex resolution for an issue where in our system
     * sometimes system apps can have a newly activated solution that doesnt have any bundled policies yet,
     * and they need certain calls to work in order for those policies to get bundled
     * The reason these apps are involved in activating a new solution, but run into issues when their own
     * solutionId is being activated. The allowed enforcement points are above in PASS_FREE_MAP_FOR_BASE_APPS
     *
     * @param enforcementPoint - the enforcement point to check
     * @return true if this call should be allowed, regardless of OPA validation
     */
    public boolean checkInternalSystemCall(String enforcementPoint) {
        Pattern pattern = Pattern.compile(VERSIONLESS_PATTERN);
        Matcher matcher = pattern.matcher(enforcementPoint);
        if (matcher.find()) {
            var callingAppsSet = PASS_FREE_MAP_FOR_BASE_APPS.get(matcher.group(1));
            if (CollectionUtils.isNotEmpty(callingAppsSet)) {
                var callingApp = CallStackUtils.getCallingAppName(internalHeader);
                return callingAppsSet.contains(callingApp);
            }
        }
        return false;
    }

    private Optional<ApplicationMembership> findAppMembership(String appName, String appOwnerId) {
        return Optional.ofNullable(authorizationSection.getJsonObject("principal"))
                .map(principal -> principal.at("ApplicationMemberships", ApplicationMembership[].class))
                .flatMap(appMemberships -> Arrays.stream(appMemberships)
                        .filter(membership -> appName.equals(membership.getApplicationName())
                                && appOwnerId.equals(membership.getApplicationOwnerNetworkNodeId()))
                        .findAny());
    }

    private boolean findSpecialPermission(ApplicationMembership appMembership) {
        var principalMap = authorizationSection.getJsonObject("principal").getMap();
        var roles = (Roles) principalMap.get("Roles");
        return appMembership.getRoles()
                .stream()
                .map(roles::get)
                .flatMap(role -> role.getApplicationActions().stream())
                .anyMatch(SPECIAL_PERMISSIONS::contains);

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
        return this.toJson(null);
    }

    /**
     * Inserts the enforcementPoint field and then converts the TLOpaInput instance to a JsonObject.
     * This method allows the re-usage of the DnpOpaInput for multiple enforcement points without making a deep coppy
     * of the DnpOpaInput object and also being thread safe.
     *
     * @param enforcementPoint the enforcement point name that this opa input is used for.
     * @return json format input for OPA to use
     */
    public JsonObject toJson(String enforcementPoint) {
        JsonObject inputPayload = new JsonObject();
        if (this.authorizationSection != null) {
            inputPayload.put(AUTHORIZATION_KEY, authorizationSection);
        }

        if (StringUtils.isNotBlank(enforcementPoint)) {
            inputPayload.put("enforcementPoint", enforcementPoint);
        }

        if (this.dataSection != null) {
            inputPayload.put(DATA_KEY, dataSection);
        }

        if (this.logger.getLicensePlate() != null) {
            inputPayload.put("licensePlate", this.logger.getLicensePlate());
        }

        if (StringUtils.isNotBlank(processingOperationPermission)
                //this check will include processingOperationPermission to the opa request
                //only if the permission arrived at the target app that the permission is intended for.
                && StringUtils.equalsIgnoreCase(internalHeader.getContext().getAppName(),
                StringUtils.substringBefore(processingOperationPermission, ":"))) {
            inputPayload.put("processingOperationPermission", processingOperationPermission);
            //TO BE REMOVED when no policies are using this field anymore.
            //For now, it is included for backward compatibility
            if (!DATA_SECTION_FOR_DERIVED_STANDARD_OPERATION_PERMISSION.equals(this.dataSection)) {
                inputPayload.put("processingOperationsPermissions", new JsonArray(
                        List.of(processingOperationPermission)));
            }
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
    public static DnpOpaInput generate(Claims authzToken,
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
    static JsonObject generateAuthorizationSection(Claims authzToken,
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

    /**
     * Does a deep copy and translates the principal section of the opa input to token v2 structure.
     *
     * @return A new copy of the DnpOpaInput with a deep copy of the authorization.principal section.
     */
    //TODO remove when all policies have been fixed to accommodate the new authz token v4 structure
    public Try<DnpOpaInput> copyAndTranslatePrincipalToTokenV2Structure() {
        logger.debug("Converting the principal section of the opa input to tokenv2 structure");
        var startTime = System.currentTimeMillis();
        Try.CheckedSupplier<DnpOpaInput> action = () -> {
            Map<String, Object> copyMap = Maps.newHashMap();
            this.authorizationSection.getMap().forEach((key, value) -> {
                if (key.equals("principal")) {
                    var json = (JsonObject) value;
                    //deep coping the claims
                    Claims claims = new DefaultClaims();
                    claims.put("ApplicationMemberships",
                            json.at("ApplicationMemberships", ApplicationMembership[].class));
                    claims.put("CompanyMemberships",
                            json.at("CompanyMemberships", CompanyMembership[].class));
                    claims.put("ProcessNetworkMemberships",
                            json.at("ProcessNetworkMemberships", ProcessNetworkMembership[].class));
                    claims.put(USER, json.at(USER, User.class));
                    claims.put("Roles", json.at("Roles", Roles.class));
                    //translating the claims to v2
                    toTokenV2Claims(claims, logger);
                    copyMap.put("principal", claims);
                } else {
                    copyMap.put(key, value);
                }
            });
            return new DnpOpaInput(new JsonObject(copyMap), this.dataSection, this.ownerId, this.logger,
                    this.internalHeader);
        };
        return Try.of(action)
                .onSuccess(ign ->
                        logger.info("Successfully transformed opa input principal section structure from "
                                        + "tokenv4 to tokenv2 in {} ms",
                                System.currentTimeMillis() - startTime))
                .onFailure(throwable -> logger.error("Failed to transform opa input principal section structure "
                        + "from tokenv4 to tokenv2", throwable));
    }

    private static void toTokenV2Claims(Claims tokenV4Claims, ContextLogger log) {
        var roles4 = tokenV4Claims.get("Roles", Roles.class);
        if (tokenV4Claims.containsKey("ApplicationMemberships")) {
            var appMems4 = Arrays.stream(tokenV4Claims.get("ApplicationMemberships", ApplicationMembership[].class))
                    .map(mem4 -> getApplicationMembershipV2(log, roles4, mem4))
                    .toArray();
            tokenV4Claims.put("ApplicationMemberships", appMems4);
        }
        if (tokenV4Claims.containsKey("ProcessNetworkMemberships")) {
            var pnMems4 = Arrays.stream(tokenV4Claims.get("ProcessNetworkMemberships",
                            com.tracelink.dnp.pojos.authorization.tokenv4.ProcessNetworkMembership[].class))
                    .map(mem4 -> getProcessNetworkMembershipV2(log, roles4, mem4))
                    .toArray();
            tokenV4Claims.put("ProcessNetworkMemberships", pnMems4);
        }
        tokenV4Claims.remove("Roles");
    }

    private static com.tracelink.dnp.pojos.authorization
            .tokenv2.ProcessNetworkMembership getProcessNetworkMembershipV2(ContextLogger log,
                                                                            Roles roles4,
                                                                            ProcessNetworkMembership mem4) {
        var roles2 = mem4.getRoles().stream()
                .map(roleId -> {
                    var role4 = roles4.get(roleId);
                    if (Objects.isNull(role4)) {
                        log.error("Failed to find role with id {} when translating "
                                + "opa input from tokenv4 to tokenv2", roleId);
                        return null;
                    } else {
                        return getAccessRoleV2(mem4.getNetworkNodeId(), roleId, role4);
                    }
                })
                .filter(Objects::nonNull)
                .collect(Collectors.toList());

        return new com.tracelink.dnp.pojos.authorization.tokenv2.ProcessNetworkMembership()
                .withId(mem4.getId())
                .withNetworkNodeId(mem4.getNetworkNodeId())
                .withProcessNetworkId(mem4.getProcessNetworkId())
                .withProcessNetworkName(mem4.getProcessNetworkName())
                .withProcessNetworkOwnerNetworkNodeId(mem4.getProcessNetworkOwnerNetworkNodeId())
                .withRoles(roles2);
    }

    private static com.tracelink.dnp.pojos.authorization
            .tokenv2.ApplicationMembership getApplicationMembershipV2(ContextLogger log,
                                                                      Roles roles4,
                                                                      ApplicationMembership mem4) {
        var roles2 = mem4.getRoles().stream()
                .map(roleId -> {
                    var role4 = roles4.get(roleId);
                    if (Objects.isNull(role4)) {
                        log.error("Failed to find role with id {} when translating "
                                + "opa input from tokenv4 to tokenv2", roleId);
                        return null;
                    } else {
                        return getAccessRoleV2(mem4.getNetworkNodeId(), roleId, role4);
                    }
                })
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        return new com.tracelink.dnp.pojos.authorization.tokenv2.ApplicationMembership()
                .withId(mem4.getId())
                .withServiceId(mem4.getServiceId())
                .withNetworkNodeId(mem4.getNetworkNodeId())
                .withApplicationOwnerNetworkNodeId(mem4.getApplicationOwnerNetworkNodeId())
                .withApplicationName(mem4.getApplicationName())
                .withRoles(roles2);
    }
}
