package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.INITIAL_LP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_DATASPACE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_EVENTNAME;

public class Utils {

    /**
     * Pattern matching for GUID
     */
    private static final Pattern GUID_PATTERN = Pattern.compile(
            "^\\{?\\p{XDigit}{8}-\\p{XDigit}{4}-\\p{XDigit}{4}-\\p{XDigit}{4}-\\p{XDigit}{12}\\}?$"
    );

    /**
     * Create context logger.
     *
     * @param headers       - Internal request headers
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(HeadersInternalRequestHeaderV2 headers,
                                             String className,
                                             ModuleContext moduleContext) {

        return createBuilder(headers, moduleContext).createLogger(className);
    }

    /**
     * Create context logger.
     *
     * @param headers       - Internal request headers
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(HeadersInternalRequestHeaderV2 headers,
                                             Class<?> className,
                                             ModuleContext moduleContext) {

        return createBuilder(headers, moduleContext).createLogger(className);
    }

    /**
     * Create context logger.
     *
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param licensePlate  - License plate to create with logger
     * @param context       - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(String dataspace,
                                             String eventName,
                                             String ownerId,
                                             Class<?> className,
                                             String licensePlate,
                                             ModuleContext context) {

        return createBuilder(dataspace, eventName, context.getApplicationName(), ownerId, licensePlate, context)
                .createLogger(className);
    }

    /**
     * Create context logger.
     *
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param loggerName    - Logger name
     * @param licensePlate  - License plate to create with logger
     * @param context       - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(String dataspace,
                                             String eventName,
                                             String ownerId,
                                             String loggerName,
                                             String licensePlate,
                                             ModuleContext context) {

        return createBuilder(dataspace, eventName, context.getApplicationName(), ownerId, licensePlate, context)
                .createLogger(loggerName);
    }

    /**
     * Create context logger for applicationVerticle On Startup.
     *
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createStartUpLogger(Class<?> className,
                                                    ModuleContext moduleContext) {
        return createStartUpLogger(className, INITIAL_LP, moduleContext);
    }

    /**
     * Create context logger for applicationVerticle On Startup.
     *
     * @param className     - Class logger is for
     * @param licensePlate  - License plate
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createStartUpLogger(Class<?> className,
                                                    String licensePlate,
                                                    ModuleContext moduleContext) {
        String dataspace = STARTUP_DATASPACE;
        String eventName = STARTUP_EVENTNAME;
        String ownerId = PROMETHEUS_OWNER_ID;
        String callingAppName = Objects.isNull(moduleContext)
                ? StringUtils.EMPTY : moduleContext.getApplicationName();

        return getLoggingConfiguration(moduleContext)
                .map(loggingConfiguration ->
                        createBuilder(dataspace, eventName, callingAppName, ownerId, licensePlate, moduleContext)
                                .createLoggerWithLevelOnStartup(className, loggingConfiguration))
                .getOrElseGet(x ->
                        createBuilder(dataspace, eventName, callingAppName, ownerId, licensePlate, moduleContext)
                                .createLogger(className));
    }

    /**
     * Create context logger for applicationVerticle On Startup.
     *
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createStartUpLogger(String className,
                                                    ModuleContext moduleContext) {
        return createStartUpLogger(className, INITIAL_LP, moduleContext);
    }

    /**
     * Create context logger for On Startup.
     *
     * @param className     - Class logger is for
     * @param licensePlate  - License plate
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createStartUpLogger(String className,
                                                    String licensePlate,
                                                    ModuleContext moduleContext) {
        String dataspace = STARTUP_DATASPACE;
        String eventName = STARTUP_EVENTNAME;
        String ownerId = PROMETHEUS_OWNER_ID;
        String callingAppName = Objects.isNull(moduleContext)
                ? StringUtils.EMPTY : moduleContext.getApplicationName();

        return getLoggingConfiguration(moduleContext)
                .map(loggingConfiguration ->
                        createBuilder(dataspace, eventName, callingAppName, ownerId, licensePlate, moduleContext)
                                .createLoggerWithLevelOnStartup(className, loggingConfiguration))
                .getOrElseGet(x ->
                        createBuilder(dataspace, eventName, callingAppName, ownerId, licensePlate, moduleContext)
                                .createLogger(className));
    }

    private static Try<LoggingConfiguration> getLoggingConfiguration(ModuleContext moduleContext) {
        return Try.ofNullable(moduleContext)
                .map(ModuleContext::getConfigMap)
                .map(x -> new JsonObject(x).getJsonObject(ContextKeys.LOGGING_CONFIGURATION))
                .filter(Objects::nonNull)
                .map(entries -> entries.mapTo(LoggingConfiguration.class));
    }

    private static DnpLoggerFactory.Builder createBuilder(HeadersInternalRequestHeaderV2 headers,
                                                          ModuleContext moduleContext) {

        return createBuilder(headers.getDataspace(),
                headers.getEventName(),
                CallStackUtils.getCallingAppName(headers),
                headers.getContext().getOwnerId(),
                headers.getLicensePlate(),
                moduleContext)
                .withContextualOwner(headers.getContextualOwner())
                .withProcessNetworkId(headers.getProcessNetworkId())
                .withPartnerNetworkNodeId(headers.getPartnerNetworkNodeId());
    }

    private static DnpLoggerFactory.Builder createBuilder(String dataspace,
                                                          String eventName,
                                                          String callingAppName,
                                                          String ownerId,
                                                          String licensePlate,
                                                          ModuleContext moduleContext) {

        var logBuilder = DnpLoggerFactory.builder()
                .withDataspace(dataspace)
                .withEventName(eventName)
                .withCallingAppName(callingAppName)
                .withLicensePlate(licensePlate)
                .withOwnerId(ownerId);

        Try.ofNullable(moduleContext).onSuccess(c ->
                logBuilder.withModuleName(c.getModuleName())
                        .withApplication(c.getApplicationName())
                        .withProviderId(c.getProvider())
                        .withManifestId(c.getManifestId())
                        .withModuleVersion(c.getBuildName()));

        return logBuilder;
    }

    /**
     * Returns whether GUID is valid or not
     * @param guid guid in form string
     * @return true if guid is valid else false
     */
    public static boolean isValidGUID(String guid) {
        return GUID_PATTERN.matcher(guid).matches();
    }

    /**
     * Convert metadata keys from camelCase to snake_case
     *
     * @param metadata metadata with keys in camelCase
     * @return metadata with keys in snake_case
     */
    public static Map<String, String> convertMetadataKeysToSnakeCase(Map<String, String> metadata) {
        Map<String, String> result = new HashMap<>();
        metadata.keySet().forEach(key ->
                result.put(CaseUtils.camelCaseToSnakeCase(key), metadata.get(key)));
        return result;
    }

    /**
     * Returns true if a field is found, false if not.
     * @param obj       object to check
     * @param fieldName field name to check for
     * @return boolean true if found, false if not.
     */
    public static boolean hasField(com.tracelink.dnp.utils.parser.JsonObject obj, String fieldName) {
        if (obj == null) {
            return false;
        }

        Class<?> clazz = obj.getClass();
        try {
            Field field = clazz.getDeclaredField(fieldName);
            return field != null;
        } catch (NoSuchFieldException err) {
            return false;
        }
    }
}
