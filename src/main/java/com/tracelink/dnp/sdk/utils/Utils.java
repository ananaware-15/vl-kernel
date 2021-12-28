package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;

import java.util.Objects;
import java.util.UUID;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_DATASPACE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_EVENTNAME;

public class Utils {

    /**
     * Create context logger.
     *
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(String dataspace,
                                             String eventName,
                                             String ownerId,
                                             String className,
                                             ModuleContext moduleContext) {
        return createLogger(dataspace, eventName, ownerId, className, null, moduleContext);
    }

    /**
     * Create context logger.
     *
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param licensePlate  - License plate to create with logger
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(String dataspace,
                                             String eventName,
                                             String ownerId,
                                             String className,
                                             String licensePlate,
                                             ModuleContext moduleContext) {

        return createBuilder(dataspace, eventName, ownerId, licensePlate, moduleContext)
                .createLogger(className);
    }

    /**
     * Create context logger.
     *
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(String dataspace,
                                             String eventName,
                                             String ownerId,
                                             Class<?> className,
                                             ModuleContext moduleContext) {
        return createLogger(dataspace, eventName, ownerId, className, null, moduleContext);
    }

    /**
     * Create context logger.
     *
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param licensePlate  - License plate to create with logger
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(String dataspace,
                                             String eventName,
                                             String ownerId,
                                             Class<?> className,
                                             String licensePlate,
                                             ModuleContext moduleContext) {

        return createBuilder(dataspace, eventName, ownerId, licensePlate, moduleContext)
                .createLogger(className);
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
        return createStartUpLogger(className.getName(), moduleContext);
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
        String dataspace = STARTUP_DATASPACE;
        String eventName = STARTUP_EVENTNAME;
        String ownerId = PROMETHEUS_OWNER_ID;

        return Try.ofNullable(moduleContext)
                .map(ModuleContext::getConfigMap)
                .map(x -> new JsonObject(x).getJsonObject(ContextKeys.LOGGING_CONFIGURATION))
                .filter(Objects::nonNull)
                .map(entries -> entries.mapTo(LoggingConfiguration.class))
                .map(loggingConfiguration ->
                        createBuilder(dataspace, eventName, ownerId, null, moduleContext)
                                .createLoggerWithLevelOnStartup(className, loggingConfiguration))
                .getOrElseGet(x ->
                        createBuilder(dataspace, eventName, ownerId, null, moduleContext)
                                .createLogger(className));
    }

    private static DnpLoggerFactory.Builder createBuilder(String dataspace,
                                                          String eventName,
                                                          String ownerId,
                                                          String licensePlate,
                                                          ModuleContext moduleContext) {

        var logBuilder = DnpLoggerFactory.builder()
                .withDataspace(dataspace)
                .withEventName(eventName)
                .withLicensePlate(licensePlate)
                .withOwnerId(ownerId);

        Try.ofNullable(moduleContext).onSuccess(c ->
                logBuilder.withModuleName(c.getModuleName())
                        .withApplication(c.getAppName())
                        .withProviderId(c.getProvider())
                        .withModuleVersion(c.getBuildName()));

        return logBuilder;
    }
}
