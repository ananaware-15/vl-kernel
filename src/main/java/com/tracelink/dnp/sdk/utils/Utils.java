package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.context.TLDBContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.RandomStringUtils;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

/**
 * @author bsingh
 * @Date 2019-02-13
 */
public class Utils {

    /**
     * Detects the credentials in the file system.
     *
     * @return File the file for the credentials
     */
    public static Object findAwsCredentials() {
        return DefaultCredentialsProvider.builder()
                .build();
    }

    /**
     * Create context logger.
     *
     * @param vertx        - vertx instance
     * @param dataspace    - dataspace for the context
     * @param eventName    - Event logger is in context for
     * @param ownerId      - Owner logger is in context for
     * @param className    - Class logger is for
     * @param licensePlate - License plate to create with logger
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx, String dataspace, String eventName,
                                             String ownerId, String className, String licensePlate) {

        return createBuilder(vertx, dataspace, eventName, ownerId, licensePlate).createLogger(className);
    }

    /**
     * Create context logger.
     *
     * @param vertx        - vertx instance
     * @param dataspace    - dataspace for the context
     * @param eventName    - Event logger is in context for
     * @param ownerId      - Owner logger is in context for
     * @param className    - Class logger is for
     * @param licensePlate - License plate to create with logger
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx, String dataspace,
                                             String eventName,
                                             String ownerId, Class<?> className, String licensePlate) {

        return createBuilder(vertx, dataspace, eventName, ownerId, licensePlate).createLogger(className);
    }

    /**
     * Create context logger for applicationVerticle On Startup.
     *
     * @param vertx        - vertx instance
     * @param dataspace    - dataspace for the context
     * @param eventName    - Event logger is in context for
     * @param ownerId      - Owner logger is in context for
     * @param className    - Class logger is for
     * @param licensePlate - License plate to create with logger
     * @return Logger
     */
    public static ContextLogger createStartUpLogger(Vertx vertx, String dataspace,
                                                    String eventName,
                                                    String ownerId, Class<?> className,
                                                    String licensePlate) {
        return getModuleContext()
                .map(ModuleContext::getConfigMap)
                .map(x -> new JsonObject(x)
                        .getJsonObject(ContextKeys.LOGGING_CONFIGURATION))
                .map(entries -> entries.mapTo(LoggingConfiguration.class))
                .map(loggingConfiguration -> createBuilder(vertx, dataspace, eventName, ownerId, licensePlate)
                        .createLoggerWithLevelOnStartup(className, loggingConfiguration))
                .getOrElseGet(x -> createBuilder(vertx, dataspace, eventName, ownerId, licensePlate)
                        .createLogger(className));
    }

    private static DnpLoggerFactory.Builder createBuilder(Vertx vertx, String dataspace, String eventName,
                                                          String ownerId, String licensePlate) {
        var logBuilder = DnpLoggerFactory.builder(vertx)
                .withDataspace(dataspace)
                .withEventName(eventName)
                .withLicensePlate(licensePlate)
                .withOwnerId(ownerId);

        getModuleContext()
                .onSuccess(c -> logBuilder.withModuleName(c.getModuleName())
                        .withApplication(c.getAppName())
                        .withProviderId(c.getProvider())
                        .withModuleVersion(c.getBuildName()));

        return logBuilder;
    }
}
