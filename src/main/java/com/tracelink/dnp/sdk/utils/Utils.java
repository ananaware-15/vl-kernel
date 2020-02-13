package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;

import java.io.File;
import java.util.UUID;

import static java.util.Objects.nonNull;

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
     * Create context logger
     * @param vertx - vertx instance
     * @param dataspace - dataspace for the context
     * @param eventName - Event logger is in context for
     * @param ownerId - Owner logger is in context for
     * @param className - Class logger is for
     * @param licensePlate - License plate to create with logger
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx, String dataspace, String eventName,
            String ownerId, String className, String licensePlate) {
        var logBuilder = DnpLoggerFactory.builder(vertx)
                .withDataspace(dataspace)
                .withEventName(eventName)
                .withLicensePlate(licensePlate)
                .withOwnerId(ownerId);
        var moduleContext = ModuleContext.getModuleContext();
        moduleContext
                .onSuccess(c -> {
                    logBuilder.withModuleName(c.getModuleName())
                            .withApplication(c.getAppName())
                            .withProviderId(c.getProvider())
                            .withModuleVersion(c.getBuildName());
                });
        return logBuilder.createLogger(className);
    }

    /**
     * Create context logger
     * @param vertx - vertx instance
     * @param dataspace - dataspace for the context
     * @param eventName - Event logger is in context for
     * @param ownerId - Owner logger is in context for
     * @param className - Class logger is for
     * @param licensePlate - License plate to create with logger
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx, String dataspace, String eventName,
            String ownerId, Class<?> className, String licensePlate) {
        var logBuilder = DnpLoggerFactory.builder(vertx)
                .withDataspace(dataspace)
                .withEventName(eventName)
                .withLicensePlate(licensePlate)
                .withOwnerId(ownerId);
        var moduleContext = ModuleContext.getModuleContext();
        moduleContext
                .onSuccess(c -> {
                    logBuilder.withModuleName(c.getModuleName())
                            .withApplication(c.getAppName())
                            .withProviderId(c.getProvider())
                            .withModuleVersion(c.getBuildName());
                });
        return logBuilder.createLogger(className);
    }


}
