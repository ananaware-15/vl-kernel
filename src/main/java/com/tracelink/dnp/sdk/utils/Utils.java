package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleClassLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;

import java.io.File;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Objects;

public class Utils {

    public static final String STARTUP_DATASPACE = "default";
    public static final String STARTUP_EVENTNAME = "startup";
    public static final String STARTUP_OWNERID = "prometheus";

    /**
     * Create context logger.
     *
     * @param vertx         - vertx instance
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx,
                                             String dataspace,
                                             String eventName,
                                             String ownerId,
                                             String className,
                                             ModuleContext moduleContext) {
        return createLogger(vertx, dataspace, eventName, ownerId, className, null, moduleContext);
    }

    /**
     * Create context logger.
     *
     * @param vertx         - vertx instance
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param licensePlate  - License plate to create with logger
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx,
                                             String dataspace,
                                             String eventName,
                                             String ownerId,
                                             String className,
                                             String licensePlate,
                                             ModuleContext moduleContext) {

        return createBuilder(vertx, dataspace, eventName, ownerId, licensePlate, moduleContext)
                .createLogger(className);
    }

    /**
     * Create context logger.
     *
     * @param vertx         - vertx instance
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx,
                                             String dataspace,
                                             String eventName,
                                             String ownerId,
                                             Class<?> className,
                                             ModuleContext moduleContext) {
        return createLogger(vertx, dataspace, eventName, ownerId, className, null, moduleContext);
    }

    /**
     * Create context logger.
     *
     * @param vertx         - vertx instance
     * @param dataspace     - dataspace for the context
     * @param eventName     - Event logger is in context for
     * @param ownerId       - Owner logger is in context for
     * @param className     - Class logger is for
     * @param licensePlate  - License plate to create with logger
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createLogger(Vertx vertx,
                                             String dataspace,
                                             String eventName,
                                             String ownerId,
                                             Class<?> className,
                                             String licensePlate,
                                             ModuleContext moduleContext) {

        return createBuilder(vertx, dataspace, eventName, ownerId, licensePlate, moduleContext)
                .createLogger(className);
    }

    /**
     * Create context logger for applicationVerticle On Startup.
     *
     * @param vertx         - vertx instance
     * @param className     - Class logger is for
     * @param moduleContext - Module context
     * @return Logger
     */
    public static ContextLogger createStartUpLogger(Vertx vertx,
                                                    Class<?> className,
                                                    ModuleContext moduleContext) {
        String dataspace = STARTUP_DATASPACE;
        String eventName = STARTUP_EVENTNAME;
        String ownerId = STARTUP_OWNERID;

        return Try.ofNullable(moduleContext)
                .map(ModuleContext::getConfigMap)
                .map(x -> new JsonObject(x).getJsonObject(ContextKeys.LOGGING_CONFIGURATION))
                .filter(Objects::nonNull)
                .map(entries -> entries.mapTo(LoggingConfiguration.class))
                .map(loggingConfiguration ->
                        createBuilder(vertx, dataspace, eventName, ownerId, null, moduleContext)
                                .createLoggerWithLevelOnStartup(className, loggingConfiguration))
                .getOrElseGet(x ->
                        createBuilder(vertx, dataspace, eventName, ownerId, null, moduleContext)
                                .createLogger(className));
    }

    private static DnpLoggerFactory.Builder createBuilder(Vertx vertx,
                                                          String dataspace,
                                                          String eventName,
                                                          String ownerId,
                                                          String licensePlate,
                                                          ModuleContext moduleContext) {

        var logBuilder = DnpLoggerFactory.builder(vertx)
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

    /**
     * Create a class loader based on the module class path
     * @param moduleContext     - module context
     * @return                  - module class loader
     */
    public Single<ClassLoader> getModuleClassLoader(ModuleContext moduleContext) {

//        return Try.of(() -> {
//            File file = new File(moduleContext.getJar());
//            URL url = file.toURI().toURL();          // file:/c:/myclasses/
//            URL[] urls = new URL[]{url};
//            return (ClassLoader)new URLClassLoader(urls, Utils.class.getClassLoader());
//        }).toSingle();
        System.out.println("Module class loader is " + ModuleClassLoader.getModuleClassLoader().getName());
        return Single.just(ModuleClassLoader.getModuleClassLoader());
//        return Try.of(() -> {
//            File file = new File(moduleContext.getJar());
//            URL url = file.toURI().toURL();
//            URL[] urls = new URL[]{url};
//            URLClassLoader moduleClassLoader = (URLClassLoader)this.getClass().getClassLoader();
//            Class urlClass = URLClassLoader.class;
//            Method method = urlClass.getDeclaredMethod("addURL", new Class[]{URL.class});
//            method.setAccessible(true);
//            method.invoke(moduleClassLoader, urls);
//            return (ClassLoader)moduleClassLoader;
//        }).toSingle();
    }
}
