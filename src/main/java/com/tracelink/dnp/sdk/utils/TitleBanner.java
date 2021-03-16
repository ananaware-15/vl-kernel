package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class TitleBanner {


    private static final String BAR =
            "* ========================================";

    private static final String BANNER = "\n"
            + "*   ___                    __  __           _       _\n"
            + "*  / _ \\ _ __  _   _ ___  |  \\/  | ___   __| |_   _| | ___\n"
            + "* | | | | '_ \\| | | / __| | |\\/| |/ _ \\ / _` | | | | |/ _ \\\n"
            + "* | |_| | |_) | |_| \\__ \\ | |  | | (_) | (_| | |_| | |  __/\n"
            + "*  \\___/| .__/ \\__,_|___/ |_|  |_|\\___/ \\__,_|\\__,_|_|\\___|\n"
            + "*       |_|\n";


    /**
     * Log the module banner.
     *
     * @param logger        - Context logger
     * @param name          - Module name
     * @param moduleContext - Module context
     */
    public static void logBanner(ContextLogger logger, String name, ModuleContext moduleContext) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n")
                .append(BAR)
                .append(BANNER)
                .append("*** MODULE NAME: ")
                .append(name).append("\n")
                .append("*** SDK VERSION: ")
                .append(TLBaseVerticle.class.getPackage().getImplementationVersion()).append("\n")
                .append("*** MODULE CONTEXT: \n")
                .append("***   applicationName: ").append(moduleContext.getAppName()).append("\n")
                .append("***   applicationId: ").append(moduleContext.getApplicationId()).append("\n")
                .append("***   manifestId: ").append(moduleContext.getManifestId()).append("\n")
                .append("***   appversionId: ").append(moduleContext.getAppversionId()).append("\n")
                .append("***   deploymentName: ").append(moduleContext.getDeploymentName()).append("\n")
                .append(BAR)
                .append("\n");

        logger.info(sb.toString());
    }

    /**
     * Log the config.
     *
     * @param logger - Context logger
     * @param config - Config to log
     */
    public static void logConfig(ContextLogger logger, JsonObject config) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n")
                .append(BAR)
                .append("\n")
                .append("LOADED CONFIG: \n")
                .append(config.encodePrettily())
                .append("\n")
                .append(BAR)
                .append("\n");
        logger.info(sb.toString());
    }

    /**
     * Log config change.
     *
     * @param logger    - Context logger
     * @param oldConfig - Old configuration
     * @param newConfig - New configuration
     */
    public static void logConfigChange(ContextLogger logger,
                                       Map<String, Object> oldConfig,
                                       Map<String, Object> newConfig) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n")
                .append(BAR)
                .append("\n")
                .append("CONFIG CHANGE: \n")
                .append("  ORIGINAL CONFIG: \n")
                .append(Json.encodePrettily(oldConfig))
                .append("\n")
                .append("  NEW CONFIG: \n")
                .append(Json.encodePrettily(newConfig))
                .append("\n")
                .append(BAR)
                .append("\n");
        logger.info(sb.toString());
    }

    /**
     * Log an alert.
     *
     * @param logger - Context logger
     * @param alert  - Alert to log
     */
    public static void logAlert(ContextLogger logger, String alert) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n")
                .append(BAR)
                .append("\n")
                .append("ALERT: \n")
                .append("  ").append(alert)
                .append("\n")
                .append(BAR)
                .append("\n");
        logger.warn(sb.toString());
    }

    /**
     * Log a section.
     *
     * @param logger  - Context logger
     * @param section - Section to log
     */
    public static void logSection(ContextLogger logger, String section) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n")
                .append(BAR)
                .append("\n")
                .append(section)
                .append("\n")
                .append(BAR)
                .append("\n");
        logger.warn(sb.toString());
    }
}
