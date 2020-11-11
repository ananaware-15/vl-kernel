package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;

public class ApplicationContext {

    private static ModuleContext moduleContext;

    /**
     * Initialize the application context.
     *
     * @param context - Application context
     */
    public static synchronized void init(ModuleContext context) {
        if (moduleContext == null) {
            moduleContext = context;
        }
    }

    /**
     * Get the current application context.
     *
     * @return Module context for entire application
     */
    @Deprecated
    public static Try<ModuleContext> get() {
        return Try.ofNullable(moduleContext);
    }

    /**
     * Get current application name.
     *
     * @return App name
     */
    public static Try<String> getAppName() {
        return Try.ofNullable(moduleContext)
                .map(ModuleContext::getAppName)
                .filter(StringUtils::isNotEmpty);
    }

    /**
     * Get deployed directory.
     *
     * @return App name
     */
    public static Try<String> getRootDir() {
        return Try.ofNullable(moduleContext)
                    .map(ModuleContext::getDeployedAt)
                    .filter(StringUtils::isNotEmpty);
    }
}
