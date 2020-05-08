package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.utils.functional.Try;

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
    public static Try<ModuleContext> get() {
        return Try.ofNullable(moduleContext);
    }
}
