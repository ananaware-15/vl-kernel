package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;

public class ApplicationContext {

    private static ModuleContext moduleContext;

    /**
     * Initialize the application context.
     *
     * @param config - Application config
     */
    public static void init(JsonObject config) {
        moduleContext = ModuleContext.fromConfig(config);
    }

    /**
     * Initialize the application context.
     *
     * @param context - Application context
     */
    public static void init(ModuleContext context) {
        moduleContext = context;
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
