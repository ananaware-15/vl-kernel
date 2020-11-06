package com.tracelink.dnp.sdk.graal.module;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

public class Require {

    /**
     * Registers the require function globally in the engine scope.
     *
     * @param context - Graal context
     * @param folder  - Source file folder
     * @param logger  - Logger
     * @return New Module instance
     */
    public static Module enable(Context context, Folder folder, ContextLogger logger) {
        Value global = context.getBindings(JsUtils.LANG);
        return enable(context, folder, global, logger);
    }

    /**
     * Register the require function in a specific Binding.  It is useful when reusing the same script engine across
     * multiple threads (each thread should have his own global scope defined through the binding that
     * is passed as an argument).
     *
     * @param context  - Graal context
     * @param folder   - Source file folder
     * @param bindings - Bindings
     * @param logger  - Logger
     * @return New Module instance
     */
    public static Module enable(Context context, Folder folder, Value bindings, ContextLogger logger) {

        Value module = context.eval(Source.newBuilder(JsUtils.LANG, "({})", "module")
                .internal(true)
                .buildLiteral());
        Value exports = context.eval(Source.newBuilder(JsUtils.LANG, "({})", "exports")
                .internal(true)
                .buildLiteral());

        Module created = new Module(context, folder, folder, new ModuleCache(), "<main>",
                module, exports, null, null, logger);

        created.setLoaded();

        bindings.putMember("require", created);
        bindings.putMember("module", module);
        bindings.putMember("exports", exports);

        return created;
    }
}
