package com.tracelink.dnp.sdk.graal.module;

import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;

public class Require {

    // This overload registers the require function globally in the engine scope

    /**
     * Registers the require function globally in the engine scope.
     *
     * @param context - Graal context
     * @param folder  - Source file folder
     * @return New Module instance
     */
    public static Module enable(Context context, Folder folder) {
        Value global = context.getBindings("js");
        return enable(context, folder, global);
    }

    /**
     * Register the require function in a specific Binding.  It is useful when reusing the same script engine across
     * multiple threads (each thread should have his own global scope defined through the binding that
     * is passed as an argument).
     *
     * @param context  - Graal context
     * @param folder   - Source file folder
     * @param bindings - Bindings
     * @return New Module instance
     */
    public static Module enable(Context context, Folder folder, Value bindings) {

        Value module = context.eval("js", "({})");
        Value exports = context.eval("js", "({})");

        Module created = new Module(context, folder, new ModuleCache(), "<main>",
                module, exports, null, null);

        created.setLoaded();

        bindings.putMember("require", created);
        bindings.putMember("module", module);
        bindings.putMember("exports", exports);

        return created;
    }
}
