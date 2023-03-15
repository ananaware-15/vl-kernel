package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsonPromise extends Promise<String> {

    private final PolyglotInterop interop;

    /**
     * Construct JsonPromise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     * @param interop - Polyglot interoperability helper
     */
    public JsonPromise(PolyglotContext context, ContextLogger logger, Single<String> source, PolyglotInterop interop) {
        super(context, logger, source);
        this.interop = interop;
    }

    @Override
    Value convertResponseToValue(String resp) {
        return interop.toGuestObjectFromJson(resp);
    }
}
