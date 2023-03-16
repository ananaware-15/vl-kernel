package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsonPromise extends Promise<String> {

    /**
     * Construct JsonPromise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     */
    public JsonPromise(PolyglotContext context, ContextLogger logger, Single<String> source) {
        super(context, logger, source);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return context.getInterop().toGuestObjectFromJson(resp);
    }
}
