package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsonPromise extends Promise<String> {

    private final PolyglotInterop interop;

    /**
     * Construct JsonPromise.
     *
     * @param promiseBinding - Binding to Promise object
     * @param logger         - Logger
     * @param source         - Source single
     */
    public JsonPromise(Value promiseBinding, ContextLogger logger, Single<String> source, PolyglotInterop interop) {
        super(promiseBinding, logger, source);
        this.interop = interop;
    }

    @Override
    Value convertResponseToValue(String resp) {
        return interop.toGuestObjectFromJson(resp);
    }
}
