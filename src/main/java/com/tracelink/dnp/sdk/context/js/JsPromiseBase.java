package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public abstract class JsPromiseBase<T> implements JsPromise {

    public static final String SIG = uuid();
    private final Single<T> source;
    private final GraalContext context;
    private final ContextLogger logger;

    /**
     * Construct JsPromiseBase.
     *
     * @param source  - Source Single
     * @param context - Graal context
     * @param logger  - Logger
     */
    public JsPromiseBase(Single<T> source, GraalContext context, ContextLogger logger) {
        this.source = source;
        this.context = context;
        this.logger = logger;
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        source.toObservable()
                .blockingSubscribe(resp -> tryResolve(resp, onResolve, onReject),
                        ex -> onReject.execute(exToValue(ex)));
    }

    abstract Value convertResponseToValue(T resp);

    private void tryResolve(T resp, Value onResolve, Value onReject) {
        logger.debug("JsJava: tryResolve resp={}", resp);
        try {
            Value data = convertResponseToValue(resp);
            onResolve.execute(data);
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        logger.error("JsJava: Java call failed", ex);
        JsError jsError = new JsError(ex);

        String errSource = ERROR_TEMPLATE
                .replace("#NAME#", jsError.getName().replace("Exception", "Error"))
                .replaceAll("#MESSAGE#", jsError.getMessage())
                .replace("#STACK#", jsError.getStack());

        return context.getContext().eval(JsUtils.LANG, errSource);
    }

    private static final String ERROR_TEMPLATE = ""
            + "let err;\n"
            + "try {\n"
            + "    err = new #NAME#(`#MESSAGE#`);\n"
            + "} catch {\n"
            + "    err = new Error(`#MESSAGE#`);\n"
            + "}\n"
            + "err.stack = `#STACK#`;\n"
            + "err;";
}
