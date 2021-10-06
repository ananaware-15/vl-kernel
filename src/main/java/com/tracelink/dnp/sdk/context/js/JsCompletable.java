package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Completable;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class JsCompletable implements JsPromise {

    private final Completable source;
    private final GraalContext context;
    private final ContextLogger logger;

    /**
     * Construct JsCompletable.
     *
     * @param source  - Source Completable
     * @param context - Graal context
     * @param logger  - Logger
     */
    public JsCompletable(Completable source, GraalContext context, ContextLogger logger) {
        this.source = source;
        this.context = context;
        this.logger = logger;
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        source.toObservable()
                .blockingSubscribe(x -> { /* Required by interface but not used */ },
                        ex -> onReject.execute(exToValue(ex)),
                        () -> tryResolve(onResolve, onReject));
    }

    private void tryResolve(Value onResolve, Value onReject) {
        logger.debug("JsJava: tryResolve");
        try {
            onResolve.execute(Value.asValue(null));
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        return JsUtils.javaExceptionToError(context, logger, ex);
    }
}
