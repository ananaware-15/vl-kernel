package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.Schedulers;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public abstract class JsPromiseBase<T> implements JsPromise {

    public static final String SIG = uuid();
    private final Single<T> source;
    private final ModuleContext moduleContext;
    private final ContextLogger logger;

    /**
     * Construct JsPromiseBase.
     *
     * @param source        - Source Single
     * @param moduleContext - Module context
     * @param logger        - Logger
     */
    public JsPromiseBase(Single<T> source, ModuleContext moduleContext, ContextLogger logger) {
        this.source = source;
        this.moduleContext = moduleContext;
        this.logger = logger;

        logger.info("JsPromise: Constructing {}", this.getClass().getSimpleName());
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        logger.info("JsPromise: Evaluating {}", this.getClass().getSimpleName());
        source.doOnEvent((val, ex) -> logger.info("JsPromise: OnEvent val=[{}] ex=[{}]", val, ex))
//                .observeOn(Schedulers.get(moduleContext).io())
                .doOnSuccess(val -> logger.info("JsPromise: Success! [{}]", val))
                .doOnError(ex -> logger.error("JsPromise: Failed!", ex))
                .toObservable()
                .blockingSubscribe(resp -> tryResolve(resp, onResolve, onReject),
                        ex -> onReject.execute(exToValue(ex)));
    }

    abstract Value convertResponseToValue(T resp);

    private void tryResolve(T resp, Value onResolve, Value onReject) {
        logger.info("JsPromise: tryResolve resp={}", resp);
        try {
            Value data = convertResponseToValue(resp);
            onResolve.execute(data);
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        logger.error("JsPromise: exToValue", ex);
        return JsUtils.wrapObjectForJavaScript(new JsError(ex));
    }
}
