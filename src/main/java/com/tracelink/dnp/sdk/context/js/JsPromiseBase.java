package com.tracelink.dnp.sdk.context.js;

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

    public JsPromiseBase(Single<T> source, ModuleContext moduleContext) {
        this.source = source;
        this.moduleContext = moduleContext;
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        source.observeOn(Schedulers.get(moduleContext).io())
                .toObservable()
                .blockingSubscribe(resp -> tryResolve(resp, onResolve, onReject),
                        ex -> onReject.execute(exToValue(ex)));
    }

    abstract Value convertResponseToValue(T resp);

    private void tryResolve(T resp, Value onResolve, Value onReject) {
        try {
            Value data = convertResponseToValue(resp);
            onResolve.execute(data);
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        return JsUtils.wrapObjectForJavaScript(new JsError(ex));
    }
}
