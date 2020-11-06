package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public abstract class JsPromiseBase<T> implements JsPromise {

    public static final String SIG = uuid();
    private final Single<T> source;

    public JsPromiseBase(Single<T> source) {
        this.source = source;
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        source.subscribeOn(Schedulers.io())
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
