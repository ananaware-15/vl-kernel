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
        source.map(resp -> tryResolve(resp, onResolve, onReject))
                .onErrorResumeNext(ex -> Single.fromCallable(() -> onReject.execute(exToValue(ex))))
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    abstract Value convertResponseToValue(T resp);

    private Value tryResolve(T resp, Value onResolve, Value onReject) {
        Value result;
        try {
            Value data = convertResponseToValue(resp);
            result = onResolve.execute(data);
        } catch (Exception ex) {
            result = onReject.execute(exToValue(ex));
        }
        return result;
    }

    private Value exToValue(Throwable ex) {
        return JsUtils.wrapObjectForJavaScript(new JsError(ex));
    }
}
