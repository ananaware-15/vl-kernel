package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class JsPromiseImpl implements JsPromise {

    public static final String SIG = uuid();
    private final Single<String> source;

    public JsPromiseImpl(Single<String> source) {
        this.source = source;
    }

    @Override
    public void then(Value onResolve, Value onReject) {
        source.map(resp -> tryResolve(resp, onResolve, onReject))
                .onErrorResumeNext(ex -> Single.fromCallable(() -> onReject.execute(exToValue(ex))))
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    private Value tryResolve(String resp, Value onResolve, Value onReject) {
        Value result;
        try {
            Value data = JsUtils.wrapObjectForJavaScript(resp);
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
