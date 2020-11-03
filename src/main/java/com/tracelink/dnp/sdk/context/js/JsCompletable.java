package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class JsCompletable implements JsPromise {

    private final Completable source;

    public JsCompletable(Completable source) {
        this.source = source;
    }

    @Override
    @HostAccess.Export
    public void then(Value onResolve, Value onReject) {
        source.subscribeOn(Schedulers.io())
                .toObservable()
                .blockingSubscribe(x -> { /* Required by interface but not used */ },
                        ex -> onReject.execute(exToValue(ex)),
                        () -> tryResolve(onResolve, onReject));
    }

    private void tryResolve(Value onResolve, Value onReject) {
        try {
            onResolve.execute(Value.asValue(null));
        } catch (Exception ex) {
            onReject.execute(exToValue(ex));
        }
    }

    private Value exToValue(Throwable ex) {
        return JsUtils.wrapObjectForJavaScript(new JsError(ex));
    }
}
