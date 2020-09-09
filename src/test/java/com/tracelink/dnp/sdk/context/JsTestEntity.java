package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.util.List;

public class JsTestEntity extends JsEntity {

    private final GraalContextPool graalContextPool;
    private final DnpContextJs dnpContextJs;
    private final String funcName;

    public JsTestEntity(String sourceCodeLocation,
                        GraalContextPool graalContextPool,
                        DnpContextJs dnpContextJs) {
        this(sourceCodeLocation, graalContextPool, dnpContextJs, "handleEvent");
    }

    public JsTestEntity(String sourceCodeLocation,
                        GraalContextPool graalContextPool,
                        DnpContextJs dnpContextJs,
                        String funcName) {
        super(sourceCodeLocation);

        this.graalContextPool = graalContextPool;
        this.dnpContextJs = dnpContextJs;
        this.funcName = funcName;
    }

    public Single<String> asyncExecute() {
        return asyncExecute("");
    }

    public Single<String> asyncExecute(String jsonInputEvent) {
        List<Object> args = Lists.newArrayList();
        args.add(dnpContextJs);
        args.add(JsUtils.wrapObjectForJavaScript(jsonInputEvent));

        return super.asyncExecute(graalContextPool, dnpContextJs, funcName, args.toArray());
    }

    public Try<String> execute(String jsonInputEvent) {
        List<Object> args = Lists.newArrayList();
        args.add(dnpContextJs);
        args.add(JsUtils.wrapObjectForJavaScript(jsonInputEvent));

        return super.execute(graalContextPool, dnpContextJs, funcName, args.toArray());
    }
}
