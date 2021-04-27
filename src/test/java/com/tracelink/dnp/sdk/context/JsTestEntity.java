package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.util.List;

public class JsTestEntity extends JsEntity {

    private final GenericReferencedObjectPool<GraalContext> contextPool;
    private final DnpContextJs dnpContextJs;
    private final String funcName;

    public JsTestEntity(String sourceCodeLocation,
                        GenericReferencedObjectPool<GraalContext> contextPool,
                        DnpContextJs dnpContextJs,
                        ModuleContext moduleContext) {
        this(sourceCodeLocation, contextPool, dnpContextJs, "handleEvent", moduleContext);
    }

    public JsTestEntity(String sourceCodeLocation,
                        GenericReferencedObjectPool<GraalContext> contextPool,
                        DnpContextJs dnpContextJs,
                        String funcName,
                        ModuleContext moduleContext) {
        super(sourceCodeLocation, Lists.newArrayList(funcName), moduleContext);

        this.contextPool = contextPool;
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

        return super.asyncExecute(contextPool, dnpContextJs, funcName, args.toArray());
    }
}
