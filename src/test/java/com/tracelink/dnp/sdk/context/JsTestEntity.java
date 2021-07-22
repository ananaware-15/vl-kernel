package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import io.reactivex.Single;

import java.util.List;

public class JsTestEntity extends JsEntity {

    private final GenericReferencedObjectPool<GraalContext> contextPool;
    private final DnpContextJs dnpContextJs;
    private final String funcName;

    public JsTestEntity(String sourceCodeLocation,
                        GenericReferencedObjectPool<GraalContext> contextPool,
                        DnpContextJs dnpContextJs) {
        this(sourceCodeLocation, contextPool, dnpContextJs, "handleEvent");
    }

    public JsTestEntity(String sourceCodeLocation,
                        GenericReferencedObjectPool<GraalContext> contextPool,
                        DnpContextJs dnpContextJs,
                        String funcName) {
        super(sourceCodeLocation, Lists.newArrayList(funcName));

        this.contextPool = contextPool;
        this.dnpContextJs = dnpContextJs;
        this.funcName = funcName;
        this.name = funcName;
    }

    public Single<String> asyncExecute() {
        return asyncExecute("");
    }

    public Single<String> asyncExecute(String jsonInputEvent) {
        List<Object> args = Lists.newArrayList();
        args.add(dnpContextJs);
        args.add(jsonInputEvent);

        return super.asyncExecute(contextPool, dnpContextJs, funcName, args.toArray());
    }

    public Single<String> asyncExecute(Object data) {
        List<Object> args = Lists.newArrayList();
        args.add(dnpContextJs);
        args.add(data);

        return super.asyncExecute(contextPool, dnpContextJs, funcName, args.toArray());
    }
}
