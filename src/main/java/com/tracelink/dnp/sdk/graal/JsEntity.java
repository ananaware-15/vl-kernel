package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.graalvm.polyglot.Source;

import java.util.List;

public class JsEntity {
    private final String sourceCodeLocation;
    private final ModuleContext moduleContext;
    private final List<String> defaultExports;
    private Source sourceCode;

    /**
     * Construct new JsEntity.
     *
     * @param sourceCodeLocation - Location of java script source code.
     * @param defaultExports     - Functions to export from file if "module.exports" is missing
     * @param moduleContext      - Module context
     */
    public JsEntity(String sourceCodeLocation, List<String> defaultExports, ModuleContext moduleContext) {
        this.sourceCodeLocation = sourceCodeLocation;
        this.moduleContext = moduleContext;
        this.defaultExports = defaultExports;
        reloadSourceFile();
    }

    public String getSourceCodeLocation() {
        return sourceCodeLocation;
    }

    /**
     * Reload JavaScript source file from disk.
     */
    public final void reloadSourceFile() {
        Try.success(sourceCodeLocation)
                .flatMap(scl -> ESModuleIO.adaptFile(scl, defaultExports))
                .mapTry(pair -> {
                    String contentType = sourceCodeLocation.endsWith(".mjs")
                            ? "application/javascript+module"
                            : "application/javascript";

                    return Source.newBuilder(JsUtils.LANG, pair.getRight(), pair.getLeft())
                            .name(pair.getLeft())
                            .mimeType(contentType)
                            .build();
                })
                .onSuccess(this::setSourceCode)
                .orElseThrow(RuntimeException::new);
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs     the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                         Before executing the DnpContextJs will be initialized with a graal context
     *                         from graalContextPool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public Single<String> asyncExecute(GraalContextPool graalContextPool,
                                       DnpContextJs dnpContextJs,
                                       String funcName,
                                       Object... funcArgs) {
        return Single.just(new DnpContextJs(dnpContextJs, dnpContextJs.log().createChildLogger()))
                .observeOn(Schedulers.io())
                .flatMap(ctx -> JsExecutor.asyncExecute(this.sourceCode, graalContextPool, moduleContext,
                        ctx, funcName, funcArgs));
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity asynchronously.
     * When the execution is done the graal context is returned to the pool.
     * Note that the function must be asynchronous and return a Promise.
     *
     * @param contextPool  the GraalContextPool from where a graal context will be borrowed to initialize the
     *                     dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                     Before executing the DnpContextJs will be initialized with a graal context
     *                     from graalContextPool.
     * @param funcName     the java script function name to be executed.
     * @param funcArgs     the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public Single<String> asyncExecute(GenericReferencedObjectPool<GraalContext> contextPool,
                                       DnpContextJs dnpContextJs,
                                       String funcName,
                                       Object... funcArgs) {
        return Single.just(new DnpContextJs(dnpContextJs, dnpContextJs.log().createChildLogger()))
                .observeOn(Schedulers.io())
                .flatMap(ctx -> JsExecutor.asyncExecute(this.sourceCode, contextPool,
                        ctx, funcName, funcArgs));
    }

    private void setSourceCode(Source sourceCode) {
        this.sourceCode = sourceCode;
    }
}
