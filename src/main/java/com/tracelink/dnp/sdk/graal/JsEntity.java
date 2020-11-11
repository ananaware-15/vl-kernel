package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.graalvm.polyglot.Source;

public class JsEntity {
    private final String sourceCodeLocation;
    private Source sourceCode;
    private final ESModuleIO io;

    /**
     * Construct new JsEntity.
     *
     * @param sourceCodeLocation the location of java script source code.
     */
    public JsEntity(String sourceCodeLocation) {
        var vertx = VertxUtils.getInstance().getVertx().get();
        this.io = new ESModuleIO(new GraalVertx(vertx));
        this.sourceCodeLocation = sourceCodeLocation;

        reloadSourceFile();
        FileMonitor.getInstance().notifyOnUpdate(sourceCodeLocation, this::reloadSourceFile);
    }

    /**
     * Reload JavaScript source file from disk.
     */
    public final void reloadSourceFile() {
        Try.success(sourceCodeLocation)
                .flatMap(io::adaptFile)
                .mapTry(file -> {
                    String contentType = sourceCodeLocation.endsWith(".mjs")
                            ? "application/javascript+module"
                            : "application/javascript";
                    return Source.newBuilder(JsUtils.LANG, file)
                            .name(sourceCodeLocation)
                            .mimeType(contentType)
                            .build();
                })
                .onSuccess(this::setSourceCode)
                .orElseThrow(RuntimeException::new);
    }

    /**
     * Initializes the DnpContextJs with a graal context from the graalContextPool and then executes a java script
     * function of the source code of this entity synchronously.
     * When the execution is done the graal context is returned to the pool.
     *
     * @param graalContextPool the GraalContextPool from where a graal context will be borrowed to initialize the
     *                         dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs     the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                         Before executing the DnpContextJs will be initialized with a graal context
     *                         from graalContextPool.
     * @param funcName         the java script function name to be executed.
     * @param funcArgs         the java script args of the function to be executed.
     * @return returns a Try with JSON String value of the execution result.
     */
    public Try<String> execute(GraalContextPool graalContextPool,
                               DnpContextJs dnpContextJs,
                               String funcName,
                               Object... funcArgs) {
        return JsExecutor.execute(this.sourceCode, graalContextPool, dnpContextJs, funcName, funcArgs);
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
        return JsExecutor.asyncExecute(this.sourceCode, graalContextPool, dnpContextJs, funcName, funcArgs);
    }

    private void setSourceCode(Source sourceCode) {
        this.sourceCode = sourceCode;
    }
}
