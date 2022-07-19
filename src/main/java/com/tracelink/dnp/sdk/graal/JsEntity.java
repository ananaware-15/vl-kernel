package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.ImmutableList;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.util.List;

public class JsEntity {
    private static final String NOOP_FUNCTION = "__noop";

    private final String sourceCodeLocation;
    private final List<String> defaultExports;
    private List<String> fileExports;
    private GraalSource sourceCode = null;
    protected String name;

    /**
     * Construct new JsEntity.
     *
     * @param sourceCodeLocation - Location of java script source code.
     * @param defaultExports     - Functions to export from file if "module.exports" is missing
     */
    public JsEntity(String sourceCodeLocation, List<String> defaultExports) {
        this.sourceCodeLocation = sourceCodeLocation;
        this.defaultExports = ImmutableList.copyOf(defaultExports);
        reloadSourceFile();
    }

    /**
     * Reload JavaScript source file from disk.
     */
    void reloadSourceFile() {
        Try.success(sourceCodeLocation)
                .flatMap(scl -> ESModuleIO.adaptFile(scl, defaultExports))
                .mapTry(result -> {
                    fileExports = result.getExports();

                    String contentType = sourceCodeLocation.endsWith(".mjs")
                            ? "application/javascript+module"
                            : "application/javascript";

                    return GraalSource.builder()
                            .withName(result.getName())
                            .withCharacters(result.getCharacters())
                            .withMimeType(contentType)
                            .build(sourceCode);
                })
                .onSuccess(this::setSourceCode)
                .orElseThrow(RuntimeException::new);
    }

    /**
     * Notification that a file on disk has changed.
     *
     * @param name - Name of the file which has changed
     * @return True if the entity requires reload; false otherwise
     */
    public boolean onFileChange(String name) {
        boolean requiresReload = false;
        if (sourceCode.getFiles().contains(name)) {
            reloadSourceFile();
            requiresReload = true;
        }

        return requiresReload;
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
        return asyncExecute(contextPool, dnpContextJs, 0L, funcName, funcArgs);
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
     * @param timeoutMs    operation timeout.
     * @param funcName     the java script function name to be executed.
     * @param funcArgs     the java script args of the function to be executed.
     * @return returns a Single with graal Value as a String of the execution result.
     */
    public Single<String> asyncExecute(GenericReferencedObjectPool<GraalContext> contextPool,
                                       DnpContextJs dnpContextJs,
                                       long timeoutMs,
                                       String funcName,
                                       Object... funcArgs) {

        return isFunctionAvailable(funcName)
                ? Single.just(new DnpContextJs(dnpContextJs, dnpContextJs.log().createChildLogger()))
                .observeOn(Schedulers.io())
                .flatMap(ctx -> JsExecutor.asyncExecute(sourceCode, contextPool, ctx, timeoutMs, funcName, funcArgs))
                : Single.error(new UnsupportedOperationException("Unable to find JavaScript function: " + funcName));
    }

    /**
     * Perform a "no-op" operation.
     *
     * @param contextPool  the GraalContextPool from where a graal context will be borrowed to initialize the
     *                     dnpContextJs. Once the execution is done the graal context will be returned to the pool.
     * @param dnpContextJs the DnpContextJs that will be used to evaluate java script function and its arguments.
     *                     Before executing the DnpContextJs will be initialized with a graal context
     *                     from graalContextPool.
     * @return Completable
     */
    public Completable performNOOP(GenericReferencedObjectPool<GraalContext> contextPool,
                                   DnpContextJs dnpContextJs) {
        return asyncExecute(contextPool, dnpContextJs, NOOP_FUNCTION)
                .ignoreElement()
                .onErrorComplete();
    }

    /**
     * Get the JS entity name.
     *
     * @return Entity name
     */
    String getName() {
        return name;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof JsEntity)) {
            return false;
        }

        JsEntity entity = (JsEntity) other;
        return new EqualsBuilder()
                .append(sourceCodeLocation, entity.sourceCodeLocation)
                .append(defaultExports, entity.defaultExports)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(sourceCodeLocation)
                .append(defaultExports)
                .toHashCode();
    }

    private boolean isFunctionAvailable(String funcName) {
        return StringUtils.equals(NOOP_FUNCTION, funcName)
                || (CollectionUtils.isNotEmpty(fileExports) && fileExports.contains(funcName));
    }

    private void setSourceCode(GraalSource sourceCode) {
        this.sourceCode = sourceCode;
    }
}
