package com.tracelink.dnp.sdk.polyglot;

import io.reactivex.Completable;
import io.reactivex.Single;

import java.io.Closeable;

public interface ApplicationCoordinator extends Closeable {

    /**
     * Execute the given entity and decode to given class.
     *
     * @param entity       - Entity to execute
     * @param dnpContext   - DNP context
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @param <T>          - Entity type
     * @return Execution result as a String
     */
    <T> Single<T> executeEntity(ApplicationEntity<T> entity,
                                DnpGuestContext dnpContext,
                                long timeoutMs,
                                String functionName,
                                Object... functionArgs);

    /**
     * Execute the given entity.
     *
     * @param entity       - Entity to execute
     * @param dnpContext   - DNP context
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @param <T>          - Entity type
     * @return execution result as the given response type
     */
    <T> Single<String> executeEntityUndecoded(ApplicationEntity<T> entity,
                                              DnpGuestContext dnpContext,
                                              long timeoutMs,
                                              String functionName,
                                              Object... functionArgs);

    /**
     * Execute the NOOP function for the given entity.
     *
     * @param entity     - Entity to execute
     * @param dnpContext - DNP context
     * @return Completable (will always succeed)
     */
    Completable executeNOOP(ApplicationEntity<?> entity, DnpGuestContext dnpContext);

    /**
     * Evaluate the given source to verify whether it is valid code.
     *
     * @param source - Source to evaluate
     * @return Completable
     */
    Completable verifySource(PolyglotSource source);

    static ApplicationCoordinatorBuilder builder() {
        return new ApplicationCoordinatorBuilder();
    }
}
