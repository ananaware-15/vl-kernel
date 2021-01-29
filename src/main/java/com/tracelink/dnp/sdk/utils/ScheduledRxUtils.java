package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.subjects.CompletableSubject;
import io.reactivex.subjects.MaybeSubject;
import io.reactivex.subjects.SingleSubject;

import java.util.NoSuchElementException;
import java.util.concurrent.CompletionStage;

public class ScheduledRxUtils {

    /**
     * Function for converting CompletableFuture to Single.
     *
     * @param moduleContext - Module context
     * @param future        - Completable future
     * @param <T>           - The input/output type
     * @return Single object
     */
    public static <T> Single<T> singleFromFuture(ModuleContext moduleContext, CompletionStage<T> future) {
        SingleSubject<T> cs = SingleSubject.create();
        future.whenComplete((variable, error) -> {
            if (error != null) {
                cs.onError(error);
            } else if (variable != null) {
                cs.onSuccess(variable);
            } else {
                cs.onError(new NoSuchElementException());
            }
        });

        return cs.observeOn(Schedulers.get(moduleContext).io()).doOnSuccess(ScheduledRxUtils::logMe);
    }

    /**
     * Function for converting CompletableFuture to Maybe.
     *
     * @param moduleContext - Module context
     * @param future        - Completable future
     * @param <T>           - The input/output type
     * @return Maybe object
     */
    public static <T> Maybe<T> maybeFromFutue(ModuleContext moduleContext, CompletionStage<T> future) {
        MaybeSubject<T> ms = MaybeSubject.create();
        future.whenComplete((variable, error) -> {
            if (error != null) {
                ms.onError(error);
            } else if (variable != null) {
                ms.onSuccess(variable);
            } else {
                ms.onComplete();
            }
        });

        return ms.observeOn(Schedulers.get(moduleContext).io()).doOnSuccess(ScheduledRxUtils::logMe);
    }

    /**
     * function for converting CompletableFuture to Completable.
     *
     * @param moduleContext - Module context
     * @param future        - Completable future
     * @return Completable object
     */
    public static Completable completableFromFuture(ModuleContext moduleContext, CompletionStage<?> future) {
        CompletableSubject cs = CompletableSubject.create();
        future.whenComplete((variable, error) -> {
            if (error != null) {
                cs.onError(error);
            } else {
                cs.onComplete();
            }
        });

        return cs.observeOn(Schedulers.get(moduleContext).io());
    }

    // TEMP - Remove after testing
    private static <T> void logMe(T any) {
        System.out.printf("[%s] ***** ScheduledRxUtils, the Future is Now", Thread.currentThread().getName());
    }
}
