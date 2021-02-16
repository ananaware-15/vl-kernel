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
     * @param future        - Completable future
     * @param <T>           - The input/output type
     * @return Single object
     */
    public static <T> Single<T> singleFromFuture(CompletionStage<T> future) {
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

        return cs.observeOn(io.reactivex.schedulers.Schedulers.io());
    }

    /**
     * Function for converting CompletableFuture to Maybe.
     *
     * @param future        - Completable future
     * @param <T>           - The input/output type
     * @return Maybe object
     */
    public static <T> Maybe<T> maybeFromFuture(CompletionStage<T> future) {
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

        return ms.observeOn(io.reactivex.schedulers.Schedulers.io());
    }

    /**
     * function for converting CompletableFuture to Completable.
     *
     * @param future        - Completable future
     * @return Completable object
     */
    public static Completable completableFromFuture(CompletionStage<?> future) {
        CompletableSubject cs = CompletableSubject.create();
        future.whenComplete((variable, error) -> {
            if (error != null) {
                cs.onError(error);
            } else {
                cs.onComplete();
            }
        });

        return cs.observeOn(io.reactivex.schedulers.Schedulers.io());
    }
}
