package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Scheduler;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.subjects.CompletableSubject;
import io.reactivex.subjects.MaybeSubject;
import io.reactivex.subjects.SingleSubject;
import io.vertx.core.impl.VertxThread;

import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

public class ScheduledRxUtils {

    private static final ContextLogger LOGGER;

    static {
        LOGGER = Utils.createStartUpLogger(ScheduledRxUtils.class, null);
    }

    /**
     * Function for converting CompletableFuture to Single.
     *
     * @param future - Completable future
     * @param <T>    - The input/output type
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

        return cs.observeOn(Schedulers.io());
    }

    /**
     * Function for converting CompletableFuture to Maybe.
     *
     * @param future - Completable future
     * @param <T>    - The input/output type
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

        return ms.observeOn(Schedulers.io());
    }

    /**
     * Function for converting CompletableFuture to Completable.
     *
     * @param future - Completable future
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

        return cs.observeOn(Schedulers.io());
    }

    /**
     * Function for converting CompletableFuture to Completable using a Scheduler provided.
     *
     * @param future - Completable future
     * @param scheduler - the scheduler
     * @return Completable object
     */
    public static Completable completableFromFuture(CompletionStage<?> future, Scheduler scheduler) {
        CompletableSubject cs = CompletableSubject.create();
        future.whenComplete((variable, error) -> {
            if (error != null) {
                cs.onError(error);
            } else {
                cs.onComplete();
            }
        });

        return cs.observeOn(scheduler);
    }

    /**
     * Function for converting Single to Try.
     *
     * @param single - Single to convert
     * @param <T>    - The input/output type
     * @return Try
     */
    public static <T> Try<T> tryFromSingle(Single<T> single) {
        return checkThread()
                .map(() -> single.subscribeOn(Schedulers.io()).blockingGet())
                .mapException(ex -> Optional.ofNullable(ex.getCause()).orElse(ex));
    }

    /**
     * Function for converting Completable to Try.
     *
     * @param completable - Completable to convert
     * @return Try
     */
    public static Try<Void> tryFromCompletable(Completable completable) {
        return checkThread()
                .andThen(() -> completable.subscribeOn(Schedulers.io()).blockingAwait())
                .mapException(ex -> Optional.ofNullable(ex.getCause()).orElse(ex));
    }

    private static Try<Void> checkThread() {
        Thread thread = currentThread();
        if (thread instanceof VertxThread) {
            VertxThread vertxThread = (VertxThread) thread;
            if (!vertxThread.isWorker()) {
                // TODO Send an alert or something that will get peoples' attention
                var ex = new InternalServerErrorException("Operation would block. "
                        + "tryFromSingle/tryFromCompletable needs to be called from non-event-thread.");
                LOGGER.error("Thread " + thread.getName() + " would block", ex);
                return Try.failure(ex);
            }
        }

        return Try.success(null);
    }

    // Separate method because Thread.class can't be static mocked
    private static Thread currentThread() {
        return Thread.currentThread();
    }
}
