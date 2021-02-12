package com.tracelink.dnp.sdk.utils;

import com.google.common.base.Preconditions;
import io.reactivex.Observable;
import io.reactivex.functions.Function;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class RepeatAndRetry {
    public static Function<Integer, Observable<Long>> DELAY_STRATEGY_SECOND_PER_ATTEMPT =
            retryCount -> Observable.timer(1L, TimeUnit.SECONDS);
    public static Function<Integer, Observable<Long>> DELAY_STRATEGY_ATTEMPT_COUNT_SECONDS =
            retryCount -> Observable.timer(retryCount, TimeUnit.SECONDS);
    private int maxRetryCount;
    private io.reactivex.functions.Function<Integer, Boolean> condition;
    private io.reactivex.functions.Function<Integer, Observable<Long>> delayStrategy;

    public static Builder builder() {
        return new Builder();
    }

    /**
     * @param objectObservable the previous Observable that the repeatWhen() method will be called on.
     * @return an Observable with a Long that can be used for observable.repeatWhen() method.
     */
    public Observable<Long> getRepeat(Observable<Object> objectObservable) {
        return objectObservable
                .zipWith(Observable.range(1, maxRetryCount), (obj, retryCount) -> retryCount)
                .takeWhile(retryCount -> condition.apply(retryCount))
                .flatMap(delayStrategy);
    }

    /**
     * @param objectObservable the previous Observable that the retryWhen() method will be called on.
     * @return an Observable with a Long that can be used for observable.retryWhen() method.
     */
    public Observable<Long> getRetry(Observable<Throwable> objectObservable) {
        return objectObservable
                .zipWith(Observable.range(1, maxRetryCount), (obj, retryCount) -> retryCount)
                .takeWhile(retryCount -> condition.apply(retryCount))
                .flatMap(delayStrategy);
    }

    public static class Builder {
        private int maxRetryCount = 60;
        private Function<Integer, Boolean> condition = retryCount -> true;
        private Function<Integer, Observable<Long>> delayStrategy = DELAY_STRATEGY_SECOND_PER_ATTEMPT;

        /**
         * @param maxRetryCount The maximum number of repeats or retries.
         * @return this object.
         */
        public Builder withMaxRetryCount(int maxRetryCount) {
            Preconditions.checkArgument(maxRetryCount >= 0, "maxRetryCount cannot be negative");
            this.maxRetryCount = maxRetryCount;
            return this;
        }

        /**
         * @param condition the condition that will determine if the repeat or retry should apply.
         *                  The repeats and retries will keep occurring until the condition is evaluated to false
         *                  or the maxRetryCount encountered.
         * @return this object.
         */
        public Builder withCondition(Function<Integer, Boolean> condition) {
            Preconditions.checkArgument(Objects.nonNull(condition), "condition cannot be null");
            this.condition = condition;
            return this;
        }

        /**
         * @param delayStrategy the delay strategy that will be used on each repeat or retry.
         * @return this object.
         */
        public Builder withDelayStrategy(Function<Integer, Observable<Long>> delayStrategy) {
            Preconditions.checkArgument(Objects.nonNull(delayStrategy), "delayStrategy cannot be null");
            this.delayStrategy = delayStrategy;
            return this;
        }

        /**
         * @return a RepeatAndRetry object.
         */
        public RepeatAndRetry build() {
            RepeatAndRetry result = new RepeatAndRetry();
            result.maxRetryCount = this.maxRetryCount;
            result.condition = this.condition;
            result.delayStrategy = this.delayStrategy;
            return result;
        }
    }
}
