package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.ApplicationEntitySet;
import com.tracelink.dnp.polyglot.ContextPoolType;
import com.tracelink.dnp.polyglot.pubsub.PolyglotTopics;
import com.tracelink.dnp.polyglot.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

public class DebugControllerImpl {

    private final DnpContextJs context;
    private final ApplicationCoordinator coordinator;
    private final ApplicationEntitySet appEntities;
    private final VerticleMessenger messenger;
    private final String appConfigSubId;
    private final String poolCreateSubId;
    private final String invalCacheSubId;
    private JsContextOptions currentContextOptions = null;

    private DebugControllerImpl(Builder builder) {
        this.context = builder.context;
        this.coordinator = builder.coordinator;
        this.appEntities = builder.appEntities;
        this.messenger = builder.messenger;
        this.appConfigSubId = messenger.subscribe(CommonTopics.APP_CONFIG_CHANGE, this::onConfigChange);
        this.poolCreateSubId = messenger.subscribe(PolyglotTopics.CONTEXT_POOL_CREATED, this::onPoolCreate);
        this.invalCacheSubId =
                messenger.subscribe(PolyglotTopics.FILE_CACHED_INVALIDATED, this::onFileCacheInvalidated);

        processConfigChange(builder.config);
    }

    /**
     * Shutdown the controller.
     */
    public void shutdown() {
        messenger.unsubscribe(appConfigSubId);
        messenger.unsubscribe(poolCreateSubId);
        messenger.unsubscribe(invalCacheSubId);
    }

    /**
     * Notification that the app config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onConfigChange(JsonObject data) {
        return Completable.fromAction(() -> processConfigChange(data));
    }

    private void processConfigChange(JsonObject data) {
        JsContextOptions contextOptions = new JsConfigOptions(data.getMap()).getContextOptions();
        if (!contextOptions.equals(currentContextOptions)) {
            JsonObject.mapFrom(contextOptions).onSuccess(options -> {
                this.currentContextOptions = contextOptions;
                if (contextOptions.isDebugEnabled()) {
                    TitleBanner.logAlert(context.log(), "JAVASCRIPT DEBUGGING ENABLED");
                    context.log().info("JavaScript debugging enabled with the options port=[{}] path=[{}] handlers={}",
                            contextOptions.getInspect(), contextOptions.getInspectPath(), contextOptions.getHandlers());
                }

                messenger.publish(PolyglotTopics.REMOTE_DEBUG_CONFIG_CHANGE, options);
            });
        }
    }

    private Completable onPoolCreate(JsonObject data) {
        return Maybe.just(data)
                .map(ContextPoolCreatedMessage::fromData)
                .filter(message -> message.getPoolType() == ContextPoolType.DEBUG)
                .flatMapCompletable(ign -> performNOOPs());
    }

    private Completable onFileCacheInvalidated(JsonObject data) {
        return performNOOPs();
    }

    private Completable performNOOPs() {
        return Observable.fromIterable(currentContextOptions.getHandlers())
                .map(this::performNOOPs)
                .flatMapCompletable(Completable::mergeArrayDelayError)
                .onErrorComplete();
    }

    private Completable[] performNOOPs(String name) {
        return appEntities.stream()
                .filter(entity -> StringUtils.equals(entity.getName(), name))
                .map(entity -> coordinator.executeNOOP(entity, context))
                .toArray(Completable[]::new);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private DnpContextJs context;
        private JsonObject config;
        private ApplicationCoordinator coordinator;
        private ApplicationEntitySet appEntities;
        private VerticleMessenger messenger;

        public Builder withContext(DnpContextJs context) {
            this.context = context;
            return this;
        }

        public Builder withConfig(JsonObject config) {
            this.config = config;
            return this;
        }

        public Builder withCoordinator(ApplicationCoordinator coordinator) {
            this.coordinator = coordinator;
            return this;
        }

        public Builder withAppEntities(ApplicationEntitySet appEntities) {
            this.appEntities = appEntities;
            return this;
        }

        public Builder withMessenger(VerticleMessenger messenger) {
            this.messenger = messenger;
            return this;
        }

        /**
         * Create a new DebugController.
         *
         * @return New DebugController
         */
        public Try<DebugControllerImpl> build() {
            return Try.of(() -> {
                if (!ObjectUtils.allNotNull(context, coordinator, appEntities, messenger)) {
                    throw new IllegalArgumentException(
                            "context, coordinator, appEntities, messenger are all required");
                }

                return new DebugControllerImpl(this);
            });
        }
    }
}
