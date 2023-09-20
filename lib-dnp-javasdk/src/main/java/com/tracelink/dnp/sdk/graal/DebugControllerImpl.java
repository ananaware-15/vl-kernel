package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntitySet;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.function.Function;

public class DebugControllerImpl {

    private final DnpContextJs context;
    private final ApplicationCoordinator coordinator;
    private final List<JsEntity> jsEntities;
    private final ApplicationEntitySet appEntities;
    private final VerticleMessenger messenger;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;
    private final String appConfigSubId;
    private final String poolCreateSubId;
    private final String invalCacheSubId;
    private JsContextOptions currentContextOptions = null;

    private DebugControllerImpl(Builder builder) {
        this.context = builder.context;
        this.coordinator = builder.coordinator;
        this.jsEntities = builder.jsEntities;
        this.appEntities = builder.appEntities;
        this.messenger = builder.messenger;
        this.poolSupplier = builder.poolSupplier;
        this.appConfigSubId = messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::onConfigChange);
        this.poolCreateSubId = messenger.subscribe(VerticleTopic.CONTEXT_POOL_CREATED, this::onPoolCreate);
        this.invalCacheSubId = messenger.subscribe(VerticleTopic.FILE_CACHED_INVALIDATED, this::onFileCacheInvalidated);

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

                messenger.publish(VerticleTopic.REMOTE_DEBUG_CONFIG_CHANGE, options);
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
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return appEntities.stream()
                    .filter(entity -> StringUtils.equals(entity.getName(), name))
                    .map(entity -> coordinator.executeNOOP(entity, context))
                    .toArray(Completable[]::new);
        } else {
            return jsEntities.stream()
                    .filter(entity -> StringUtils.equals(entity.getName(), name))
                    .map(entity -> entity.performNOOP(poolSupplier.apply(entity.getName()), context))
                    .toArray(Completable[]::new);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private DnpContextJs context;
        private JsonObject config;
        private ApplicationCoordinator coordinator;
        private List<JsEntity> jsEntities;
        private ApplicationEntitySet appEntities;
        private VerticleMessenger messenger;
        private Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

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

        public Builder withJsEntities(List<JsEntity> jsEntities) {
            this.jsEntities = jsEntities;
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

        public Builder withPoolSupplier(Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
            this.poolSupplier = poolSupplier;
            return this;
        }

        /**
         * Create a new DebugController.
         *
         * @return New DebugController
         */
        public Try<DebugControllerImpl> build() {
            return Try.of(() -> {
                if (!ObjectUtils.allNotNull(context, coordinator, jsEntities, appEntities, messenger, poolSupplier)) {
                    throw new IllegalArgumentException(
                            "context, coordinator, jsEntities, appEntities, messenger, and poolSupplier "
                                    + "are all required");
                }

                return new DebugControllerImpl(this);
            });
        }
    }
}
