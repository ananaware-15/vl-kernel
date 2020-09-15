package com.tracelink.dnp.sdk.events;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

import static java.util.Objects.isNull;

public class TLEventProcessorBuilder {

    private Vertx vertx;
    private EventHandlerData eventHandlerData;
    private ExecutorService threadPool;
    private Map<String, Object> moduleConfiguration;
    private String licensePlate;
    private ModuleContext moduleContext;
    private VaultKeyLoader vaultKeyLoader;
    private TLOpaClient opaClient;
    private TLPolicyLoader policyLoader;

    TLEventProcessorBuilder() {
    }

    public TLEventProcessorBuilder withVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
        return this;
    }

    public TLEventProcessorBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public TLEventProcessorBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public TLEventProcessorBuilder withEventHandlerData(EventHandlerData eventHandlerData) {
        this.eventHandlerData = eventHandlerData;
        return this;
    }

    public TLEventProcessorBuilder withThreadPool(ExecutorService threadPool) {
        this.threadPool = threadPool;
        return this;
    }

    public TLEventProcessorBuilder withModuleConfigMap(Map<String, Object> configMap) {
        this.moduleConfiguration = configMap;
        return this;
    }

    public TLEventProcessorBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public TLEventProcessorBuilder withOpaClient(TLOpaClient opaClient) {
        this.opaClient = opaClient;
        return this;
    }

    public TLEventProcessorBuilder withPolicyLoader(TLPolicyLoader policyLoader) {
        this.policyLoader = policyLoader;
        return this;
    }

    /**
     * Builds the event processor.
     *
     * @return A Try with the TLEventProcessor if the build succeeds.
     */
    public Single<TLEventProcessor> build() {
        return tryBuild()
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private Try<TLEventProcessor> tryBuild() {
        if (vertx == null) {
            return Try.failure(new IllegalArgumentException("Cannot start without reference to vertx"));
        }

        if (threadPool == null) {
            return Try.failure(new IllegalArgumentException("Cannot start without reference to thread pool"));
        }

        if (moduleConfiguration == null) {
            moduleConfiguration = Maps.newHashMap();
        }

        if (isNull(eventHandlerData)) {
            return Try.failure(new IllegalArgumentException("eventHandlerData cannot be null!"));
        }

        if (isNull(vaultKeyLoader)) {
            return Try.failure(new IllegalArgumentException("Must specify vault key loader"));
        }

        if (isNull(opaClient)) {
            return Try.failure(new IllegalArgumentException("Must specify the opa client"));
        }

        if (isNull(policyLoader)) {
            return Try.failure(new IllegalArgumentException("Must specify the policy loader"));
        }

        DnpEventProcessorBuilder builder = new DnpEventProcessorBuilder()
                .withVertx(vertx)
                .withThreadPool(threadPool)
                .withLicensePlate(licensePlate)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(policyLoader)
                .withOpaClient(opaClient);

        var tlEventProcessor = new TLEventProcessor<>(builder, moduleConfiguration);

        return Try.of(() -> initProcessorFromEventHandlerData(tlEventProcessor));
    }

    @SuppressWarnings("unchecked")
    private TLEventProcessor initProcessorFromEventHandlerData(TLEventProcessor tlEventProcessor) {
        tlEventProcessor.prefix = eventHandlerData.getModuleContext().getPrefix();
        if (eventHandlerData.useReactive()) {
            tlEventProcessor.setHandler(eventHandlerData.reactiveInstance());
        } else {
            tlEventProcessor.setHandler(eventHandlerData.syncInstance());
        }

        return tlEventProcessor;
    }
}
