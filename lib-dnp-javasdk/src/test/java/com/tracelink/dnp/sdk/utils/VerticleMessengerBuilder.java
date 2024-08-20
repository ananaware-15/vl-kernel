package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.functions.Action;
import io.reactivex.internal.functions.Functions;
import io.vertx.reactivex.core.Vertx;

import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class VerticleMessengerBuilder {

    private Vertx vertx;
    private ModuleContext moduleContext;
    private ContextLogger logger;
    private Action subCompleteCallback;

    public static VerticleMessengerBuilder builder() {
        return new VerticleMessengerBuilder();
    }

    public VerticleMessengerBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public VerticleMessengerBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public VerticleMessengerBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    public VerticleMessengerBuilder withSubCompleteCallback(Action subCompleteCallback) {
        this.subCompleteCallback = subCompleteCallback;
        return this;
    }

    /**
     * Build the VerticleMessenger.
     *
     * @return VerticleMessenger
     */
    public VerticleMessenger build(Class<?> owner) {
        if (Objects.isNull(vertx)) {
            vertx = VertxHelper.getVertx();
        }

        if (Objects.isNull(moduleContext)) {
            moduleContext = ModuleContext.builder()
                    .withApplicationId(uuid())
                    .withManifestId(uuid())
                    .withModuleName(owner.getSimpleName())
                    .build();
        }

        if (Objects.isNull(logger)) {
            logger = UnitTestUtils.createUnitTestLogger(owner);
        }

        if (Objects.isNull(subCompleteCallback)) {
            subCompleteCallback = Functions.EMPTY_ACTION;
        }

        return new VerticleMessenger(vertx, moduleContext, logger, subCompleteCallback);
    }
}
