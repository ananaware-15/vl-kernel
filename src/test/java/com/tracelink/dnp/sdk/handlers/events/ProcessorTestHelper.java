package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@SuppressWarnings("rawtypes")
public class ProcessorTestHelper {

    private static final ExecutorService threadPool = Executors.newFixedThreadPool(20);
    private static Vertx defaultVertx;
    private static JsonObject defaultConfig;

    static void init(Vertx vertx, JsonObject config) {
        defaultConfig = config;
        defaultVertx = vertx;
    }

    static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler) {
        return buildProcessor(handler, defaultConfig);
    }

    static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler, Vertx vertx) {
        return buildProcessor(handler, vertx, defaultConfig);
    }

    static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler, JsonObject config) {
        return buildProcessor(handler, defaultVertx, config);
    }

    static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler,
                                            Vertx vertx,
                                            JsonObject config) {
        return DnpEventProcessor.builder()
                .withVertx(vertx)
                .withThreadPool(threadPool)
                .withModuleConfig(config)
                .withLicensePlate("12345")
                .withEventHandler(handler)
                .buildNonRx()
                .blockingGet();
    }

    public static class TLEventHandlerBad extends DnpEventHandler<HelloRequest, HelloResponse> {

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest tlObject) {
            return Try.success(null);
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerGood extends DnpEventHandler<HelloRequest, HelloResponse> {

        private boolean didRegister = false;
        private boolean didDestroy = false;

        @Override
        public Try<Void> preRegister(DnpContext context) {
            return super.preRegister(context).onSuccess(() -> didRegister = true);
        }

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest event) {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return Try.success(helloResponse);
        }

        @Override
        public Try<Void> preDestroy(DnpContext context) {
            return super.preDestroy(context).onSuccess(() -> didDestroy = true);
        }

        public boolean isDidRegister() {
            return didRegister;
        }

        public boolean isDidDestroy() {
            return didDestroy;
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerProcessFail extends DnpEventHandler<HelloRequest, HelloResponse> {

        public static final String ERROR_MSG = "DEMO";

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest event) {
            return Try.failure(new BadRequestException(ERROR_MSG));
        }
    }
}
