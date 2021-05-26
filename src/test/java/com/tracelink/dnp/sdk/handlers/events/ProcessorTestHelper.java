package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

@SuppressWarnings("rawtypes")
public class ProcessorTestHelper {

    private static Vertx vertx;
    private static JsonObject config;
    private static VaultKeyLoader vaultKeyLoader;
    private static PolicyVerifier policyVerifier;
    private static PrefixLookupManagerVertex prefixLookupManager;
    private static Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;

    static void init(Vertx vertx,
                     JsonObject config,
                     VaultKeyLoader vaultKeyLoader,
                     PolicyVerifier policyVerifier,
                     PrefixLookupManagerVertex prefixLookupManager,
                     Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap) {

        ProcessorTestHelper.vertx = vertx;
        ProcessorTestHelper.config = config;
        ProcessorTestHelper.vaultKeyLoader = vaultKeyLoader;
        ProcessorTestHelper.policyVerifier = policyVerifier;
        ProcessorTestHelper.prefixLookupManager = prefixLookupManager;
        ProcessorTestHelper.memcachedClientDelegateMap = memcachedClientDelegateMap;
    }

    public static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler) {
        return buildProcessor(handler, config);
    }

    public static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler,
                                                   Vertx vertx) {
        return buildProcessor(handler, vertx, config);
    }

    public static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler,
                                                   JsonObject config) {
        return buildProcessor(handler, vertx, config);
    }

    public static DnpEventProcessor buildProcessor(DnpEventHandler<HelloRequest, HelloResponse> handler,
                                                   Vertx vertx,
                                                   JsonObject config) {
        return new DnpEventProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(config)
                .withModuleContext(buildModuleContext())
                .withLicensePlate("12345")
                .withEventHandler(handler)
                .withVaultKeyLoader(vaultKeyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPolicyVerifier(policyVerifier)
                .withPrefixLookupManagerVertex(prefixLookupManager)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .buildNonRx("test")
                .blockingGet();
    }

    public static DnpEventProcessorRx buildProcessor(DnpEventHandlerRx<HelloRequest, HelloResponse> handler) {
        return buildProcessor(handler, config);
    }

    public static DnpEventProcessorRx buildProcessor(DnpEventHandlerRx<HelloRequest, HelloResponse> handler,
                                                     Vertx vertx) {
        return buildProcessor(handler, vertx, config);
    }

    public static DnpEventProcessorRx buildProcessor(DnpEventHandlerRx<HelloRequest, HelloResponse> handler,
                                                     JsonObject config) {
        return buildProcessor(handler, vertx, config);
    }

    public static DnpEventProcessorRx buildProcessor(DnpEventHandlerRx<HelloRequest, HelloResponse> handler,
                                                     Vertx vertx,
                                                     JsonObject config) {
        return new DnpEventProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(config)
                .withModuleContext(buildModuleContext())
                .withLicensePlate("12345")
                .withEventHandler(handler)
                .withVaultKeyLoader(vaultKeyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPolicyVerifier(policyVerifier)
                .withPrefixLookupManagerVertex(prefixLookupManager)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .buildRx("test")
                .blockingGet();
    }

    private static ModuleContext buildModuleContext() {
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
    }

    public static class TLEventHandlerBad extends DnpEventHandler<HelloRequest, HelloResponse> {

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest tlObject) {
            return Try.success(null);
        }
    }

    public static class TLEventHandlerRxBad extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            return Single.just(new HelloResponse("Hi"));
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
    public static class TLEventHandlerRxGood extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        private boolean didRegister = false;
        private boolean didDestroy = false;

        @Override
        public Completable preRegister(DnpContextRx context) {
            return super.preRegister(context).doOnComplete(() -> didRegister = true);
        }

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return Single.just(helloResponse);
        }

        @Override
        public Completable preDestroy(DnpContextRx context) {
            return super.preDestroy(context).doOnComplete(() -> didDestroy = true);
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

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerRxProcessFail extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        public static final String ERROR_MSG = "DEMO";

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            return Single.error(new BadRequestException(ERROR_MSG));
        }
    }
}
