package com.tracelink.dnp.sdk.externalclient;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.externalclient.ExternalClientService;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

public class ExternalClientServiceImpl implements ExternalClientService {

    private final Vertx vertx;
    private final ModuleContext moduleContext;
    private final DnpContextRxImpl dnpContextRxImpl;

    /**
     * Constructor
     *
     * @param dnpContextRx  Startup Context
     */
    public ExternalClientServiceImpl(DnpContextRx dnpContextRx) {
        this.dnpContextRxImpl = (DnpContextRxImpl) dnpContextRx;
        this.vertx = VertxUtils.getInstance().getVertx().orElse(null);
        this.moduleContext = dnpContextRxImpl.getModuleContext();
    }


    /**
     * Send internal event
     *
     * @param eventName         event name
     * @param appName           appName
     * @param internalHeader    Overrides fields of default (startup) header
     * @param data              TLObject
     * @param clazz             Sub Class of TLObject
     * @return String           response as String
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<R> send(String eventName,
                               String appName,
                               HeadersInternalRequestHeaderV2 internalHeader,
                               T data,
                               Class<R> clazz) {

        ContextLogger contextLogger = Utils.createLogger(internalHeader.getDataspace(),
                                        eventName,
                                        internalHeader.getContext().getOwnerId(),
                                        ExternalClientServiceImpl.class,
                                        internalHeader.getLicensePlate(),
                                        moduleContext);


        final PrefixLookupManagerVertex []  prefixLookupManagers = new PrefixLookupManagerVertex[1];
        createPrefixLookupManager(contextLogger, vertx, moduleContext)
                .doOnSuccess(mgr -> prefixLookupManagers[0] = mgr)
                .doOnError(err -> contextLogger.error("Failed to create PrefixLookupManager", err));

        var dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withLogger(contextLogger)
                .withHeader(internalHeader)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManagers[0]);


        var eventClientRx = new EventClientRxImpl(dnpContextBuilder);
        return eventClientRx.send(eventName, appName, data, clazz);
    }

    @Override
    /**
     * Send internal event
     *
     * @param eventName event name
     * @param appName    appName
     * @param internalHeader    Overrides fields of default (startup) header
     * @param serializedRequest Json String
     * @return String    response as String
     */
    public Single<String> send(String eventName,
                        String appName,
                        HeadersInternalRequestHeaderV2 internalHeader,
                        String serializedRequest) {

        ContextLogger contextLogger = Utils.createLogger(internalHeader.getDataspace(),
                eventName,
                internalHeader.getContext().getOwnerId(),
                ExternalClientServiceImpl.class,
                internalHeader.getLicensePlate(),
                moduleContext);

        final PrefixLookupManagerVertex []  prefixLookupManagers = new PrefixLookupManagerVertex[1];
        createPrefixLookupManager(contextLogger, vertx, moduleContext)
                .doOnSuccess(mgr -> prefixLookupManagers[0] = mgr)
                .doOnError(err -> contextLogger.error("Failed to create PrefixLookupManager", err));

        var dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withLogger(contextLogger)
                .withHeader(internalHeader)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManagers[0]);

        var eventClientRx = new EventClientRxImpl(dnpContextBuilder);
        return eventClientRx.send(eventName, serializedRequest);
    }

    private Single<PrefixLookupManagerVertex> createPrefixLookupManager(ContextLogger logger,
                                                                        Vertx vertx,
                                                                        ModuleContext moduleContext) {
        String redisAddr = RedisEnvironment.getRedisAddr();
        int redisPort = RedisEnvironment.getRedisPort();

        return Single.fromCallable(() -> PrefixLookupManagerVertex
                .build(redisAddr, redisPort, vertx, logger, moduleContext.getConfigMap()))
                .flatMap(manager -> manager.initializeRedisClient()
                        .subscribeOn(Schedulers.io()));
    }

}
