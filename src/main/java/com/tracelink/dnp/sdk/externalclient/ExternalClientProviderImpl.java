package com.tracelink.dnp.sdk.externalclient;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.externalclient.ExternalClient;
import com.tracelink.dnp.adminutils.externalclient.ExternalClientProvider;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang.StringUtils;

public class ExternalClientProviderImpl implements ExternalClientProvider {
    /**
     * Create an external event client
     *
     * @param baseContext - Context with default header fields
     * @param header      - Header containing fields to override
     * @return External event client
     */
    @Override
    public Single<ExternalClient> getClient(DnpContextRx baseContext, HeadersInternalRequestHeaderV2 header) {
        return Try.ofNullable(baseContext)
                .map(DnpContextRxImpl.class::cast)
                .toSingle()
                .flatMap(context -> createContextBuilder(context, header))
                .map(ExternalClientImpl::new);
    }

    private Single<DnpContextBuilder> createContextBuilder(DnpContextRxImpl baseContext,
                                                           HeadersInternalRequestHeaderV2 internalHeader) {
        ModuleContext moduleContext = baseContext.getModuleContext();
        Vertx vertx = VertxUtils.getInstance().getVertx().orElseThrow();
        HeadersInternalRequestHeaderV2 mergedHeader = mergeHeader(baseContext, internalHeader);

        // Create new logger when header has licensePlate
        ContextLogger logger;
        if (StringUtils.isEmpty(internalHeader.getLicensePlate())) {
            logger = baseContext.log();
        } else {
            logger = Utils.createLogger(
                    mergedHeader.getDataspace(),
                    mergedHeader.getEventName(),
                    mergedHeader.getContext().getOwnerId(),
                    ExternalClient.class,
                    mergedHeader.getLicensePlate(),
                    moduleContext);
        }

        return PrefixLookupManagerVertex.build(vertx, logger, moduleContext.getConfigMap())
                .initializeRedisClient()
                .map(prefixLookupManager -> DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                        .withVertx(vertx)
                        .withLogger(logger)
                        .withHeader(mergedHeader)
                        .withModuleContext(moduleContext)
                        .withPrefixLookupManager(prefixLookupManager));
    }

    private HeadersInternalRequestHeaderV2 mergeHeader(DnpContextRxImpl baseContext,
                                                       HeadersInternalRequestHeaderV2 header) {
        return Json.convertValue(header, HeadersInternalRequestHeaderV2.class)
                .onSuccess(hdr -> {
                    // Use values from base context to fill missing fields
                    if (StringUtils.isEmpty(hdr.getLicensePlate())) {
                        hdr.setLicensePlate(baseContext.headers().event().licensePlate());
                    }
                    if (StringUtils.isEmpty(hdr.getDataspace())) {
                        hdr.setDataspace(baseContext.headers().event().dataSpace());
                    }
                    if (hdr.getStack() == null || hdr.getStack().isEmpty()) {
                        // Extracting stack from base context seems difficult so build fresh startup stack
                        hdr.setStack(CallStackUtils.buildCallStackStartup(
                                baseContext.getModuleContext(), baseContext.log()));
                    }
                    if (StringUtils.isEmpty(hdr.getContextualOwner())) {
                        hdr.setContextualOwner(baseContext.headers().event().contextualOwner());
                    }

                    var headerContext = hdr.getContext();
                    if (StringUtils.isEmpty(headerContext.getOwnerId())) {
                        headerContext.setOwnerId(baseContext.headers().event().ownerId());
                    }
                    if (StringUtils.isEmpty(headerContext.getAppName())) {
                        headerContext.setAppName(baseContext.headers().event().appName());
                    }
                })
                .get();
    }
}
