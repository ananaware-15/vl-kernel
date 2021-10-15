package com.tracelink.dnp.sdk.externalclient;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.externalclient.ExternalClient;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang.StringUtils;

import java.util.Map;

public class ExternalClientImpl implements ExternalClient {

    private final DnpContextRx dnpContextRx;
    private final ModuleContext moduleContext;
    private final Vertx vertx;
    private final Map<String, Object> stack;

    /**
     * Constructor
     *
     * @param dnpContextRx  default context
     */
    public ExternalClientImpl(DnpContextRx dnpContextRx) {
        this.dnpContextRx = dnpContextRx;
        this.moduleContext = ((DnpContextRxImpl)dnpContextRx).getModuleContext();
        this.vertx = VertxUtils.getInstance().getVertx().orElseThrow();
        this.stack = CallStackUtils.buildCallStackStartup(this.moduleContext, this.dnpContextRx.log());
    }

    /**
     * Send an event to a specific application and receive the response.
     * Customize event header using fields from internalHeader parameter, defaults to header from provider context
     *
     * @param eventName      - Name of event
     * @param appName        - Target application name
     * @param internalHeader - Header containing fields to override
     * @param data           - Event data
     * @param clazz          - Class of response event
     * @param <T>            - Data type of request
     * @param <R>            - Data type of response
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<R> send(String eventName,
                               String appName,
                               HeadersInternalRequestHeaderV2 internalHeader,
                               T data,
                               Class<R> clazz) {
        return createEventClient(eventName, internalHeader)
                .flatMap(eventClient -> eventClient.send(eventName, appName, data, clazz));
    }

    /**
     * Send an event to a specific application and receive the response, both as serialized JSON.
     * Customize event header using fields from internalHeader parameter, defaults to header from provider context
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param internalHeader    - Header containing fields to override
     * @param serializedRequest - Request as serialized JSON
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName,
                        String appName,
                        HeadersInternalRequestHeaderV2 internalHeader,
                        String serializedRequest) {
        return createEventClient(eventName, internalHeader)
                .flatMap(eventClient -> eventClient.send(eventName, appName, serializedRequest));
    }

    private Single<EventClientRx> createEventClient(String eventName, HeadersInternalRequestHeaderV2 internalHeader) {
        HeadersInternalRequestHeaderV2 mergedHeader = mergeHeader(internalHeader);

        // Create new logger when header has licensePlate
        ContextLogger logger;
        if (StringUtils.isEmpty(internalHeader.getLicensePlate())) {
            logger = dnpContextRx.log();
        } else {
            logger = Utils.createLogger(
                    mergedHeader.getDataspace(),
                    eventName,
                    mergedHeader.getContext().getOwnerId(),
                    this.getClass(),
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
                        .withPrefixLookupManager(prefixLookupManager))
                .map(EventClientRxImpl::new);
    }

    private HeadersInternalRequestHeaderV2 mergeHeader(HeadersInternalRequestHeaderV2 header) {
        return Json.convertValue(header, HeadersInternalRequestHeaderV2.class)
                .onSuccess(hdr -> {
                    // Use values from startup context to fill missing fields
                    if (StringUtils.isEmpty(hdr.getLicensePlate())) {
                        hdr.setLicensePlate(dnpContextRx.headers().event().licensePlate());
                    }
                    if (StringUtils.isEmpty(hdr.getDataspace())) {
                        hdr.setDataspace(dnpContextRx.headers().event().dataSpace());
                    }
                    if (hdr.getStack() == null || hdr.getStack().isEmpty()) {
                        hdr.setStack(stack);
                    }
                    if (StringUtils.isEmpty(hdr.getContextualOwner())) {
                        hdr.setContextualOwner(dnpContextRx.headers().event().contextualOwner());
                    }

                    var headerContext = hdr.getContext();
                    if (StringUtils.isEmpty(headerContext.getOwnerId())) {
                        headerContext.setOwnerId(dnpContextRx.headers().event().ownerId());
                    }
                    if (StringUtils.isEmpty(headerContext.getAppName())) {
                        headerContext.setAppName(dnpContextRx.headers().event().appName());
                    }
                })
                .get();
    }
}
