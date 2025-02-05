package com.tracelink.dnp.sdk.externalclient;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.externalclient.ExternalClient;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

public class ExternalClientImpl extends EventClientBase implements ExternalClient {
    public ExternalClientImpl(DnpContextBuilder builder) {
        super(builder);
    }

    /**
     * Send an event to a specific application and receive the response header and payload
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @param clazz     - Class of response event
     * @param <T>       - Data type of request
     * @param <R>       - Data type of response
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<Pair<HeadersInternalResponseHeaderV2, R>>
            send(String eventName, String appName, T data, Class<R> clazz) {
        return super.sendRx(eventName, appName, data, clazz);
    }

    /**
     * Send an event to a specific application and receive the response header and payload, payloads as serialized JSON
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @return Response as serialized JSON
     */
    @Override
    public Single<Pair<HeadersInternalResponseHeaderV2, String>> send(String eventName,
                                                                      String appName,
                                                                      String serializedRequest) {
        return super.sendRx(eventName, appName, serializedRequest);
    }

    /**
     * Broadcast an event to all instances of the application.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @return Completable
     */
    public Completable broadcast(String eventName, String appName, String serializedRequest) {
        return TLJsonObject.tlFromJson(serializedRequest)
                .toSingle()
                .flatMapCompletable(data -> broadcastRx(eventName, appName, data, Maps.newHashMap()));
    }
}
