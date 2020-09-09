package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

public class EventClientImpl extends EventClientBase implements EventClient {

    EventClientImpl(DnpContextBuilder builder,
                    PrefixLookupManager prefixLookupManager) {

        super(builder, prefixLookupManager);
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName - Name of event
     * @param data      - Event data
     * @param clazz     - Class of response event
     * @param <T>       - Data type of request
     * @param <R>       - Data type of response
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Try<R> send(String eventName,
                                                                T data,
                                                                Class<R> clazz) {
        var send = getAppName(eventName)
                .flatMap(appName -> sendRx(eventName, appName, data, clazz));

        return blockingGetT(send);
    }

    /**
     * Send an event to a specific application and receive the response.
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
    public <T extends TLObject, R extends TLObject> Try<R> send(String eventName,
                                                                String appName,
                                                                T data,
                                                                Class<R> clazz) {
        var send = sendRx(eventName, appName, data, clazz);
        return blockingGetT(send);
    }

    /**
     * Send an event and receive the response as serialized JSON.
     *
     * @param eventName - Name of event
     * @param data      - Event data
     * @param <T>       - Data type of request
     * @return Response as serialized JSON
     */
    @Override
    public <T extends TLObject> Try<String> send(String eventName, T data) {

        var send = getAppName(eventName)
                .flatMap(appName -> sendRx(eventName, appName, data));

        return blockingGetString(send);
    }

    /**
     * Send an event and receive the response as serialized JSON.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @param <T>       - Data type of request
     * @return Response as serialized JSON
     */
    @Override
    public <T extends TLObject> Try<String> send(String eventName, String appName, T data) {
        var send = sendRx(eventName, appName, data);
        return blockingGetString(send);
    }

    /**
     * Send an event and receive the response, both as serialized JSON.
     *
     * @param eventName         - Name of event
     * @param serializedRequest - Request as serialized JSON
     * @return Response as serialized JSON
     */
    @Override
    public Try<String> send(String eventName, String serializedRequest) {
        var send = getAppName(eventName)
                .flatMap(appName -> sendRx(eventName, appName, serializedRequest));

        return blockingGetString(send);
    }

    /**
     * Send an event to a specific application and receive the response, both as serialized JSON.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @return Response as serialized JSON
     */
    @Override
    public Try<String> send(String eventName, String appName, String serializedRequest) {
        var send = sendRx(eventName, appName, serializedRequest);
        return blockingGetString(send);
    }

    private <T extends TLObject> Try<T> blockingGetT(Single<T> sendRx) {
        return Try.of(sendRx::blockingGet).mapException(Throwable::getCause);
    }

    private Try<String> blockingGetString(Single<String> sendRx) {
        return Try.of(sendRx::blockingGet).mapException(Throwable::getCause);
    }
}
