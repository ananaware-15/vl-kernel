package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;

public class EventClientRxImpl extends EventClientBase implements EventClientRx {

    public EventClientRxImpl(DnpContextBuilder builder) {
        super(builder);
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
    public <T extends TLObject, R extends TLObject> Single<R> send(String eventName,
                                                                   T data,
                                                                   Class<R> clazz) {
        return getAppName(eventName).flatMap(appName -> send(eventName, appName, data, clazz));
    }

    /**
     * Send an event and receive the response.
     *
     * @param eventName             - Name of event
     * @param data                  - Event data
     * @param clazz                 - Class of response event
     * @param <T>                   - Data type of request
     * @param <R>                   - Data type of response
     * @param overrideHeadersMap   - Map of key, value pairs to override HeadersInternalRequestHeader fields
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<R> send(
            String eventName, T data, Class<R> clazz, Map<String, String> overrideHeadersMap) {
        return getAppName(eventName).flatMap(appName -> send(eventName, appName, data, clazz, overrideHeadersMap));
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
    public <T extends TLObject, R extends TLObject> Single<R> send(String eventName,
                                                                   String appName,
                                                                   T data,
                                                                   Class<R> clazz) {
        return sendRx(eventName, appName, data, clazz)
                .map(Pair::getRight);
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
     * @param overrideHeadersMap   - Map of key, value pairs to override HeadersInternalRequestHeader fields
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<R> send(String eventName,
                                                                   String appName,
                                                                   T data,
                                                                   Class<R> clazz,
                                                                   Map<String, String> overrideHeadersMap) {
        return sendRx(eventName, appName, data, clazz, overrideHeadersMap)
                .map(Pair::getRight);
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
    public <T extends TLObject> Single<String> send(String eventName, T data) {
        return getAppName(eventName).flatMap(appName -> send(eventName, appName, data));
    }

    /**
     * Send an event and receive the response as serialized JSON.
     *
     * @param eventName - Name of event
     * @param data      - Event data
     * @param <T>       - Data type of request
     * @param overrideHeadersMap   - Map of key, value pairs to override HeadersInternalRequestHeader fields
     * @return Response as serialized JSON
     */
    @Override
    public <T extends TLObject> Single<String> send(String eventName, T data,  Map<String, String> overrideHeadersMap) {
        return getAppName(eventName).flatMap(appName -> send(eventName, appName, data, overrideHeadersMap));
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
    public <T extends TLObject> Single<String> send(String eventName, String appName, T data) {
        return sendRx(eventName, appName, data);
    }

    /**
     * Send an event and receive the response as serialized JSON.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @param <T>       - Data type of request
     * @param overrideHeadersMap   - Map of key, value pairs to override HeadersInternalRequestHeader fields
     * @return Response as serialized JSON
     */
    @Override
    public <T extends TLObject> Single<String> send(String eventName,
                                             String appName,
                                             T data,
                                             Map<String, String> overrideHeadersMap) {
        return sendRx(eventName, appName, data, overrideHeadersMap);
    }

    /**
     * Send an event and receive the response, both as serialized JSON.
     *
     * @param eventName         - Name of event
     * @param serializedRequest - Request as serialized JSON
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName, String serializedRequest) {
        return getAppName(eventName).flatMap(appName -> send(eventName, appName, serializedRequest));
    }

    /**
     * Send an event and receive the response, both as serialized JSON.
     *
     * @param eventName         - Name of event
     * @param serializedRequest - Request as serialized JSON
     * @param overrideHeadersMap   - Map of key, value pairs to override HeadersInternalRequestHeader fields
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName, String serializedRequest, Map<String, String> overrideHeadersMap) {
        return getAppName(eventName).flatMap(appName ->
                send(eventName, appName, serializedRequest, overrideHeadersMap));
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
    public Single<String> send(String eventName, String appName, String serializedRequest) {
        return sendRx(eventName, appName, serializedRequest)
                .map(Pair::getRight);
    }

    /**
     * Send an event to a specific application and receive the response, both as serialized JSON.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @param overrideHeadersMap   - Map of key, value pairs to override HeadersInternalRequestHeader fields
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName,
                        String appName,
                        String serializedRequest,
                        Map<String, String> overrideHeadersMap) {
        return sendRx(eventName, appName, serializedRequest, overrideHeadersMap)
                .map(Pair::getRight);
    }

    @Override
    public Single<TLObject> sendCondition(TLObject data) {
        return sendConditionRx(data);
    }

    @Override
    public Single<TLObject> sendTransition(TLObject data) {
        return sendTransitionRx(data);
    }

}
