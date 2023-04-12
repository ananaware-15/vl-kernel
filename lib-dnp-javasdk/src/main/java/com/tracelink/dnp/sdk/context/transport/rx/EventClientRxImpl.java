package com.tracelink.dnp.sdk.context.transport.rx;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;

public class EventClientRxImpl extends EventClientBase implements EventClientRx {

    public EventClientRxImpl(DnpContextBuilder builder) {
        super(builder);
    }

    public EventClientRxImpl(EventClientRx client, Headers headers, ContextLogger logger) {
        super((EventClientRxImpl) client, (HeadersImpl) headers, logger);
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
     * @param headersOverride   - POJO containing fields that can be overriden in header
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<R> send(
            String eventName, T data, Class<R> clazz, HeadersOverride headersOverride) {
        return getAppName(eventName).flatMap(appName ->
                send(eventName, appName, data, clazz, headersOverride));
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
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param data              - Event data
     * @param clazz             - Class of response event
     * @param <T>               - Data type of request
     * @param <R>               - Data type of response
     * @param headersOverride   - POJO containing fields that can be overriden in header
     * @return Response
     */
    @Override
    public <T extends TLObject, R extends TLObject> Single<R> send(String eventName,
                                                                   String appName,
                                                                   T data,
                                                                   Class<R> clazz,
                                                                   HeadersOverride headersOverride) {
        ObjectMapper mapper = new ObjectMapper();
        return sendRx(eventName, appName, data, clazz,
                    mapper.convertValue(headersOverride, new TypeReference<Map<String, String>>(){}))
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
     * @param headersOverride   - POJO containing fields that can be overriden in header
     * @return Response as serialized JSON
     */
    @Override
    public <T extends TLObject> Single<String> send(String eventName, T data,  HeadersOverride headersOverride) {
        return getAppName(eventName).flatMap(appName ->
                send(eventName, appName, data, headersOverride));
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
     * @param headersOverride   - POJO containing fields that can be overriden in header
     * @return Response as serialized JSON
     */
    @Override
    public <T extends TLObject> Single<String> send(String eventName,
                                                    String appName,
                                                    T data,
                                                    HeadersOverride headersOverride) {
        ObjectMapper mapper = new ObjectMapper();
        return sendRx(eventName, appName, data,
                mapper.convertValue(headersOverride, new TypeReference<Map<String, String>>(){}));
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
     * @param headersOverride   - POJO containing fields that can be overriden in header
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName, String serializedRequest, HeadersOverride headersOverride) {
        return getAppName(eventName).flatMap(appName ->
                send(eventName, appName, serializedRequest, headersOverride));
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
     * @param headersOverride   - POJO containing fields that can be overriden in header
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName,
                               String appName,
                               String serializedRequest,
                               HeadersOverride headersOverride) {
        ObjectMapper mapper = new ObjectMapper();
        return sendRx(eventName, appName, serializedRequest,
                    mapper.convertValue(headersOverride, new TypeReference<Map<String, String>>(){}))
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
