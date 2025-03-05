package com.tracelink.dnp.sdk.context.transport.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.Objects;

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
        return convertHeadersOverride(headersOverride)
                .flatMap(overrides -> sendRx(eventName, appName, data, clazz, overrides))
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
        return convertHeadersOverride(headersOverride)
                .flatMap(overrides -> sendRx(eventName, appName, data, overrides));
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
        return convertHeadersOverride(headersOverride)
                .flatMap(overrides ->  sendRx(eventName, appName, serializedRequest, overrides))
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

    /**
     * Broadcast an event to all instances of an application.
     *
     * @param eventName - Name of event
     * @param appName   - Target application name
     * @param data      - Event data
     * @param <T>       - Data type of request
     * @return Completable
     */
    @Override
    public <T extends TLObject> Completable broadcast(String eventName, String appName, T data) {
        return broadcastRx(eventName, appName, data, Maps.newHashMap());
    }

    /**
     * Broadcast an event to all instances of an application.
     *
     * @param eventName       - Name of event
     * @param appName         - Target application name
     * @param data            - Event data
     * @param headersOverride - POJO containing fields to be overridden in header
     * @param <T>             - Data type of request
     * @return Completable
     */
    @Override
    public <T extends TLObject> Completable broadcast(String eventName,
                                                      String appName,
                                                      T data,
                                                      HeadersOverride headersOverride) {
        return convertHeadersOverride(headersOverride)
                .flatMapCompletable(overrides -> broadcastRx(eventName, appName, data, overrides));
    }

    /**
     * Broadcast an event to all instances of an application.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @return Completable
     */
    @Override
    public Completable broadcast(String eventName, String appName, String serializedRequest) {
        return TLJsonObject.tlFromJson(serializedRequest)
                .toSingle()
                .flatMapCompletable(data -> broadcastRx(eventName, appName, data, Maps.newHashMap()));
    }

    /**
     * Broadcast an event to all instances of an application.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @param headersOverride   - POJO containing fields to be overridden in header
     * @return Completable
     */
    @Override
    public Completable broadcast(String eventName,
                                 String appName,
                                 String serializedRequest,
                                 HeadersOverride headersOverride) {
        return TLJsonObject.tlFromJson(serializedRequest)
                .toSingle()
                .flatMapCompletable(data -> convertHeadersOverride(headersOverride)
                        .flatMapCompletable(overrides -> broadcastRx(eventName, appName, data, overrides)));
    }

    private static Single<Map<String, String>> convertHeadersOverride(HeadersOverride headersOverride) {
        return Objects.isNull(headersOverride)
                ? Single.fromCallable(Maps::newHashMap)
                : Json.convertValue(headersOverride, TypeReferences.MAP_STRING_STRING)
                .map(map -> Maps.filterValues(map, Objects::nonNull))
                .toSingle();
    }
}
