package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;

public class EventClientRxImpl extends EventClientBase implements EventClientRx {

    /**
      * Construct an EventClientRxImpl.
      *
      * @param builder - Context builder
      */
    public EventClientRxImpl(DnpContextBuilder builder) {
        super(builder);
        builder.getLogger().info("Creating rx event client with stack: ");
        if (MapUtils.isEmpty(builder.getHeader().getStack())) {
            builder.getLogger().info("Empty stack.");
        } else {
            builder.getHeader().getStack().forEach((key, val) ->
                    builder.getLogger().info("Key: " + key + ", Value: " + val));
        }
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
        return sendRx(eventName, appName, data, clazz);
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
     * Send an event to a specific application and receive the response, both as serialized JSON.
     *
     * @param eventName         - Name of event
     * @param appName           - Target application name
     * @param serializedRequest - Request as serialized JSON
     * @return Response as serialized JSON
     */
    @Override
    public Single<String> send(String eventName, String appName, String serializedRequest) {
        return sendRx(eventName, appName, serializedRequest);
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
