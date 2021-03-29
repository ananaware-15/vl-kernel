package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.cache.IdentityCache;
import com.tracelink.dnp.sdk.context.transport.EventClientImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import java.util.Collections;
import java.util.HashMap;
import java.util.stream.Collectors;

public class GenericIdentityEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericIdentityEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericIdentityEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.IDENTITY);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {
        return Try.ofNullable(event.get("id"))
                .mapException(ex -> new IllegalArgumentException("'id' missing"))
                .toSingle()
                .map(Object::toString)
                .flatMap(id -> getIdentity(id, context))
                .doOnError(ex -> logError(context, ex));
    }

    protected WvClientRx createWvClient(DnpContextRx context) {
        return new WvClientRx(context);
    }

    protected EventClient createEventClient() {
        return new EventClientImpl(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }

    private Single<GenericTLObject> getIdentity(String id, DnpContextRx context) {
        var wvClient = createWvClient(context);
        return wvClient.read(id, schemaId)
                .map(json -> Json.decodeValue(json, GenericTLObject.class))
                .flatMap(genericTLObject -> constructIdentity(genericTLObject, context, id))
                .doOnError(ex -> logError(context, ex));
    }
    
    private Single<GenericTLObject> constructIdentity(GenericTLObject genericTLObject,
                                                      DnpContextRx context,
                                                      String id) {
        EventClient eventClient = createEventClient();
        return IdentityCache.getIdentityAttributes(schemaId, eventClient, context.log())
                .map(idAttributes -> {
                    if (idAttributes.isEmpty()) {
                        return new GenericTLObject().with("identity", schemaId + id);
                    } else {
                        return new GenericTLObject().with("identity",
                                idAttributes.stream()
                                        .map(attr -> getFieldValue(genericTLObject, attr))
                                        .collect(Collectors.joining(" ")));
                    }
                }).toSingle();
    }

    private String getFieldValue(HashMap<String, Object> map,
                                 String fieldPath) {
        var subpaths = fieldPath.split("_", 2);

        if (subpaths.length == 1) {
            return map.get(subpaths[0]).toString();
        } else {
            return getFieldValue((HashMap<String, Object>) map.get(subpaths[0]), subpaths[1]);
        }

    }
}
