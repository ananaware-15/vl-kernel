package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.cache.IdentityCache;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;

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
        return new WvClientRx(context, eventType);
    }

    /**
     * Get the identity by fetching the instance via worldview client and
     * retrieve the identity attribute values of the instance
     *
     * @param id      Instance id
     * @param context DnpContextRx
     * @return GenericTLObject containing the identity of a given instance
     */
    private Single<GenericTLObject> getIdentity(String id, DnpContextRx context) {
        var wvClient = createWvClient(context);
        return wvClient.read(id, schemaId)
                .map(json -> Json.decodeValue(json, GenericTLObject.class))
                .flatMap(genericTLObject -> constructIdentity(genericTLObject, context, id))
                .doOnError(ex -> logError(context, ex));
    }

    /**
     * Construct identity, if no identity attributes specified for this object type, then return a default value,
     * Otherwise get the value from the object returned by worldview client
     *
     * @param genericTLObject Object returned by worldview client
     * @param context         DnpContextRx
     * @param id              Instance id
     * @return GenericTLObject containing the identity of a given instance
     */
    private Single<GenericTLObject> constructIdentity(GenericTLObject genericTLObject,
                                                      DnpContextRx context,
                                                      String id) {

        return IdentityCache.getIdentityAttributes(dataObject, context.transport().events(), context.log())
                .map(idAttributes -> {
                    if (idAttributes.isEmpty()) {
                        return new GenericTLObject().with("identity", dataObject + "_" + id);
                    } else {
                        return new GenericTLObject().with("identity",
                                idAttributes.stream()
                                        .map(attr -> getIdentityAttributeValue(genericTLObject, attr))
                                        .collect(Collectors.joining(" ")));
                    }
                });
    }

    private String getIdentityAttributeValue(HashMap<String, Object> map,
                                             String fieldPath) {
        var subpaths = fieldPath.split("_", 2);

        if (subpaths.length == 1) {
            return map.get(subpaths[0]).toString();
        } else {
            return getIdentityAttributeValue((HashMap<String, Object>) map.get(subpaths[0]), subpaths[1]);
        }

    }
}
