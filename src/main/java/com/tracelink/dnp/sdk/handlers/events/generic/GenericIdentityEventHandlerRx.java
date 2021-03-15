package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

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
                .flatMap(id -> getIdentity(id, schemaId))
                .doOnError(ex -> logError(context, ex));
    }

    private Single<GenericTLObject> getIdentity(String id, String schemaId) {
        // TODO: TLNK-30337 replace with real implementation. For now return identity as schemaId + id
        return Single.just(new GenericTLObject().with("identity", schemaId + id));
    }
}
