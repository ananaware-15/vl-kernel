package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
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
        // TODO: return hash for identity
        return null;
    }
}
