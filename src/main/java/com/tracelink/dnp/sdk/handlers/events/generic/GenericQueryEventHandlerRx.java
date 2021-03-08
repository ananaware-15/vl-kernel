package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import io.reactivex.Single;

public class GenericQueryEventHandlerRx extends GenericEventHandlerRx {

    /**
     * Construct a new GenericQueryEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericQueryEventHandlerRx(String dataObject) {
        super(dataObject, DataObjectEventType.QUERY);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        var wvClient = new WvClientRx(context);
        return wvClient.query(event, schemaId)
                .map(GenericTLObjectHelper::buildReadGenericTLObjectResponse)
                .doOnError(ex -> logError(context, ex));
    }
}
