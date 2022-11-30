package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;

import java.util.List;
import java.util.stream.Collectors;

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

        var wvClient = new WvClientRx(context, eventType);
        return wvClient.query(event, schemaId)
                .map(GenericQueryEventHandlerRx::buildReadGenericTLObjectResponse)
                .doOnError(ex -> logError(context, ex));
    }

    /**
     * Builds the read generic TL Object response.
     * @param readResult - The TLDB read result.
     * @return the generic TL Object.
     */
    private static GenericTLObject buildReadGenericTLObjectResponse(ReadResult readResult) {
        return new GenericTLObject()
                .with("documents", convertDocuments(readResult.documents()))
                .with("facets", readResult.facets())
                .with("pagingInfo", readResult.pagingInfo());
    }

    private static List<GenericTLObject> convertDocuments(List<? extends ReadResultEntry> documents) {
        return documents.stream()
                .map(doc -> {
                    GenericTLObject newDoc = new GenericTLObject();
                    doc.metadata().ifPresent(metadata -> setMetadata(newDoc, metadata));
                    doc.primaryKey().ifPresent(key -> newDoc.put("primaryKey", key));
                    doc.payload().ifPresent(payload -> setPayload(newDoc, payload));
                    return newDoc;
                })
                .collect(Collectors.toList());
    }

    private static void setMetadata(GenericTLObject doc, Object value) {
        Json.convertValue(value, TypeReferences.MAP_STRING_OBJECT)
                .onSuccess(map -> doc.put("metadata", map));
    }

    private static void setPayload(GenericTLObject doc, String payload) {
        Json.decodeValue(payload, TypeReferences.MAP_STRING_OBJECT)
                .onSuccess(map -> doc.put("payload", map));
    }
}
