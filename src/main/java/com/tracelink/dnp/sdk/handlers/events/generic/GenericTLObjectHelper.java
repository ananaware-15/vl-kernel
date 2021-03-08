package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;

import java.util.List;
import java.util.stream.Collectors;

public class GenericTLObjectHelper {
    /**
     * Builds the read generic TL Object response.
     * @param readResult - The TLDB read result.
     * @return the generic TL Object.
     */
    public static GenericTLObject buildReadGenericTLObjectResponse(ReadResult readResult) {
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
