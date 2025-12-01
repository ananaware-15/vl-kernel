package com.tracelink.dnp.sdk.context.cache;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.powermock.api.mockito.PowerMockito;

import java.util.List;
import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class MockTlDBCalls {

    public static Try<Void> mockTldbGetOneCall(TLDBClientRx tldbClient) {
        return Try.run(() -> {
            // Mock child facet
            String childFacetedName = "childFacetedName";
            long childMatchedDocsCount = 1;

            var wvChildFacet = PowerMockito.mock(com.tracelink.wv.client.result.FacetedResult.FacetedCounter.class);
            PowerMockito.when(wvChildFacet.getFacetedName()).thenReturn(childFacetedName);
            PowerMockito.when(wvChildFacet.getMatchedDocsCount()).thenReturn(childMatchedDocsCount);

            // Mock Facet
            String facetIndexName = "facetIndexName";
            String facetPath = "path";
            long facetMatchedDocsCount = 1;
            long facetChildFacetsCount = 1;

            var wvFacet = PowerMockito.mock(com.tracelink.wv.client.result.FacetedResult.class);
            PowerMockito.when(wvFacet.getIndexName()).thenReturn(facetIndexName);
            PowerMockito.when(wvFacet.getPath()).thenReturn(List.of(facetPath));
            PowerMockito.when(wvFacet.getMatchedDocsCount()).thenReturn(facetMatchedDocsCount);
            PowerMockito.when(wvFacet.getChildFacets()).thenReturn(List.of(wvChildFacet));
            PowerMockito.when(wvFacet.getChildFacetsCount()).thenReturn(facetChildFacetsCount);

            // Mock Metadata
            int metadataDataVersion = 1;
            long metadataDbTxId = 1;
            String metadataIndexTarget = "indexTarget";
            String metadataKey = "key";
            String metadataSchemaId = "schema";
            int metadataSchemaVersion = 1;

            var readResultEntryMetadata = PowerMockito.mock(com.tracelink.wv.utils.common.model.misc.Metadata.class);
            PowerMockito.when(readResultEntryMetadata.getDataVersion()).thenReturn(metadataDataVersion);
            PowerMockito.when(readResultEntryMetadata.getDbTxId()).thenReturn(metadataDbTxId);
            PowerMockito.when(readResultEntryMetadata.getIndexTarget()).thenReturn(metadataIndexTarget);
            PowerMockito.when(readResultEntryMetadata.getKey()).thenReturn(metadataKey);
            PowerMockito.when(readResultEntryMetadata.getSchemaId()).thenReturn(metadataSchemaId);
            PowerMockito.when(readResultEntryMetadata.getSchemaVersion()).thenReturn(metadataSchemaVersion);

            // Mock Read Result Entry
            String readResultEntryPrimaryKey = "primaryKey";
            String readResultEntryPayload = "payload";

            var wvReadResultEntry = PowerMockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);
            PowerMockito.when(wvReadResultEntry.primaryKey()).thenReturn(Optional.of(readResultEntryPrimaryKey));
            PowerMockito.when(wvReadResultEntry.getPayload()).thenReturn(Optional.of(readResultEntryPayload));
            PowerMockito.when(wvReadResultEntry.getMetadata()).thenReturn(Optional.of(readResultEntryMetadata));

            // Mock Read Result
            final String message = "xyz";
            long dbTxId = 100;
            String pagingInfo = "pagingInfo";

            var wvReadResult = PowerMockito.mock(com.tracelink.wv.client.result.ReadResult.class);
            PowerMockito.when(wvReadResult.getDbTxId()).thenReturn(dbTxId);
            PowerMockito.when(wvReadResult.getPagingInfo()).thenReturn(pagingInfo);
            PowerMockito.when(wvReadResult.getFacets()).thenReturn(List.of(wvFacet));
            PowerMockito.when(wvReadResult.getDocuments()).thenReturn(List.of(wvReadResultEntry));

            WorldviewReadResultImpl result = new WorldviewReadResultImpl(wvReadResult);

            PowerMockito.when(tldbClient.getOne(anyString(), any())).thenAnswer(inv -> {
                String value = inv.getArgument(0);
                assertThat(value, is(message));
                return Single.just(result);
            });
        });
    }
}
