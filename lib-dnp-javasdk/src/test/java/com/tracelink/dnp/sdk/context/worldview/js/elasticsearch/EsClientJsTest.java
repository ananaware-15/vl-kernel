package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.polyglot.config.js.JavaScriptOptions;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;
import com.tracelink.dnp.testutils.featureflags.MockFeatureFlagClientProvider;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.aggregations.Aggregations;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;

public class EsClientJsTest extends JsTestBase {
    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/worldview/elasticsearch/esClientTest.js";

    @BeforeClass
    public static void beforeClass() {
        var featureFlagClient = Mockito.mock(FeatureFlagClient.class);
        Mockito.when(featureFlagClient.check(eq(JavaScriptOptions.USE_FAST_TO_GUEST_OBJECT.name()), anyBoolean()))
                .thenReturn(true);
        MockFeatureFlagClientProvider.setClient(featureFlagClient);
    }

    public EsClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        ElasticsearchClientRx esClientRx = Mockito.mock(ElasticsearchClientRx.class);
        Mockito.when(esClientRx.translate(any())).thenAnswer(inv -> {
            Query query = inv.getArgument(0);
            String queryValue = ((Term) query.getPredicates().get(0).getClauses().get(0)).getFtsInfo().getValue();
            QueryObject queryObject = QueryObject.builder("foo:v1", queryValue)
                    .withResultSize(query.getMaximumResults())
                    .build();
            return Single.just(queryObject);
        });
        Mockito.when(esClientRx.search(any(), any())).thenAnswer(inv -> {
            Aggregations aggregations = new Aggregations(Lists.newArrayList());
            SearchResponse searchResponse = Mockito.mock(SearchResponse.class);
            Mockito.when(searchResponse.getTook()).thenReturn(TimeValue.timeValueSeconds(1));
            Mockito.when(searchResponse.status()).thenReturn(RestStatus.ACCEPTED);
            Mockito.when(searchResponse.getHits()).thenReturn(SearchHits.empty());
            Mockito.when(searchResponse.getAggregations()).thenReturn(aggregations);
            return Single.just(searchResponse);
        });

        mockAWSClientRx(Mockito.mock(S3ClientRx.class), esClientRx, Mockito.mock(MemcachedClientRxImpl.class), Mockito.mock(TLS3ClientRxImpl.class));
        super.beforeEach();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testSearchWithTranslate() {
        String searchPayloadJson = ResourceUtils.loadResource("/elasticsearch/data/searchPayload.json", getClass());
        JsTestEntity jsTestEntity = createEntity("testSearchWithTranslate");
        jsTestEntity.asyncExecute(searchPayloadJson)
                .doOnSuccess(resp -> System.out.println("Search response: " + resp))
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.containsKey("result"), is(true));
                    Map<String, Object> result = (Map<String, Object>) resp.get("result");

                    assertThat(result.containsKey("jsAggregations"), is(true));
                    assertThat(result.containsKey("tookInMillis"), is(true));
                    assertThat(result.containsKey("status"), is(true));
                    assertThat(result.containsKey("jsSearchHits"), is(true));

                    assertThat(result.get("tookInMillis"), is(1000));
                    assertThat(result.get("status"), is(RestStatus.ACCEPTED.name()));

                    Map<String, Object> aggregations = (Map<String, Object>) result.get("jsAggregations");
                    assertThat(aggregations.containsKey("asMap"), is(true));

                    Map<String, Object> searchHits = (Map<String, Object>) result.get("jsSearchHits");
                    assertThat(searchHits.containsKey("hits"), is(true));
                    assertThat(searchHits.containsKey("jsTotalHits"), is(true));
                    return resp;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }
}
