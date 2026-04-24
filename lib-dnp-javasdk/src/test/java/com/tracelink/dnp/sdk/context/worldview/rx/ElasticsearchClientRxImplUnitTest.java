package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.tracelink.bedrock.utils.RerankingUtils;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.SemanticSearchQuery;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchCustomizationCache;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.SemanticSearchToOpenSearchQueryConverter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.schema.*;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.search.SearchResponse;
import org.mockito.Mockito;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.IndicesClient;
import org.opensearch.client.RequestOptions;
import org.opensearch.core.rest.RestStatus;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.index.query.*;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import io.reactivex.Maybe;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Unit tests for ElasticsearchClientRxImpl class.
 * Tests vector database operations including vector embedding transformations,
 * non-embedded vector handling, and error scenarios with incorrect data types.
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({IndicesClient.class, org.opensearch.client.RestHighLevelClient.class, ElasticsearchUtils.class, OS2ESResponseConverter.class, SemanticSearchToOpenSearchQueryConverter.class, RerankingUtils.class})
public class ElasticsearchClientRxImplUnitTest {

    @Mock
    private ContextLogger contextLogger;
    @Mock
    private WvAccessControls wvAccessControls;
    @Mock
    private RestHighLevelClient restHighLevelClient;
    @Mock
    private WorldviewMetricRegistry worldviewMetricRegistry;
    @Mock
    private RedisClient redisClient;
    @Mock
    private DnpContextRx dnpContextRx;
    @Mock
    private ElasticsearchClientRxFactory factory;
    @Mock
    private SolutionClient solutionClient;
    @Mock
    private EventHeaders eventHeaders;
    @Mock
    private TLAuthzTokenClient tokenClient;
    @Mock
    private BulkResponse mockBulkResponse;
    @Mock
    private ConfigurationClient configurationClient;

    private ElasticsearchClientRxImpl elasticsearchClient;

    private static final String TEST_SCHEMA_ID = "tlqe-jswvtestapp:TlqeVectorDbTesting1";
    private static final String TEST_SOLUTION_ID = "test-solution-id";
    private static final String TEST_OWNER_ID = "test-owner";
    private static final String TEST_APP_NAME = "datamesh-pipeline-manager";
    private static final String TEST_DATASPACE = "test-dataspace";

    static {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(ElasticsearchClientRxImplUnitTest.class);
        FeatureFlagClientProviderImpl.initialize(logger).blockingAwait();
    }

    @Before
    public void setUp() throws Exception {
        // Setup event headers
        when(eventHeaders.ownerId()).thenReturn(TEST_OWNER_ID);
        when(eventHeaders.appName()).thenReturn(TEST_APP_NAME);
        when(eventHeaders.dataSpace()).thenReturn(TEST_DATASPACE);
        when(eventHeaders.processNetworkId()).thenReturn("test-process-network-id");

        // Setup solution client
        when(solutionClient.id()).thenReturn(TEST_SOLUTION_ID);
        when(dnpContextRx.solution()).thenReturn(solutionClient);
        when(dnpContextRx.log()).thenReturn(contextLogger);
        when(dnpContextRx.configuration()).thenReturn(configurationClient);
        when(dnpContextRx.configuration().getValue(any(), any(),any())).thenReturn("us-east-1");

        TransportClientRx transportClientRxMock = mock(TransportClientRx.class);
        Mockito.when(transportClientRxMock.events()).thenReturn(mock(EventClientRx.class));
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRxMock);

        PowerMockito.mockStatic(ElasticsearchUtils.class);
        PowerMockito.mockStatic(RerankingUtils.class);

        // Mock the ElasticsearchUtils.getElasticsearchCustomizationCacheEntry method
        ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry mockCacheEntry =
                mock(ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry.class);

        ElasticsearchCustomizationCache.ElasticSearchCacheEntry mockInnerCacheEntry =
                mock(ElasticsearchCustomizationCache.ElasticSearchCacheEntry.class);

        // Create mock stored fields set
        Set<Pair<String, Boolean>> mockMappingFieldsSet = new HashSet<>();
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeESSubject", true));
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails", true));
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeESAddress.tlqeESCity", true));
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeESAddress.tlqeESZipCode_vectors.tlqeESZipCode_vector", true));
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeESAddress.tlqeESZipCode_vectors_array.tlqeESZipCode_vectors.tlqeESZipCode_vector", true));
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.vectorEmbeddingTopLevelField_vectors.vectorEmbeddingTopLevelField_vector", true));
        mockMappingFieldsSet.add(Pair.of("tlqe-jswvtestapp:TlqeVectorDbTesting1.vectorEmbeddingTopLevelField_vectors_array.vectorEmbeddingTopLevelField_vectors.vectorEmbeddingTopLevelField_vector", true));
        mockMappingFieldsSet.add(Pair.of("id", true));
        mockMappingFieldsSet.add(Pair.of("schemaId", true));
        mockMappingFieldsSet.add(Pair.of("schemaVersion", true));
        mockMappingFieldsSet.add(Pair.of("dataVersion", true));
        mockMappingFieldsSet.add(Pair.of("objectType", true));
        mockMappingFieldsSet.add(Pair.of("contextualOwnerId", true));
        mockMappingFieldsSet.add(Pair.of("appName", true));
        mockMappingFieldsSet.add(Pair.of("dataspace", true));
        mockMappingFieldsSet.add(Pair.of("createdByUserId", true));
        mockMappingFieldsSet.add(Pair.of("creationDateTime", true));
        mockMappingFieldsSet.add(Pair.of("lastUpdatedByUserId", true));
        mockMappingFieldsSet.add(Pair.of("lastUpdatedDateTime", true));
        mockMappingFieldsSet.add(Pair.of("currentBaseState", true));
        mockMappingFieldsSet.add(Pair.of("currentSubState", true));
        mockMappingFieldsSet.add(Pair.of("subWorkflowName", true));
        mockMappingFieldsSet.add(Pair.of("tiebreakerId", true));
        mockMappingFieldsSet.add(Pair.of("reasoningArtifactId", true));
        mockMappingFieldsSet.add(Pair.of("ownerId", true));

        // Setup the mock cache entry
        when(mockInnerCacheEntry.getMappingFieldsSet()).thenReturn(mockMappingFieldsSet);
        when(mockCacheEntry.getCacheEntry()).thenReturn(mockInnerCacheEntry);
        when(mockCacheEntry.isProviderNameSetForSubtype()).thenReturn(false);

        PowerMockito.when(ElasticsearchUtils.getElasticsearchCustomizationCacheEntry(
                        anyString(), anyString(), anyInt(), isNull(), anyString(),
                        any(ContextLogger.class), any(Single.class), any(ESIndexTypeEnum.class),
                        any(RestHighLevelClient.class), any(DnpContextRx.class), any(ClientSchemaManager.class)))
                .thenReturn(Maybe.just(mockCacheEntry));


        PowerMockito.mockStatic(OS2ESResponseConverter.class);

        // Create a mock Elasticsearch BulkResponse to return from the converter
        org.elasticsearch.action.bulk.BulkResponse mockElasticsearchBulkResponse =
                mock(org.elasticsearch.action.bulk.BulkResponse.class);

        // Configure the mock Elasticsearch response
        when(mockElasticsearchBulkResponse.status()).thenReturn(org.elasticsearch.rest.RestStatus.OK);
        when(mockElasticsearchBulkResponse.hasFailures()).thenReturn(false);

        // Mock the convertBulkResponse method to return the Elasticsearch BulkResponse
        PowerMockito.when(OS2ESResponseConverter.convertBulkResponse(any(BulkResponse.class),
                        any(ContextLogger.class)))
                .thenReturn(mockElasticsearchBulkResponse);

        // Setup redis client
        when(redisClient.init()).thenReturn(Single.just(mock(TLRedisClient.class)));

        // Setup bulk response
        when(mockBulkResponse.status()).thenReturn(RestStatus.OK);
        when(mockBulkResponse.hasFailures()).thenReturn(false);

        // Setup metric registry
        when(worldviewMetricRegistry.getCounter(any(WorldviewMetricsEnum.class))).thenReturn(mock(Counter.class));
        when(worldviewMetricRegistry.getSuccessCounter(any(WorldviewMetricsEnum.class))).thenReturn(mock(Counter.class));
        when(worldviewMetricRegistry.getFailureCounter(any(WorldviewMetricsEnum.class), any(Throwable.class))).thenReturn(mock(Counter.class));
        when(worldviewMetricRegistry.getTimer(any())).thenReturn(mock(Timer.class));
        when(worldviewMetricRegistry.getSuccessTimer(any())).thenReturn(mock(Timer.class));
        when(worldviewMetricRegistry.getFailureTimer(any(), any())).thenReturn(mock(Timer.class));

        // Setup elasticsearch client
        restHighLevelClient = PowerMockito.mock(RestHighLevelClient.class);
        IndicesClient mockIndicesClient = PowerMockito.mock(IndicesClient.class);
        PowerMockito.when(restHighLevelClient.indices()).thenReturn(mockIndicesClient);
        when(mockIndicesClient.getAlias(any(GetAliasesRequest.class), any(RequestOptions.class)))
                .thenReturn(mock(GetAliasesResponse.class));
        when(factory.getElasticsearchClient(any(Boolean.class))).thenReturn(restHighLevelClient);

        // Setup schema manager
        ClientSchemaManager esClientSchemaManager = new ClientSchemaManager(SchemaType.ELASTICSEARCH);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.VECTOR);
        List<String> schemas = new ArrayList<>();
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/tlqe-jswvtestapp:TlqeVectorDbTesting1:v1.json"));
        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(schemas).get());

        // Setup access controls
        when(wvAccessControls.hasAccess(anyString(), anyMap(), any(DnpHeaderDataAdapter.class), anyBoolean(), any(ClientSchemaManager.class), anyString()))
                .thenReturn(true);
        when(wvAccessControls.getTokenClient()).thenReturn(tokenClient);
        when(tokenClient.getUserId()).thenReturn("user-1");

        // Create elasticsearch client
        elasticsearchClient = new ElasticsearchClientRxImpl(
                contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                esClientSchemaManager,
                clientSchemaManager,
                wvAccessControls,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                dnpContextRx,
                factory
        );

        // Mock static SemanticSearchToOpenSearchQueryConverter.getEmbeddings
        // Default mock to returns flat array-of-arrays (3 vectors, each with 8 floats)
        // This matches what transformFlatVectorArray expects: [[v1..v8], [v1..v8], [v1..v8]]
        PowerMockito.mockStatic(SemanticSearchToOpenSearchQueryConverter.class);
        PowerMockito.when(SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString()))
                .thenReturn(Single.just(buildMockEmbedding(3, 8)));
    }

    /**
     * Tests indexing with vector embedded data.
     * Verifies that vector embedding fields are correctly transformed with _vectors suffix
     * and the payload is successfully indexed to Elasticsearch.
     */
    @Test
    public void testIndex_WithVectorEmbedded() throws Exception {
        // Arrange
        String testPayload = createVectorDbTestingPayload(false);
        List<String> payloads = Arrays.asList(testPayload);

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        // Act
        Single<org.elasticsearch.action.bulk.BulkResponse> result = elasticsearchClient.index(ESIndexTypeEnum.VECTOR, payloads, ESApiVersionEnum.V1);

        // Assert
        org.elasticsearch.action.bulk.BulkResponse response = result.blockingGet();
        assertNotNull(response);
        assertEquals(org.elasticsearch.rest.RestStatus.OK, response.status());

        BulkRequest capturedRequest = bulkRequestCaptor.getValue();
        assertNotNull(capturedRequest);
        assertTrue(capturedRequest.numberOfActions() > 0);

        // Verify vector transformation
        DocWriteRequest<?> firstRequest = capturedRequest.requests().get(0);
        IndexRequest indexRequest = (IndexRequest) firstRequest;
        String sourceAsString = indexRequest.source().utf8ToString();

        ObjectMapper mapper = Json.IMPL.getMapper();
        JsonNode transformedPayload = mapper.readTree(sourceAsString);
        JsonNode dataSection = transformedPayload.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        assertNotNull("VDB Embedding field should be stay with raw value", dataSection.get("vectorEmbeddingTopLevelField"));
        JsonNode vectorsField = dataSection.get("vectorEmbeddingTopLevelField_vectors");
        assertNotNull(vectorsField);
        assertTrue(vectorsField.isArray());
        assertEquals(3, vectorsField.size());

        // Loop through all 3 vector elements and assert each one
        for (int i = 0; i < vectorsField.size(); i++) {
            JsonNode vectorElement = vectorsField.get(i);
            assertNotNull("Vector element at index " + i + " should not be null", vectorElement);

            JsonNode vectorField = vectorElement.get("vectorEmbeddingTopLevelField_vector");
            assertNotNull("Vector field at index " + i + " should not be null", vectorField);
            assertTrue("Vector field at index " + i + " should be an array", vectorField.isArray());
            assertEquals("Vector field at index " + i + " should have 8 elements", 8, vectorField.size());

            // Verify each element in the vector array is a number
            for (int j = 0; j < vectorField.size(); j++) {
                JsonNode vectorValue = vectorField.get(j);
                assertTrue("Vector value at index [" + i + "][" + j + "] should be a number",
                        vectorValue.isNumber());
            }
        }
    }

    /**
     * Verifies that indexForICS handles OpenSearch token expiry correctly.
     * The test simulates a token expiry on the first call, triggers a retry
     * with a refreshed Elasticsearch client, and ensures the indexing
     * operation completes successfully.
     *
     * @throws Exception if an unexpected error occurs during test execution
     */
    @Test
    public void testIndexForICS_WithTokenExpiry() throws Exception {
        String testPayload = createVectorDbTestingPayload(false);
        List<String> payloads = Arrays.asList(testPayload);

        // First call fails due to token expiry, second succeeds
        PowerMockito.when(restHighLevelClient.indices().getAlias(any(), any()))
                .thenThrow(new OpenSearchStatusException(
                        "Unable to parse response body",
                        RestStatus.fromCode(403),
                        new Exception("The security token included in the request is expired")))
                .thenReturn(mock(GetAliasesResponse.class));

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        // Act
        Single<org.opensearch.action.bulk.BulkResponse> result =
                elasticsearchClient.indexForICS(
                        ESIndexTypeEnum.VECTOR,
                        payloads,
                        DocWriteRequest.OpType.INDEX,
                        ESApiVersionEnum.V1
                );

        org.opensearch.action.bulk.BulkResponse response = result.blockingGet();

        // Assert response
        assertNotNull(response);
        assertEquals(org.opensearch.core.rest.RestStatus.OK, response.status());

        verify(factory, times(2)).getElasticsearchClient(anyBoolean());
        verify(factory, times(1)).getElasticsearchClient(false);
        verify(factory, times(1)).getElasticsearchClient(true);
    }

    /**
     * Tests indexing with non-embedded vector data.
     * Verifies that non-vector fields are preserved correctly
     * and the payload structure remains intact during indexing.
     */
    @Test
    public void testIndex_WithVectorNonEmbedded() throws Exception {
        // Arrange
        String testPayload = createVectorDbTestingPayload(false);
        List<String> payloads = Arrays.asList(testPayload);

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        // Act
        Single<org.elasticsearch.action.bulk.BulkResponse> result = elasticsearchClient.index(ESIndexTypeEnum.VECTOR, payloads, ESApiVersionEnum.V1);

        // Assert
        org.elasticsearch.action.bulk.BulkResponse response = result.blockingGet();
        assertNotNull(response);
        assertEquals(org.elasticsearch.rest.RestStatus.OK, response.status());

        BulkRequest capturedRequest = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) capturedRequest.requests().get(0);
        String sourceAsString = indexRequest.source().utf8ToString();

        ObjectMapper mapper = Json.IMPL.getMapper();
        JsonNode transformedPayload = mapper.readTree(sourceAsString);
        JsonNode dataSection = transformedPayload.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        JsonNode address = dataSection.get("tlqeESAddress");
        assertNotNull(address);
        JsonNode city = address.get("tlqeESCity");
        assertEquals("Boston", city.asText());
    }

    /**
     * Tests error handling when getEmbeddings returns an array containing a non-array element.
     * Verifies that a RuntimeException (wrapping BadRequestException) is thrown.
     */
    @Test(expected = RuntimeException.class)
    public void testIndex_WithVectorEmbedded_WithIncorrectValueType() throws IOException, BadRequestException {
        // Override default mock to return an invalid embedding
        PowerMockito.when(SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString()))
                .thenReturn(Single.just(buildInvalidMockEmbedding()));

        String testPayload = createVectorDbTestingPayload(false);
        List<String> payloads = Arrays.asList(testPayload);

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        // Act & Assert
        try {
            Single<org.elasticsearch.action.bulk.BulkResponse> result = elasticsearchClient.index(ESIndexTypeEnum.VECTOR, payloads, ESApiVersionEnum.V1);
            result.blockingGet();
            fail("Expected exception for incorrect vector value type");
        } catch (Exception e) {
            // Verify exception contains error about invalid vector data
            assertTrue(containsVectorError(e));
            throw e;
        }
    }

    /**
     * Tests indexing with nested (array-of-arrays) vector embedded data.
     * getEmbeddings is mocked to return a nested structure:
     *   [[[v1..v8],[v1..v8]], [[v1..v8]]]  (2 groups: first with 2 vectors, second with 1)
     * Verifies that transformNestedVectorArray produces the correct _vectors_array structure.
     */
    @Test
    public void testIndex_WithNestedVectorEmbedded() throws Exception {
        // Override default mock to return nested embedding: 2 groups (2 vectors, 1 vector)
        PowerMockito.when(SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString()))
                .thenReturn(Single.just(buildMockEmbedding(3, 8)));

        String testPayload = createVectorDbTestingPayload(true);

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        // Act
        Single<org.elasticsearch.action.bulk.BulkResponse> result =
                elasticsearchClient.index(
                        ESIndexTypeEnum.VECTOR,
                        Collections.singletonList(testPayload),
                        ESApiVersionEnum.V1
                );

        // Assert
        org.elasticsearch.action.bulk.BulkResponse response = result.blockingGet();
        assertEquals(org.elasticsearch.rest.RestStatus.OK, response.status());

        BulkRequest capturedRequest = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) capturedRequest.requests().get(0);

        ObjectMapper mapper = Json.IMPL.getMapper();
        JsonNode payload = mapper.readTree(indexRequest.source().utf8ToString());
        JsonNode dataSection = payload.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        assertNotNull("VDB Embedding field should be stay with raw value", dataSection.get("vectorEmbeddingTopLevelField"));

        JsonNode outerArray = dataSection.get("vectorEmbeddingTopLevelField_vectors_array");
        assertNotNull(outerArray);
        assertTrue(outerArray.isArray());
        assertEquals(3, outerArray.size());

        // First group: 2 vectors
        JsonNode firstGroup = outerArray.get(0).get("vectorEmbeddingTopLevelField_vectors");
        assertEquals(3, firstGroup.size());

        // Validate vector structure
        JsonNode vector =
                firstGroup.get(0).get("vectorEmbeddingTopLevelField_vector");
        assertTrue(vector.isArray());
        assertEquals(8, vector.size());
    }

    /**
     * Tests error handling for invalid nested vector structure.
     *
     * A non-array value inside a nested vector array should result in failure.
     */
    @Test(expected = RuntimeException.class)
    public void testIndex_WithNestedVectorEmbedded_InvalidStructure() throws Exception {
        // Override default mock to return an invalid nested embedding
        PowerMockito.when(SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString()))
                .thenReturn(Single.just(buildInvalidMockEmbedding()));

        String testPayload = createVectorDbTestingPayload(false);

        when(restHighLevelClient.bulk(any(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        try {
            elasticsearchClient.index(
                    ESIndexTypeEnum.VECTOR,
                    Collections.singletonList(testPayload),
                    ESApiVersionEnum.V1
            ).blockingGet();

            fail("Expected exception for invalid nested vector structure");
        } catch (Exception e) {
            assertTrue(containsVectorError(e));
            throw e;
        }
    }

    /**
     * Creates a test payload
     * The actual nested/flat structure is driven entirely by the getEmbeddings mock return value.
     *
     */
    private String createVectorDbTestingPayload(boolean isNested) {
        Map<String, Object> dataSection = new HashMap<>();

        Map<String, Object> marks1 = new HashMap<>();
        marks1.put("tlqeESScore", 85);
        marks1.put("tlqeESLesson", "Mathematics Basics");

        Map<String, Object> marks2 = new HashMap<>();
        marks2.put("tlqeESScore", 92);
        marks2.put("tlqeESLesson", "Advanced Algebra");

        List<Map<String, Object>> marksList = Arrays.asList(marks1, marks2);

        Map<String, Object> subject1 = new HashMap<>();
        subject1.put("tlqeESDifficulty", "Medium");
        subject1.put("tlqeESSubjectName", "Mathematics");
        subject1.put("tlqeESResult", "Pass");
        subject1.put("tlqeESMarks", marksList);

        Map<String, Object> subject2 = new HashMap<>();
        subject2.put("tlqeESDifficulty", "Hard");
        subject2.put("tlqeESSubjectName", "Physics");
        subject2.put("tlqeESResult", "Excellent");
        subject2.put("tlqeESMarks", marksList);

        List<Map<String, Object>> subjectsList = Arrays.asList(subject1, subject2);

        Map<String, Object> guardian1 = new HashMap<>();
        guardian1.put("guardianName", "John Doe");
        guardian1.put("guardianPhone", 1234567890);
        guardian1.put("guardianRelationship", "Father");

        Map<String, Object> guardian2 = new HashMap<>();
        guardian2.put("guardianName", "Jane Doe");
        guardian2.put("guardianPhone", 9876543210L);
        guardian2.put("guardianRelationship", "Mother");

        List<Map<String, Object>> guardiansList = Arrays.asList(guardian1, guardian2);

        Map<String, Object> address = new HashMap<>();
        address.put("tlqeESCity", "Boston");
        address.put("tlqeESCountry", "USA");
        address.put("tlqeESZipCode", 123456);

        dataSection.put("tlqeESSubject", subjectsList);
        dataSection.put("tlqeGuardianDetails", guardiansList);
        dataSection.put("tlqeESAddress", address);
        if (isNested) {
            dataSection.put("vectorEmbeddingTopLevelField", Arrays.asList("test1", "test2", "test3"));
        } else {
            dataSection.put("vectorEmbeddingTopLevelField", "test");
        }

        Map<String, Object> payload = new HashMap<>();
        payload.put("id", "nested-vector-" + System.currentTimeMillis());
        payload.put("schemaId", TEST_SCHEMA_ID);
        payload.put("schemaVersion", 1);
        payload.put("dataVersion", 1);
        payload.put("objectType", "tlqe-jswvtestapp:TlqeVectorDbTesting1");
        payload.put("contextualOwnerId", TEST_OWNER_ID);
        payload.put("appName", TEST_APP_NAME);
        payload.put("dataspace", TEST_DATASPACE);
        payload.put("createdByUserId", "test-user");
        payload.put("creationDateTime", System.currentTimeMillis());
        payload.put("lastUpdatedByUserId", "test-user");
        payload.put("lastUpdatedDateTime", System.currentTimeMillis());
        payload.put("currentBaseState", "ACTIVE");
        payload.put("currentSubState", "PROCESSING");
        payload.put("ownerId", TEST_OWNER_ID);
        payload.put("tlqe-jswvtestapp:TlqeVectorDbTesting1", dataSection);

        try {
            return Json.IMPL.getMapper().writeValueAsString(payload);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Helper method to check if an exception contains vector-related error information.
     * Traverses the exception chain to find BadRequestException or vector error messages.
     *
     * @param throwable the exception to check
     * @return true if the exception contains vector error information
     */
    private boolean containsVectorError(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof BadRequestException ||
                    (current.getMessage() != null && current.getMessage().contains("Invalid vector data"))) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * Tests indexing with VECTOR index type using a non-whitelisted application.
     * Verifies that access is denied and no request is sent to Elasticsearch.
     */
    @Test
    public void testIndex_VectorIndex_WithNonWhitelistedApp_ShouldFail() throws IOException {
        // Arrange
        // Override app name to a non-whitelisted one
        EventHeaders localHeaders = mock(EventHeaders.class);
        when(localHeaders.ownerId()).thenReturn(TEST_OWNER_ID);
        when(localHeaders.appName()).thenReturn("unauthorized-app");
        when(localHeaders.dataSpace()).thenReturn(TEST_DATASPACE);
        when(localHeaders.processNetworkId()).thenReturn("test-process-network-id");

        ElasticsearchClientRxImpl localClient =
                new ElasticsearchClientRxImpl(
                        contextLogger,
                        DnpHeaderDataAdapter.from(localHeaders),
                        new ClientSchemaManager(SchemaType.ELASTICSEARCH),
                        new ClientSchemaManager(SchemaType.VECTOR),
                        wvAccessControls,
                        restHighLevelClient,
                        worldviewMetricRegistry,
                        redisClient,
                        dnpContextRx,
                        factory
                );

        String testPayload = createVectorDbTestingPayload(false);
        List<String> payloads = Collections.singletonList(testPayload);

        // Act + Assert
        try {
            localClient.index(ESIndexTypeEnum.VECTOR, payloads, ESApiVersionEnum.V1).blockingGet();
            fail("Expected AccessDeniedException");
        } catch (Exception e) {
            Throwable root = unwrap(e);
            assertTrue(root instanceof com.tracelink.dnp.api.exceptions.AccessDeniedException);
            assertTrue(root.getMessage().contains("not authorized to access VECTOR index type"));
        }

        // ES should never be called
        verify(restHighLevelClient, never())
                .bulk(any(BulkRequest.class), any(RequestOptions.class));
    }

    private Throwable unwrap(Throwable t) {
        Throwable current = t;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    /**
     * Verifies that when no vectorQuery is provided, the method falls back to normal DSL
     * and applies ACL, inner, typeAhead, and dateRange queries in the must clause.
     */
    @Test
    public void testHybridVectorQuery_NormalMode_NoVectorQuery() throws Exception {

        QueryObject mockQ = mock(QueryObject.class);
        when(mockQ.getVectorQuery()).thenReturn(null);

        QueryBuilder acl = QueryBuilders.termQuery("acl", "X");
        QueryBuilder inner = QueryBuilders.termQuery("inner", "Y");
        QueryBuilder typeAhead = QueryBuilders.matchQuery("name", "abc");
        RangeQueryBuilder dateRange = QueryBuilders.rangeQuery("ts");

        QueryBuilder result = elasticsearchClient.buildHybridVectorQuery(
                acl, inner, typeAhead, dateRange,
                ESIndexTypeEnum.WRITE_ONCE, 50L, mockQ, Map.of()
        );

        assertTrue(result instanceof BoolQueryBuilder);
        BoolQueryBuilder bool = (BoolQueryBuilder) result;

        assertTrue(bool.must().contains(acl));
        assertTrue(bool.must().contains(inner));
        assertTrue(bool.must().contains(typeAhead));
        assertTrue(bool.must().contains(dateRange));
    }

    /**
     * Verifies that a single-chunk vector query produces a KNN nested query and that
     * ACL and inner queries are placed in the filter clause.
     */
    @Test
    public void testHybridVectorQuery_VectorMode_SingleChunk() throws Exception {

        QueryObject mockQ = mock(QueryObject.class);
        when(mockQ.getVectorQuery()).thenReturn("owningModule:schemaName.embedding:[[0.4,0.5,0.6]]");
        when(mockQ.getResultSize()).thenReturn(5);
        when(mockQ.getSchemaId()).thenReturn("owningModule:schemaName");

        QueryBuilder acl = QueryBuilders.termQuery("acl", "X");
        QueryBuilder inner = QueryBuilders.termQuery("inner", "Y");
        QueryBuilder typeAhead = QueryBuilders.matchQuery("name", "abc");
        RangeQueryBuilder dateRange = QueryBuilders.rangeQuery("ts");

        QueryBuilder result = elasticsearchClient.buildHybridVectorQuery(
                acl, inner, typeAhead, dateRange,
                ESIndexTypeEnum.MUTABLE, 0L, mockQ, Map.of("owningModule:schemaName", ResourceUtils.loadResource("/elasticsearch/vdbMappings/vectorWithArrayFieldType.mapping.json"))
        );

        BoolQueryBuilder bool = (BoolQueryBuilder) result;

        // ACL + inner MUST be in filter
        assertTrue(bool.filter().contains(acl));
        assertTrue(bool.filter().contains(inner));

        // KNN must be the only MUST clause, but wrapped inside NestedQueryBuilder
        assertEquals(1, bool.must().size());
        assertTrue(bool.must().get(0) instanceof NestedQueryBuilder);

        NestedQueryBuilder nested = (NestedQueryBuilder) bool.must().get(0);

        // Assert nested path
        assertEquals(
                "owningModule:schemaName.embedding_vectors",
                nested.path()
        );

        QueryBuilder innerKnn = nested.query();
        assertTrue(innerKnn instanceof WrapperQueryBuilder);

        WrapperQueryBuilder wrapper = (WrapperQueryBuilder) innerKnn;
        String wrapperJson = wrapper.toString();

        // Decode Base64 inside wrapper
        String decodedJson = decodeWrapperQuery(wrapperJson);

        // Assert vector field name
        assertTrue(
                decodedJson.contains(
                        "\"owningModule:schemaName.embedding_vectors.embedding_vector\""
                )
        );

        // Existing assertions
        assertTrue(decodedJson.contains("\"vector\":[0.4,0.5,0.6]"));
        assertTrue(decodedJson.contains("\"k\":5"));
    }

    /**
     * Verifies that a single-chunk vector query for array field produces a KNN nested query and that
     * ACL and inner queries are placed in the filter clause.
     */
    @Test
    public void testHybridVectorQuery_ArrayField_SingleChunk() throws Exception {

        QueryObject mockQ = mock(QueryObject.class);
        when(mockQ.getVectorQuery()).thenReturn("owningModule:schemaName.embeddingArray:[[0.4,0.5,0.6]]");
        when(mockQ.getResultSize()).thenReturn(5);
        when(mockQ.getSchemaId()).thenReturn("owningModule:schemaName");

        QueryBuilder acl = QueryBuilders.termQuery("acl", "X");
        QueryBuilder inner = QueryBuilders.termQuery("inner", "Y");
        QueryBuilder typeAhead = QueryBuilders.matchQuery("name", "abc");
        RangeQueryBuilder dateRange = QueryBuilders.rangeQuery("ts");

        QueryBuilder result = elasticsearchClient.buildHybridVectorQuery(
                acl, inner, typeAhead, dateRange,
                ESIndexTypeEnum.MUTABLE, 0L, mockQ, Map.of("owningModule:schemaName", ResourceUtils.loadResource("/elasticsearch/vdbMappings/vectorWithArrayFieldType.mapping.json"))
        );

        BoolQueryBuilder bool = (BoolQueryBuilder) result;

        // ACL + inner MUST be in filter
        assertTrue(bool.filter().contains(acl));
        assertTrue(bool.filter().contains(inner));

        // KNN must be the only MUST clause, but wrapped inside NestedQueryBuilder
        assertEquals(1, bool.must().size());
        assertTrue(bool.must().get(0) instanceof NestedQueryBuilder);

        NestedQueryBuilder nested = (NestedQueryBuilder) bool.must().get(0);

        // Assert nested path
        assertEquals(
                "owningModule:schemaName.embeddingArray_vectors_array.embeddingArray_vectors",
                nested.path()
        );

        QueryBuilder innerKnn = nested.query();
        assertTrue(innerKnn instanceof WrapperQueryBuilder);

        WrapperQueryBuilder wrapper = (WrapperQueryBuilder) innerKnn;
        String wrapperJson = wrapper.toString();

        // Decode Base64 inside wrapper
        String decodedJson = decodeWrapperQuery(wrapperJson);

        // Assert vector field name
        assertTrue(
                decodedJson.contains(
                        "\"owningModule:schemaName.embeddingArray_vectors_array.embeddingArray_vectors.embeddingArray_vector\""
                )
        );

        // Existing assertions
        assertTrue(decodedJson.contains("\"vector\":[0.4,0.5,0.6]"));
        assertTrue(decodedJson.contains("\"k\":5"));
    }

    /**
     * Verifies that multi-chunk vector queries are mean-pooled into a single vector
     * and correctly encoded inside the KNN wrapper query.
     */
    @Test
    public void testHybridVectorQuery_VectorMode_MultiChunk_MeanPooling() throws Exception {

        QueryObject mockQ = mock(QueryObject.class);
        when(mockQ.getVectorQuery())
                .thenReturn("owningModule:schemaName.embedding:[[0.1,0.2,0.3],[0.4,0.5,0.6]]");
        when(mockQ.getResultSize()).thenReturn(5);
        when(mockQ.getSchemaId()).thenReturn("owningModule:schemaName");

        QueryBuilder acl = QueryBuilders.termQuery("acl", "A");
        QueryBuilder inner = QueryBuilders.termQuery("inner", "B");
        QueryBuilder typeAhead = QueryBuilders.matchQuery("name","abc");
        RangeQueryBuilder dateRange = QueryBuilders.rangeQuery("ts");

        QueryBuilder result = elasticsearchClient.buildHybridVectorQuery(
                acl, inner, typeAhead, dateRange,
                ESIndexTypeEnum.VECTOR, 0L, mockQ, Map.of("owningModule:schemaName", ResourceUtils.loadResource("/elasticsearch/vdbMappings/vectorWithArrayFieldType.mapping.json"))
        );

        BoolQueryBuilder bool = (BoolQueryBuilder) result;

        assertEquals(1, bool.must().size());
        assertTrue(bool.must().get(0) instanceof NestedQueryBuilder);

        NestedQueryBuilder nested = (NestedQueryBuilder) bool.must().get(0);
        QueryBuilder innerKnn = nested.query();
        assertTrue(innerKnn instanceof WrapperQueryBuilder);

        WrapperQueryBuilder wrapper = (WrapperQueryBuilder) innerKnn;

        String wrapperJson = wrapper.toString();

        // Decode Base64 inside wrapper query
        String decodedJson = decodeWrapperQuery(wrapperJson);

        // Parse JSON
        ObjectMapper mapper = new ObjectMapper();
        JsonNode root = mapper.readTree(decodedJson);

        JsonNode vectorNode = root
                .get("knn")
                .get("owningModule:schemaName.embedding_vectors.embedding_vector")
                .get("vector");

        assertEquals(3, vectorNode.size());
        assertEquals(0.25f, vectorNode.get(0).floatValue(), 0.0001f);
        assertEquals(0.35f, vectorNode.get(1).floatValue(), 0.0001f);
        assertEquals(0.45f, vectorNode.get(2).floatValue(), 0.0001f);

        JsonNode kNode = root.get("knn")
                .get("owningModule:schemaName.embedding_vectors.embedding_vector")
                .get("k");

        assertEquals(5, kNode.intValue());
    }

    /**
     * Verifies that an invalid vectorQuery format (missing colon) results in BadRequestException.
     */
    @Test(expected = BadRequestException.class)
    public void testHybridVectorQuery_InvalidFormat_NoColon() throws Exception {

        QueryObject mockQ = mock(QueryObject.class);
        when(mockQ.getVectorQuery()).thenReturn("badvector");

        elasticsearchClient.buildHybridVectorQuery(
                QueryBuilders.matchAllQuery(),
                QueryBuilders.matchAllQuery(),
                QueryBuilders.boolQuery().mustNot(QueryBuilders.matchAllQuery()),
                QueryBuilders.rangeQuery("ts"),
                ESIndexTypeEnum.VECTOR, 0L, mockQ, Map.of()
        );
    }

    /**
     * Extracts and Base64-decodes the underlying KNN JSON from a wrapper query string.
     */
    private String decodeWrapperQuery(String wrapperJson) throws Exception {
        // Extract the Base64 substring
        int start = wrapperJson.indexOf("\"query\" : \"") + 11;
        int end = wrapperJson.indexOf("\"", start);
        String base64 = wrapperJson.substring(start, end);

        // Decode Base64 → string
        byte[] decoded = Base64.getDecoder().decode(base64);
        return new String(decoded, StandardCharsets.UTF_8);
    }

    /**
     * Builds a flat ArrayNode of N vectors, each with the given dimension.
     * Structure: [[v0_0..v0_d], [v1_0..v1_d], ...]
     * This is what transformFlatVectorArray expects.
     */
    private ArrayNode buildMockEmbedding(int numVectors, int dimension) {
        ObjectMapper mapper = Json.IMPL.getMapper();
        ArrayNode embedding = mapper.createArrayNode();
        for (int i = 0; i < numVectors; i++) {
            ArrayNode vector = mapper.createArrayNode();
            for (int j = 0; j < dimension; j++) {
                vector.add(0.1 * (j + 1));
            }
            embedding.add(vector);
        }
        return embedding;
    }

    /**
     * Builds an invalid flat ArrayNode where one element is a non-array (string).
     * This triggers BadRequestException in transformFlatVectorArray.
     */
    private ArrayNode buildInvalidMockEmbedding() {
        ObjectMapper mapper = Json.IMPL.getMapper();
        ArrayNode embedding = mapper.createArrayNode();
        ArrayNode validVector = mapper.createArrayNode();
        for (int j = 0; j < 8; j++) validVector.add(0.1 * (j + 1));
        embedding.add(validVector);
        embedding.add("invalid-string-value"); // triggers BadRequestException
        ArrayNode validVector2 = mapper.createArrayNode();
        for (int j = 0; j < 8; j++) validVector2.add(0.1 * (j + 1));
        embedding.add(validVector2);
        return embedding;
    }

    /**
     * Verifies that when the vector embedding field is null (non-array case),
     * no embedding call is made and no vector fields are generated.
     * Non-array: null value
     */
    @Test
    public void testIndex_VectorEmbedding_NonArray_NullValue_ShouldSkipEmbedding() throws Exception {
        String testPayload = createPayloadWithVectorEmbeddingField(null);

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        elasticsearchClient.index(ESIndexTypeEnum.VECTOR, List.of(testPayload), ESApiVersionEnum.V1).blockingGet();

        // No embedding call expected at all for this minimal payload
        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, never());
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString());

        BulkRequest captured = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) captured.requests().get(0);

        JsonNode transformed = Json.IMPL.getMapper().readTree(indexRequest.source().utf8ToString());
        JsonNode dataSection = transformed.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        // OS request is always treated as update in ROT processing flow where null field is getting striped off.
        assertFalse(dataSection.has("vectorEmbeddingTopLevelField"));

        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors"));
        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors_array"));
    }

    /**
     * Verifies that when the vector embedding field is an empty string (non-array case),
     * embedding generation is skipped and no vector fields are created.
     * Non-array: empty string
     */
    @Test
    public void testIndex_VectorEmbedding_NonArray_EmptyString_ShouldSkipEmbedding() throws Exception {
        String testPayload = createPayloadWithVectorEmbeddingField("");

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        elasticsearchClient.index(ESIndexTypeEnum.VECTOR, List.of(testPayload), ESApiVersionEnum.V1).blockingGet();

        // Must not call embeddings for empty string
        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, never());
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), eq(""));

        BulkRequest captured = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) captured.requests().get(0);

        JsonNode transformed = Json.IMPL.getMapper().readTree(indexRequest.source().utf8ToString());
        JsonNode dataSection = transformed.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        assertEquals("", dataSection.get("vectorEmbeddingTopLevelField").asText());
        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors"));
        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors_array"));
    }

    /**
     * Verifies that when the vector embedding field contains only whitespace (non-array case),
     * embedding generation is skipped and no vector fields are created.
     * Non-array: blank string
     */
    @Test
    public void testIndex_VectorEmbedding_NonArray_BlankString_ShouldSkipEmbedding() throws Exception {
        String testPayload = createPayloadWithVectorEmbeddingField("   ");

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        elasticsearchClient.index(ESIndexTypeEnum.VECTOR, List.of(testPayload), ESApiVersionEnum.V1).blockingGet();

        // Must not call embeddings for blank string
        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, never());
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), eq("   "));

        BulkRequest captured = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) captured.requests().get(0);

        JsonNode transformed = Json.IMPL.getMapper().readTree(indexRequest.source().utf8ToString());
        JsonNode dataSection = transformed.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        assertEquals("   ", dataSection.get("vectorEmbeddingTopLevelField").asText());
        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors"));
        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors_array"));
    }

    /**
     * Verifies that when the vector embedding field is an empty array (array case),
     * no embedding calls are made and no vector fields are generated.
     * Array: empty array []
     */
    @Test
    public void testIndex_VectorEmbedding_Array_EmptyArray_ShouldSkipEmbedding() throws Exception {
        String testPayload = createPayloadWithVectorEmbeddingField(Collections.emptyList());

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        elasticsearchClient.index(ESIndexTypeEnum.VECTOR, List.of(testPayload), ESApiVersionEnum.V1).blockingGet();

        // Empty array => no embedding calls
        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, never());
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), anyString());

        BulkRequest captured = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) captured.requests().get(0);

        JsonNode transformed = Json.IMPL.getMapper().readTree(indexRequest.source().utf8ToString());
        JsonNode dataSection = transformed.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        // Actual logic in strip off field based on index fields in mapping -
        // remove json array parent if all its children are empty
        assertFalse(dataSection.has("vectorEmbeddingTopLevelField"));

        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors"));
        assertNull(dataSection.get("vectorEmbeddingTopLevelField_vectors_array"));
    }

    /**
     * Verifies that null and blank elements inside an array are skipped,
     * and embeddings are generated only for valid non-blank values.
     * Array: [null, "", " ", "test"] → call embeddings only for "test"
     */
    @Test
    public void testIndex_VectorEmbedding_Array_WithNullAndEmptyElements_ShouldSkipThoseEmbeddingCalls() throws Exception {
        List<Object> arr = Arrays.asList(null, "", "  ", "test");
        String testPayload = createPayloadWithVectorEmbeddingField(arr);

        ArgumentCaptor<BulkRequest> bulkRequestCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        when(restHighLevelClient.bulk(bulkRequestCaptor.capture(), eq(RequestOptions.DEFAULT)))
                .thenReturn(mockBulkResponse);

        elasticsearchClient.index(ESIndexTypeEnum.VECTOR, List.of(testPayload), ESApiVersionEnum.V1).blockingGet();

        // Must not call for empty/blank
        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, never());
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), eq(""));

        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, never());
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), eq("  "));

        // Must call once for "test"
        PowerMockito.verifyStatic(SemanticSearchToOpenSearchQueryConverter.class, times(1));
        SemanticSearchToOpenSearchQueryConverter.getEmbeddings(any(DnpContextRx.class), eq("test"));

        BulkRequest captured = bulkRequestCaptor.getValue();
        IndexRequest indexRequest = (IndexRequest) captured.requests().get(0);

        JsonNode transformed = Json.IMPL.getMapper().readTree(indexRequest.source().utf8ToString());
        JsonNode dataSection = transformed.get("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        assertTrue(dataSection.has("vectorEmbeddingTopLevelField"));

        // Ensure vectors created only if at least one valid embedding call happened.
        JsonNode outer = dataSection.get("vectorEmbeddingTopLevelField_vectors_array");
        // Depending on your transformer, you may create vectors_array or vectors; assert what your path expects.
        assertNotNull(outer);
        assertTrue(outer.isArray());
        assertEquals(1, outer.size());
    }

    /**
     * Test payload creation
     * @param vectorFieldValue: Value for vector embedding field
     * @return return the test payload with supplied vector embedding field value
     */
    private String createPayloadWithVectorEmbeddingField(Object vectorFieldValue) {
        Map<String, Object> dataSection = new HashMap<>();
        dataSection.put("vectorEmbeddingTopLevelField", vectorFieldValue);

        Map<String, Object> payload = new HashMap<>();
        payload.put("id", "vector-blank-" + System.currentTimeMillis());
        payload.put("schemaId", TEST_SCHEMA_ID);
        payload.put("schemaVersion", 1);
        payload.put("dataVersion", 1);
        payload.put("objectType", "tlqe-jswvtestapp:TlqeVectorDbTesting1");
        payload.put("contextualOwnerId", TEST_OWNER_ID);
        payload.put("appName", TEST_APP_NAME);
        payload.put("dataspace", TEST_DATASPACE);
        payload.put("createdByUserId", "test-user");
        payload.put("creationDateTime", System.currentTimeMillis());
        payload.put("lastUpdatedByUserId", "test-user");
        payload.put("lastUpdatedDateTime", System.currentTimeMillis());
        payload.put("currentBaseState", "ACTIVE");
        payload.put("currentSubState", "PROCESSING");
        payload.put("ownerId", TEST_OWNER_ID);
        payload.put("tlqe-jswvtestapp:TlqeVectorDbTesting1", dataSection);

        try {
            return Json.IMPL.getMapper().writeValueAsString(payload);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Unit test for the scenario where we have valid rerankQuery and retrievalK is also greater than 1 and here we are calling the rerank model and returning result based on rerank model response
     * @throws IOException
     */
    @Test
    public void testCallRerankValidScenario() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:hello:hello", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        TestObserver<SearchResponse> observer = elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test();
        TestObserver<SearchResponse> secondObserver = elasticsearchClient.callRerank(dnpContextRx, queryObject,
                        searchResponse)
                .test();

        observer.assertValue(testResponse -> testResponse.getHits().getHits().length == rerank.getRerankK());
        secondObserver.assertValue(testResponse -> testResponse.getHits().getHits().length == rerank.getRerankK());
        PowerMockito.verifyStatic(RerankingUtils.class, times(2));
        RerankingUtils.getRerankResult(any(), eq(rerank.getQuery()), eq(rerank.getRerankK()), any());
    }

    /**
     * Unit test for the scenario where the rerank query contains a nested field value with colons,
     * and reranking is invoked successfully for repeated calls.
     *
     * @throws IOException if the mocked search response cannot be loaded
     */
    @Test
    public void testCallRerankValidScenarioColonInValue() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:hello:", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        TestObserver<SearchResponse> observer = elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test();

        observer.assertValue(testResponse -> testResponse.getHits().getHits().length == rerank.getRerankK());
        PowerMockito.verifyStatic(RerankingUtils.class, times(1));
        RerankingUtils.getRerankResult(any(), eq(rerank.getQuery()), eq(rerank.getRerankK()), any());
    }

    /**
     * Unit test for the scenario where the rerank query targets a top-level field,
     * and the rerank model response is used to trim the search results.
     *
     * @throws IOException if the mocked search response cannot be loaded
     */
    @Test
    public void testCallRerankValidScenarioTopLevelField() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("schemaId#:TlqeVectorDbTesting1", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        TestObserver<SearchResponse> observer = elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test();

        observer.assertValue(testResponse -> testResponse.getHits().getHits().length == rerank.getRerankK());
    }

    /**
     * Unit test for the scenario where the rerank query targets a top-level field whose value contains colons,
     * and reranking still succeeds with the parsed query.
     *
     * @throws IOException if the mocked search response cannot be loaded
     */
    @Test
    public void testCallRerankValidScenarioTopLevelFieldWithColonInValue() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("schemaId#:TlqeVectorDbTesting1:value2", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        TestObserver<SearchResponse> observer = elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test();

        observer.assertValue(testResponse -> testResponse.getHits().getHits().length == rerank.getRerankK());
    }

    /**
     * Unit test for the scenario where rerankQuery is empty and here we are not calling the rerank model and returning the primary semantic search response
     * @throws IOException
     */
    @Test
    public void testCallRerankWithRerankQueryEmpty() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test().awaitCount(1)
                .assertNoErrors();

        verify(contextLogger).debug("Not calling rerank api returning original response for rerank query: {}",
                queryObject.getRerank().getQuery());
    }

    /**
     * Unit test for the scenario where retrievalK is 1 and here we are not calling the rerank model and returning the primary semantic search response
     * @throws IOException
     */
    @Test
    public void testCallRerankWhenRetrievalKisOne() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:", 1);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 1);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(1);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test().awaitCount(1)
                .assertNoErrors();

        verify(contextLogger).debug("Not calling rerank api returning original response for rerank query: {}",
                queryObject.getRerank().getQuery());
    }

    /**
     * Unit test for the scenario where documents derieved from searchResponse is an empty list we are not calling the rerank model and returning the primary semantic search response
     * @throws IOException
     */
    @Test
    public void testCallRerankWhenDocumentsAreEmpty() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/EmptyResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:sheetal", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test().awaitCount(1)
                .assertNoErrors();

        verify(contextLogger).debug("Not calling rerank api returning original response as the document array is empty for rerank query: {}",
                queryObject.getRerank().getQuery());
    }

    /**
     * Unit test for the scenario where rerank model returning error and we are propogating the same
     * @throws IOException
     */
    @Test
    public void testCallRerankWhenRerankUtilsReturnsError() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponse.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:sheetal", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.error(new Throwable("ERROR")));


        elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test().awaitCount(1)
                .assertErrorMessage("ERROR");
    }

    /**
     * Unit test for the scenario where we have valid rerankQuery and retirevalK but the documents have empty string values - ['','',''] here we are not calling the rerank model and returning the primary semantic search response
     * @throws IOException
     */
    @Test
    public void testCallRerankWhenAllDocumentsAreEmpty() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponseFieldEmpty.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:sheetal", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test().awaitCount(1)
                .assertNoErrors();

        verify(contextLogger).debug("Not calling rerank api returning original response as the document array is empty for rerank query: {}",
                queryObject.getRerank().getQuery());
    }

    /**
     * Unit test for the scenario where we have valid rerankQuery and retrievalK and few documents we fetch from the searchResposne has empty string list - ['someValue','','',''] and here we are calling the rerank model and returning result based on rerank model response
     * @throws IOException
     */
    @Test
    public void testCallRerankWhenFewDocumentsAreEmpty() throws IOException {
        String esResponse = ResourceUtils.loadResource("/elasticsearch/data/semanticSearchResponseFewDosEmpty.data.json");
        org.elasticsearch.action.search.SearchResponse searchResponse = org.elasticsearch.action.search.SearchResponse.fromXContent(
                org.elasticsearch.xcontent.json.JsonXContent.jsonXContent.createParser(null, null, new ByteArrayInputStream(esResponse.getBytes()))
        );

        SemanticSearchQuery.Rerank rerank = new SemanticSearchQuery.Rerank("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName#:sheetal", 3);
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval("tlqe-jswvtestapp:TlqeVectorDbTesting1.tlqeGuardianDetails.guardianName:hello:hello", "", 5);


        QueryObject.Builder builder = QueryObject.builder("tlqe-jswvtestapp:TlqeVectorDbTesting1");

        builder.withRerank(rerank);
        builder.withVectorQuery(retrieval.getVectorQuery());

        builder.withResultSize(10);

        QueryObject queryObject = builder.build();

        JsonNode jsonNode = Json.IMPL.getMapper().readTree(
                "{\"results\":[{\"index\":0,\"relevance_score\":0.643173},{\"index\":2,\"relevance_score\":0.037078608},{\"index\":4,\"relevance_score\":0.029762978}]}"
        );
        PowerMockito.mockStatic(RerankingUtils.class);
        PowerMockito.when(RerankingUtils.getRerankResult(any(), anyString(), anyInt(), any())).thenReturn(Single.just(jsonNode));


        TestObserver<SearchResponse> observer = elasticsearchClient.callRerank(dnpContextRx, queryObject, searchResponse)
                .test().awaitCount(1)
                .assertNoErrors();

        observer.assertValue(testResponse -> testResponse.getHits().getHits().length == rerank.getRerankK());

    }

}
