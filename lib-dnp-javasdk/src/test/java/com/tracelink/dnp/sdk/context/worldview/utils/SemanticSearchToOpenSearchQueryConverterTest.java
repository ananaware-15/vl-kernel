package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.tracelink.bedrock.utils.EmbeddingUtils;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.SemanticSearchQuery;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.ode.utils.RedisManager;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.*;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;

@RunWith(PowerMockRunner.class)
@PrepareForTest({RedisManager.class, EmbeddingUtils.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SemanticSearchToOpenSearchQueryConverterTest {

    @Mock
    private TLRedisClient mockRedisClient;

    @Mock
    private DnpContextRx dnpContextRx;

    @Mock
    private ConfigurationClient mockConfiguration;

    @Mock
    private ContextLogger contextLogger;

    private TLCustomizationCache tlCustomizationCache;
    private ClientSchemaManager vdbClientSchemaManager;

    private static final String SOLUTION_ID = "fe9e4c72-6a8e-4925-89d7-17ac266f26ab";
    private static final String SCHEMA_ID = "demo-motd:testPersisterEngine20";
    private static final String SUBTYPE = "";

    /**
     * Sets up the test environment before each test execution.
     *
     * @throws Exception if any initialization error occurs during the setup process.
     */
    @Before
    public void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);

        // Mock the configuration chain
        when(dnpContextRx.configuration()).thenReturn(mockConfiguration);
        when(mockConfiguration.getValue(anyString(), anyString(), any()))
                .thenReturn("us-east-1");

        PowerMockito.mockStatic(EmbeddingUtils.class);
        ArrayNode mockEmbeddings = new ArrayNode(com.fasterxml.jackson.databind.node.JsonNodeFactory.instance);
        mockEmbeddings.add(1.0);
        mockEmbeddings.add(2.0);
        mockEmbeddings.add(3.0);
        PowerMockito.when(EmbeddingUtils.getEmbeddings(any(), anyString(), any(), anyString(), anyString()))
                .thenReturn(Single.just(mockEmbeddings));

        PowerMockito.mockStatic(EmbeddingUtils.class);
        PowerMockito.when(EmbeddingUtils.getEmbeddings(any(), anyString(), any(), anyString(), anyString()))
                .thenReturn(Single.just(mockEmbeddings));

        // Loads the Elasticsearch schema into the ClientSchemaManager to simulate application startup behavior
        vdbClientSchemaManager = new ClientSchemaManager(SchemaType.VECTOR);
        List<String> schemas = new ArrayList<>();
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/demo-motd:testPersisterEngine20:v1.json"));
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/demo-motd:testPersisterEngine20LongType:v1.json"));
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/tlqe-jswvtestapp:TlqeVectorDbTesting1Int:v1.json"));
        vdbClientSchemaManager.loadSchema(vdbClientSchemaManager.toRegistryInfoList(schemas).get());

        tlCustomizationCache = new TLCustomizationCache(null, vdbClientSchemaManager);

        // Mock the static method RedisManager.createRedisManager()
        PowerMockito.mockStatic(RedisManager.class);
        RedisManager mockRedisManager = Mockito.mock(RedisManager.class);
        PowerMockito.when(RedisManager.createRedisManager()).thenReturn(mockRedisManager);

        // Mocks the Redis interactions for Elasticsearch schema customization
        String jsonFilePath = "elasticsearch/customization/tlqe-jswvtestapp:tlqeOSSubtype:v6.json";
        String subTypeSchema = ResourceUtils.loadResource(jsonFilePath);
        Map<String, String> redisResult = new HashMap<>();

        redisResult.put(SCHEMA_ID +"::"+ SUBTYPE, "");
        when(mockRedisManager.bulkReadCustomizationTable(Mockito.any(Map.class), Mockito.any(), Mockito.any()))
                .thenReturn(Single.just(redisResult));

        redisResult = new HashMap<>();
        redisResult.put(SOLUTION_ID + "::" + SCHEMA_ID, subTypeSchema);
        when(mockRedisManager.bulkReadLegacyCustomizationTable(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Single.just(redisResult));

        redisResult = new HashMap<>();
        redisResult.put(SCHEMA_ID, "");
        when(mockRedisClient.rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID)))
                .thenReturn(Single.just(redisResult));

        redisResult = new HashMap<>();
        redisResult.put(SOLUTION_ID + ":" + SUBTYPE, "");
        when(mockRedisClient.rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE)))
                .thenReturn(Single.just(redisResult));
    }


        @Test
        public void testConvertToVectorQuery() {
            // Read json file and create JsonObject and then create Query object
            String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
            io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
            SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

            String expectedFinalQueryStringQuery = "(subType:\"\")";
            String expectedVectorQuery = "demo-motd\\:testPersisterEngine20.extractedTerms:[1.0,2.0,3.0]";

            // Call the method and test
            TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                    vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                    mockRedisClient, dnpContextRx, contextLogger).test();

            queryObjectObserver.assertComplete();
            queryObjectObserver.assertNoErrors();

            QueryObject queryObject = queryObjectObserver.values().get(0);

            // Asserts
            Assert.assertNotNull(queryObject);
            Assert.assertEquals(query.getSchemaId(), queryObject.getSchemaId());
            Assert.assertEquals(query.getRetrieval().getRetrievalK(), queryObject.getResultSize());
            Assert.assertEquals(expectedVectorQuery, queryObject.getVectorQuery());
            Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());

            // Verify that no interactions occurred with Redis since empty subType is in query filter
            verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
        }

    private static Single<SemanticSearchQuery> toVQuery(io.vertx.core.json.JsonObject query) {
        if (query == null || query.isEmpty()) {
            return Single.error(new BadRequestException("Query cannot be null or empty or undefined"));
        }
        return Single.fromCallable(() -> resolve(query));
    }


    public static SemanticSearchQuery resolve(io.vertx.core.json.JsonObject query) {
        SemanticSearchQuery.Retrieval retrieval = new SemanticSearchQuery.Retrieval();;
        SemanticSearchQuery.Rerank rerank = null;

        if (query.getJsonObject("retrieval") != null) {
            JsonObject retrievalJson = query.getJsonObject("retrieval");

            retrieval.setVectorQuery(retrievalJson.getString("vectorQuery"));

            if (retrievalJson.getString("filter") != null && !retrievalJson.getString("filter").isEmpty()) {
                retrieval.setFilter(retrievalJson.getString("filter"));
            }

            if (retrievalJson.getInteger("k") != null && retrievalJson.getInteger("k") != 0) {
                retrieval.setRetrievalK(retrievalJson.getInteger("k"));
            }

            if (query.getJsonObject("rerank") != null) {
                JsonObject rerankJson = query.getJsonObject("rerank");
                rerank = new SemanticSearchQuery.Rerank();
                rerank.setQuery(rerankJson.getString("query"));

                if (rerankJson.getInteger("k") != null && rerankJson.getInteger("k") != 0) {
                    rerank.setRerankK(rerankJson.getInteger("k"));
                }
            }

        } else {
            JsonObject ftsInfo = query.getJsonObject("ftsInfo");
            if (ftsInfo != null) {
                retrieval.setVectorQuery(ftsInfo.getString("vectorQuery"));

                if (ftsInfo.getString("value") != null && !ftsInfo.getString("value").isEmpty()) {
                    retrieval.setFilter(ftsInfo.getString("value"));
                }
            }

            if (query.getInteger("maximumResults") != null && query.getInteger("maximumResults") != 0) {
                retrieval.setRetrievalK(query.getInteger("maximumResults"));
            }
        }

        JsonArray fieldsArr = query.getJsonArray("includeFields");
        String[] fields = (fieldsArr != null)
                ? (String[]) fieldsArr.getList().stream().map(Object::toString).toArray(String[]::new)
                : new String[0];

        return SemanticSearchQuery.builder()
                .setSchemaId(query.getString("schemaId"))
                .setRetrieval(retrieval)
                .setRerank(rerank)
                .setIncludeFields(fields)
                .build();
    }

    @Test
    public void testConvertToQueryObject_Success() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        String expectedFinalQueryStringQuery = "(subType:\"\")";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);
        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(query.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getRetrieval().getRetrievalK(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertNotNull(queryObject.getVectorQuery());
    }

    /**
     * Verifies that translation fails when the schema id is null.
     */
    @Test
    public void testConvertToQueryObject_NullSchemaId() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set schema ID to null
        query.setSchemaId(null);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Schema ID cannot be null or empty.");
    }

    /**
     * Verifies that translation fails when the schema id is empty.
     */
    @Test
    public void testConvertToQueryObject_EmptySchemaId() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set schema ID to empty string
        query.setSchemaId("");

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Schema ID cannot be null or empty.");
    }

    /**
     * Verifies that translation succeeds when the retrieval filter is null.
     */
    @Test
    public void testConvertToQueryObject_NullQueryStringValue() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set query string value to null
        query.getRetrieval().setFilter(null);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(query.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getRetrieval().getRetrievalK(), queryObject.getResultSize());
        Assert.assertEquals(null, queryObject.getQueryStringQuery());
        Assert.assertNotNull(queryObject.getVectorQuery());
    }

    /**
     * Verifies that translation succeeds when the retrieval filter is empty.
     */
    @Test
    public void testConvertToQueryObject_EmptyQueryStringValue() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set query string value to empty string
        query.getRetrieval().setFilter("");

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(query.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getRetrieval().getRetrievalK(), queryObject.getResultSize());
        Assert.assertEquals(null, queryObject.getQueryStringQuery());
        Assert.assertNotNull(queryObject.getVectorQuery());
    }

    /**
     * Verifies that translation fails when the vector query is null.
     */
    @Test
    public void testConvertToQueryObject_NullVectorQuery() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set vector query to null
        query.getRetrieval().setVectorQuery(null);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: vectorQuery cannot be null or empty.");
    }

    /**
     * Verifies that translation fails when the vector query is empty.
     */
    @Test
    public void testConvertToQueryObject_EmptyVectorQuery() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set vector query to empty string
        query.getRetrieval().setVectorQuery("");

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: vectorQuery cannot be null or empty.");
    }

    /**
     * Verifies that embedding lookup failures are surfaced as internal-server errors.
     */
    @Test
    public void testConvertToQueryObject_EmbeddingUtilsFailure() throws BadRequestException {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Mock EmbeddingUtils to throw an exception
        PowerMockito.when(EmbeddingUtils.getEmbeddings(any(), anyString(), any(), anyString(), anyString()))
                .thenReturn(Single.error(new RuntimeException("Embedding service unavailable")));

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(InternalServerErrorException.class);
        queryObjectObserver.assertErrorMessage("Unexpected error during Semantic Search query translation: Embedding service unavailable");
    }

    /**
     * Verifies that the private embedding helper delegates to the embedding utility and returns
     * the expected embedding payload.
     */
    @Test
    public void testGetEmbeddings_Success() {
        try {
            // Use reflection to access the private method for testing
            java.lang.reflect.Method method = SemanticSearchToOpenSearchQueryConverter.class.getDeclaredMethod(
                    "getEmbeddings", DnpContextRx.class, String.class);
            method.setAccessible(true);

            Single<ArrayNode> result = (Single<ArrayNode>) method.invoke(null, dnpContextRx, "test query");

            TestObserver<ArrayNode> testObserver = result.test();
            testObserver.assertComplete();
            testObserver.assertNoErrors();

            ArrayNode embeddings = testObserver.values().get(0);
            Assert.assertNotNull(embeddings);
            Assert.assertEquals(3, embeddings.size());
            Assert.assertEquals(1.0, embeddings.get(0).asDouble(), 0.001);
            Assert.assertEquals(2.0, embeddings.get(1).asDouble(), 0.001);
            Assert.assertEquals(3.0, embeddings.get(2).asDouble(), 0.001);
        } catch (Exception e) {
            Assert.fail("Unexpected exception: " + e.getMessage());
        }
    }

    /**
     * Verifies that translation fails when retrieval K is zero.
     */
    @Test
    public void testConvertToQueryObject_RetrievalKZero() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRetrieval().setRetrievalK(0);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: RetrievalK must be greater than 0.");
    }

    /**
     * Verifies that translation fails when retrieval K is negative.
     */
    @Test
    public void testConvertToQueryObject_RetrievalKNegative() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRetrieval().setRetrievalK(-1);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: RetrievalK must be greater than 0.");
    }

    /**
     * Verifies that translation succeeds when retrieval K is a valid positive value.
     */
    @Test
    public void testConvertToQueryObject_RetrievalKValid() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRetrieval().setRetrievalK(10);


        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertEquals(query.getRetrieval().getRetrievalK(), queryObject.getResultSize());
    }

    /**
     * Verifies that translation fails when the query references an unsupported or missing index field.
     */
    @Test
    public void testConvertToQueryObject_IndexModeisInValid() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryIncorrectIndexMode.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Index field is not found. Index field name: index-transitionPostActionStatus");
    }

    /**
     * Verifies that stored-field indexes are rejected for vector-query translation.
     */
    @Test
    public void testConvertToVectorQueryStoredField() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryStoredField.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Error in QueryStringQuery: VECTORDB_STORED_FIELDS index type is not supported. Index-field: index-essf-transactionDetails-errorMessage");
    }

    /**
     * Verifies that translation succeeds when rerank configuration is absent.
     */
    @Test
    public void testConvertToQueryObject_NullRerank() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQuery.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set vector query to null
        query.setRerank(null);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertNoErrors();
        queryObjectObserver.assertComplete();
    }

    /**
     * Verifies that translation succeeds when rerank configuration exists but contains no usable values.
     */
    @Test
    public void testConvertToQueryObject_EmptyRerank() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Set vector query to null
        query.getRerank().setQuery(null);
        query.getRerank().setRerankK(0);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertNoErrors();
        queryObjectObserver.assertComplete();
    }

    /**
     * Verifies that translation fails when rerank K is greater than retrieval K.
     */
    @Test
    public void testConvertToQueryObject_RerankKGreaterThanRetrievalK() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRerank().setRerankK(100);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: RerankK must be less than or equal to retrieval K");
    }

    /**
     * Verifies that translation fails when rerank K is negative.
     */
    @Test
    public void testConvertToQueryObject_RerankKNegative() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRerank().setRerankK(-1);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: RerankK can't be negative");
    }

    /**
     * Verifies that translation fails when a rerank query is present but rerank K is missing or zero.
     */
    @Test
    public void testConvertToQueryObject_RerankKIsMissingForRerankQuery() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRerank().setRerankK(0);

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: RerankK is mandatory and must be a non-zero positive integer");
    }

    /**
     * Verifies that translation fails when the rerank query references an invalid index field.
     */
    @Test
    public void testConvertToQueryObject_IndexModeisInValidForRerankQuery() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRerank().setQuery("index-transitionPostActionStatus:\"sdagale@tracelink.com\"");

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Index field mentioned in rerank query is not found. Index field name: index-transitionPostActionStatus");
    }

    /**
     * Verifies that translation fails when the rerank query does not match the expected `index:value` format.
     */
    @Test
    public void testConvertToQueryObject_InvalidIndexFormatForRerankQuery() {
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/VectorQueryRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();
        query.getRerank().setQuery("index-transitionPostActionStatus");

        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Invalid rerank query format. Expected indexName:value");
    }

    /**
     * Verifies that rerank queries are rejected for fields of type `long`.
     */
    @Test
    public void testConvertToVectorQueryRerankQueryFieldTypeIsLong() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/RerankQueryLongField.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Rerank query not supported for type: long and fieldName: index-extractedTerms");
    }

    /**
     * Verifies that rerank queries are rejected for fields of type `integer`.
     */
    @Test
    public void testConvertToVectorQueryRerankQueryFieldTypeIsInteger() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/RerankQueryIntField.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Rerank query not supported for type: integer and fieldName: index-vectorsf-tlqeESAddress-tlqeESZipCode");
    }

    /**
     * Verifies that rerank queries are rejected for unsupported numeric top-level fields as well.
     */
    @Test
    public void testConvertToVectorQueryRerankQueryFieldTypeIsIntegerTopLevelField() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/RerankQueryTopLevelRerank.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        SemanticSearchQuery query = toVQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(query,
                vdbClientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient, dnpContextRx, contextLogger).test();

        queryObjectObserver.assertError(BadRequestException.class);
        queryObjectObserver.assertErrorMessage("Error during Semantic Search query translation: Rerank query not supported for type: long and fieldName: index-vectorkw-lastUpdatedDateTime");
    }

}
