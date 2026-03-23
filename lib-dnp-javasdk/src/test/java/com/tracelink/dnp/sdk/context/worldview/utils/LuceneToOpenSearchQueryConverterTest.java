package com.tracelink.dnp.sdk.context.worldview.utils;


import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.cache.Cache;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.ode.utils.RedisManager;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.core.json.Json;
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


import java.io.IOException;
import java.lang.reflect.Field;
import java.util.*;

import static org.mockito.Mockito.*;

/**
 * This is the unit test class for {@link LuceneToOpenSearchQueryConverter}
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({RedisManager.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class LuceneToOpenSearchQueryConverterTest {

    @Mock
    private TLRedisClient mockRedisClient;

    private TLCustomizationCache tlCustomizationCache;
    private ClientSchemaManager clientSchemaManager;

    private static final String SOLUTION_ID = "fe9e4c72-6a8e-4925-89d7-17ac266f26ab";
    private static final String SCHEMA_ID = "tlqe-jswvtestapp:tlqeOSSubtype";
    private static final String SUBTYPE = "ext_OpenSearchCustomization";

    /**
     * Sets up the test environment before each test execution.
     *
     * @throws Exception if any initialization error occurs during the setup process.
     */
    @Before
    public void setUp() throws Exception {
        Field cacheField = TLCustomizationCache.class.getDeclaredField("cache");
        cacheField.setAccessible(true);
        Cache<?, ?> cache = (Cache<?, ?>) cacheField.get(null);
        cache.invalidateAll();
        MockitoAnnotations.initMocks(this);

        // Loads the Elasticsearch schema into the ClientSchemaManager to simulate application startup behavior
        clientSchemaManager = new ClientSchemaManager(SchemaType.ELASTICSEARCH);
        List<String> schemas = new ArrayList<>();
        schemas.add(ResourceUtils.loadResource("/elasticsearch/schemas/tlqe-jswvtestapp:tlqeOSSubtype:v6.json"));
        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(schemas).get());

        tlCustomizationCache = new TLCustomizationCache(null, clientSchemaManager);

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

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the comparison operator is LUCENE_FACETED.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithComparisonOperatorAsLuceneFaceted() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithComparisonOperatorAsLuceneFaceted.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Only LUCENE_FTS type query is supported for OpenSearch! comparisonOperator: LUCENE_FACETED")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when a complex RFT field is
     * included in both the filter and sort criteria.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithComplexRFTInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithComplexRFTInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith\\:hi AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRollNumber:2 OR (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESAddress.tlqeESZipCode:55555 AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRegTime:1723283292000) OR tlqe-jswvtestapp\\:tlqeOSSubtype.documentDetails.documentTracelinkComplexRFTDataProperties.fileSize:121";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        System.out.println(queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that no interactions occurred with Redis since no subType is in query filter
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when no subType filter
     * is provided and the filter and sort criteria include base type fields.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithNoSubTypeFilter_WithBaseTypeFieldsInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithNoSubTypeFilter_WithBaseTypeFieldsInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRollNumber:2 OR (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESAddress.tlqeESZipCode:55555 AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRegTime:1723283292000) OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        System.out.println(queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that no interactions occurred with Redis since no subType is in query filter
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when no subType filter
     * is provided but the filter includes a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithNoSubTypeFilter_WithCustomFieldInFilter() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithNoSubTypeFilter_WithCustomFieldInFilter.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-ext_class")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when no subType filter
     * is provided but the sort criteria include a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithNoSubTypeFilter_WithCustomFieldInSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithNoSubTypeFilter_WithCustomFieldInSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-tlqeESAddress-ext_houseNumber")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when multiple subType filters
     * are present and the filter and sort criteria include base type fields.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithMoreThanOneSubTypeFilter_WithBaseTypeFieldsInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithMoreThanOneSubTypeFilter_WithBaseTypeFieldsInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "(subType:ext_OpenSearchCustomization OR subType:ext_WVTESTAPP_Nested_SubType_Gen2) AND (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRollNumber:2 OR (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESAddress.tlqeESZipCode:55555 AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRegTime:1723283292000) OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        System.out.println(queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());

        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that no interactions occurred with Redis since more than one subType in query filter
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when multiple subType filters
     * are present but the filter includes a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithMoreThanOneSubTypeFilter_WithCustomFieldInFilter() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithMoreThanOneSubTypeFilter_WithCustomFieldInFilter.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-ext_class")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when multiple subType filters
     * are present but the sort criteria include a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithMoreThanOneSubTypeFilter_WithCustomFieldInSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithMoreThanOneSubTypeFilter_WithCustomFieldInSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-tlqeESAddress-ext_houseNumber")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is empty
     * and both filter and sort criteria include base type fields.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSubTypeAsEmptyFilter_WithBaseTypeFieldsInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsEmptyFilter_WithBaseTypeFieldsInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "(subType:\"\" AND (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRollNumber:2 OR (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESAddress.tlqeESZipCode:55555 AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRegTime:1723283292000) OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        System.out.println(queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());

        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that no interactions occurred with Redis since empty subType is in query filter
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is empty or null,
     * and other filter criteria include complex patterns such as:
     * indexTlqeESLname:("Smith"), indexTlqeESLname:("Smith", "John"), indexTlqeESLevelNormal:*fi\:rst*
     *
     * Verifies that the final query string is correctly constructed and that no Redis calls are made
     * due to the absence of a non-empty subType filter.
     */
    @Test
    public void LuceneQuery_WithSubTypeAsEmptyOrNullFilter_WithComplexPattern() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsEmptyOrNullFilter_WithComplexPattern.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "(subType:\"\" OR subType:null) AND (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:(\"Martin\") OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:(\"Smith\",\"John\")) AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESLevel:*fi\\:rst*";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        System.out.println(queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());

        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that no interactions occurred with Redis since empty subType is in query filter
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is empty
     * and the filter includes a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSubTypeAsEmptyFilter_WithCustomFieldInFilter() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsEmptyFilter_WithCustomFieldInFilter.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-ext_class")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is empty
     * and the sort criteria include a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSubTypeAsEmptyFilter_WithCustomFieldInSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsEmptyFilter_WithCustomFieldInSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-tlqeESAddress-ext_houseNumber")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is null
     * and both filter and sort criteria include base type fields.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSubTypeAsNullFilter_WithBaseTypeFieldsInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsNullFilter_WithBaseTypeFieldsInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "(subType:null AND (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRollNumber:2 OR (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESAddress.tlqeESZipCode:55555 AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRegTime:1723283292000) OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        System.out.println(queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());

        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that no interactions occurred with Redis since null subType is in query filter
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is null
     * and the filter includes a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSubTypeAsNullFilter_WithCustomFieldInFilter() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsNullFilter_WithCustomFieldInFilter.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-ext_class")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the subType filter is null
     * and the sort criteria include a custom field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSubTypeAsNullFilter_WithCustomFieldInSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSubTypeAsNullFilter_WithCustomFieldInSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Index field is not found. Index field name: index-es-tlqeESAddress-ext_houseNumber")
        );

        // Verify that no interactions occurred with Redis since an error was expected
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when there is a single valid subType filter
     * and both base and custom fields are included in the filter and sort criteria.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSingleValidSubTypeFilter_WithBaseAndCustomFieldsInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSingleValidSubTypeFilter_WithBaseAndCustomFieldsInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "subType:ext_OpenSearchCustomization AND (tlqe-jswvtestapp\\:tlqeOSSubtype.ext_class:first OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(1)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when there is a single invalid subType filter
     * and both base and custom fields are included in the filter and sort criteria.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSingleInvalidSubTypeFilter_WithBaseAndCustomFieldsInFilterAndSort() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithSingleInvalidSubTypeFilter_WithBaseAndCustomFieldsInFilterAndSort.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable -> {
                    System.out.println(throwable.getMessage());
                    return throwable instanceof BadRequestException &&
                            throwable.getMessage().contains("There is no matching subType for value ext_OpenSearchCustomization_invalid");
                }
        );

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the paging information is null.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithPagingInfoAsNull() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithPagingInfoAsNull.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "subType:ext_OpenSearchCustomization AND (tlqe-jswvtestapp\\:tlqeOSSubtype.ext_class:first OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());
        Assert.assertNull(queryObject.getSearchAfter());

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(1)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the paging information is an empty.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithPagingInfoAsEmpty() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithPagingInfoAsEmpty.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "subType:ext_OpenSearchCustomization AND (tlqe-jswvtestapp\\:tlqeOSSubtype.ext_class:first OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());
        Assert.assertNull(queryObject.getSearchAfter());

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(1)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when the paging information contains valid values.
     *
     * @throws InternalServerErrorException if an unexpected error occurs during the test execution
     */
    @Test
    public void testConvertToOpenSearchQuery_WithPagingInfoAsValidValue() throws InternalServerErrorException {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithPagingInfoAsValidValue.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "subType:ext_OpenSearchCustomization AND (tlqe-jswvtestapp\\:tlqeOSSubtype.ext_class:first OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());
        Assert.assertEquals(convertJsonArrayToObjectArray(query.getPagingInfo()).length, queryObject.getSearchAfter().length);

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(1)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when valid Include Fields are passed.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithIncludeFieldsAsValidValue() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithIncludeFieldsAsValidValue.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "subType:ext_OpenSearchCustomization AND (tlqe-jswvtestapp\\:tlqeOSSubtype.ext_class:first OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(expectedterm.getFtsInfo().getSortFieldMap().size(),
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());
        Assert.assertNull(queryObject.getSearchAfter());
        Assert.assertEquals(query.getIncludeFields().length, queryObject.getIncludeFields().length);

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(1)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query when sorting information is null.
     *
     * @throws InternalServerErrorException if an error occurs during the conversion.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithSortAsNull() throws InternalServerErrorException {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery__WithSortAsNull.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "subType:ext_OpenSearchCustomization AND (tlqe-jswvtestapp\\:tlqeOSSubtype.ext_class:first OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(1,
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());
        // Assert to check default sort is added or not
        Assert.assertTrue(queryObject.getSortingQuery().contains("_score"));

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(1)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query with valid range for a field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithValidFieldRange() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithValidFieldRange.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        Term expectedterm = (Term) query.getPredicates().get(0).getClauses().get(0);
        String expectedFinalQueryStringQuery = "(subType:\"\" AND (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRollNumber:[2 TO 100] OR (tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESAddress.tlqeESZipCode:55555 AND tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESRegTime:1723283292000) OR tlqe-jswvtestapp\\:tlqeOSSubtype.tlqeESStudentName.tlqeESLname:Smith)";

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        queryObjectObserver.assertComplete();
        queryObjectObserver.assertNoErrors();

        QueryObject queryObject = queryObjectObserver.values().get(0);

        // Asserts
        Assert.assertNotNull(queryObject);
        Assert.assertEquals(expectedterm.getSchemaId(), queryObject.getSchemaId());
        Assert.assertEquals(query.getMaximumResults(), queryObject.getResultSize());
        Assert.assertEquals(expectedFinalQueryStringQuery, queryObject.getQueryStringQuery());
        Assert.assertEquals(1,
                JsonObject.fromJson(queryObject.getSortingQuery()).get().getJsonArray("sort").size());

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Tests the conversion of a Lucene query to an OpenSearch query with invalid range for a field.
     */
    @Test
    public void testConvertToOpenSearchQuery_WithInvalidFieldRange() {
        // Read json file and create JsonObject and then create Query object
        String baseSchemaLuceneQuery = ResourceUtils.loadResource("/elasticsearch/lucene_query/LuceneQuery_WithInvalidFieldRange.json");
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject(baseSchemaLuceneQuery);
        Query query = LuceneToOpenSearchQueryConverterTest.toQuery(jsonObject).blockingGet();

        // Call the method and test
        TestObserver<QueryObject> queryObjectObserver = LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(query,
                clientSchemaManager, tlCustomizationCache, SOLUTION_ID,
                mockRedisClient).test();

        // Assert that the error is thrown
        queryObjectObserver.assertError(throwable ->
                throwable instanceof BadRequestException &&
                        throwable.getMessage().contains("Error during Lucene to OpenSearch query translation: incomplete range query")
        );

        // Verify that interactions occurred with Redis since exact single sybType filter is in query
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SOLUTION_ID + ":" + SUBTYPE));
        verify(mockRedisClient, times(0)).rxGetMultiHashFieldValue("SMDM_GET_MODEL_OBJECT_TREE", List.of(SCHEMA_ID));
    }

    /**
     * Converts a Vert.x JsonObject to a Query object.
     *
     * @param query the Vert.x JsonObject to be converted into a Query object.
     * @return a Single emitting the converted Query object.
     * @throws BadRequestException if the provided JsonObject is null or undefined.
     */
    private static Single<Query> toQuery(io.vertx.core.json.JsonObject query) {
        return Try.ofNullable(query)
                .mapException(ex -> new BadRequestException("Query cannot be null or undefined"))
                .map(io.vertx.core.json.JsonObject::encode)
                .map(json -> Json.decodeValue(json, Query.class))
                .toSingle();
    }

    /**
     * Converts a JSON array string to an array of objects.
     *
     * @param jsonArray the JSON array string to be converted to an object array.
     * @return an array of objects extracted from the JSON array.
     * @throws InternalServerErrorException if an error occurs during JSON parsing.
     * @throws NullPointerException         if the input JSON array string is null.
     */
    private static Object[] convertJsonArrayToObjectArray(String jsonArray) throws InternalServerErrorException {
        Objects.requireNonNull(jsonArray, "JSON array must not be null.");

        ObjectMapper objectMapper = com.tracelink.dnp.utils.parser.Json.IMPL.getMapper();
        List<Object> list = new ArrayList<>();

        try {
            JsonNode jsonNode = objectMapper.readTree(jsonArray);
            if (jsonNode.isArray()) {
                for (JsonNode node : jsonNode) {
                    if (node.isNumber()) {
                        list.add(node.numberValue());
                    } else if (node.isTextual()) {
                        list.add(node.textValue());
                    }
                }
            }
        } catch (IOException e) {
            throw new InternalServerErrorException("Error parsing JSON array: " + e.getMessage(), e);
        }

        return list.toArray();
    }
}
