package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.utils.parser.Json;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;

/**
 * Unit tests for ProcessChainUtils related to semantic search flag evaluation.
 */
public class ProcessChainUtilsTest {

    private ObjectMapper objectMapper;
    private String sampleJson;

    /**
     * Initializes the ObjectMapper and prepares a sample JSON before each test.
     * @throws IOException if JSON parsing fails
     */
    @Before
    public void setUp() throws IOException {
        objectMapper = Json.IMPL.getMapper();

        // This is a shortened version of data model
        sampleJson = "{\n" +
                "  \"data\": {\n" +
                "    \"isSemanticSearchEnabled\": true,\n" +
                "    \"indexes\": []\n" +
                "  }\n" +
                "}";
    }

    /**
     * Tests that semantic search is disabled when there are no indexes.
     * @throws IOException if JSON parsing fails
     */
    @Test
    public void testSemanticSearchEnabled_NoIndexes() throws IOException {
        JsonNode jsonNode = objectMapper.readTree(sampleJson);
        Assert.assertFalse(ProcessChainUtils.isSemanticSearchEnabled(jsonNode));
    }

    /**
     * Tests that semantic search is enabled when at least one index category starts with VECTORDB_
     * and isSemanticSearchEnabled flag set to true
     * @throws IOException if JSON parsing fails
     */
    @Test
    public void testSemanticSearchEnabled_WithVectorDbCategory() throws IOException {
        String jsonWithVectorDb = "{\n" +
                "  \"data\": {\n" +
                "    \"isSemanticSearchEnabled\": true,\n" +
                "    \"indexes\": [\n" +
                "      { \"indexCategory\": \"VECTORDB_KEYWORD\" },\n" +
                "      { \"indexCategory\": \"VECTORDB_EMBEDDING\" }\n" +
                "    ]\n" +
                "  }\n" +
                "}";
        JsonNode jsonNode = objectMapper.readTree(jsonWithVectorDb);
        Assert.assertTrue(ProcessChainUtils.isSemanticSearchEnabled(jsonNode));
    }

    /**
     * Tests that semantic search is disabled when category starts with VECTORDB_
     * but the isSemanticSearchEnabled flag is false.
     * @throws IOException if JSON parsing fails
     */
    @Test
    public void testSemanticSearchEnabled_VectorDbCategoryButFlagFalse() throws IOException {
        String jsonWithVectorDbFalse = "{\n" +
                "  \"data\": {\n" +
                "    \"isSemanticSearchEnabled\": false,\n" +
                "    \"indexes\": [\n" +
                "      { \"indexCategory\": \"VECTORDB_KEYWORD\" }\n" +
                "    ]\n" +
                "  }\n" +
                "}";
        JsonNode jsonNode = objectMapper.readTree(jsonWithVectorDbFalse);
        Assert.assertFalse(ProcessChainUtils.isSemanticSearchEnabled(jsonNode));
    }

    /**
     * Tests that semantic search is disabled when no index category starts with VECTORDB_
     * even isSemanticSearchEnabled is set to true
     * @throws IOException if JSON parsing fails
     */
    @Test
    public void testSemanticSearchEnabled_NoVectorDbCategory() throws IOException {
        String jsonWithoutVectorDb = "{\n" +
                "  \"data\": {\n" +
                "    \"isSemanticSearchEnabled\": true,\n" +
                "    \"indexes\": [\n" +
                "      { \"indexCategory\": \"ELASTICSEARCH_KEYWORD\" }\n" +
                "    ]\n" +
                "  }\n" +
                "}";
        JsonNode jsonNode = objectMapper.readTree(jsonWithoutVectorDb);
        Assert.assertFalse(ProcessChainUtils.isSemanticSearchEnabled(jsonNode));
    }

    /**
     * Tests that semantic search is disabled when the input JSON is null.
     */
    @Test
    public void testSemanticSearchEnabled_NullJson() {
        Assert.assertFalse(ProcessChainUtils.isSemanticSearchEnabled(null));
    }

    /**
     * Tests that semantic search is disabled when the data node is missing.
     * @throws IOException if JSON parsing fails
     */
    @Test
    public void testSemanticSearchEnabled_NoDataNode() throws IOException {
        String jsonWithoutData = "{ \"someField\": \"value\" }";
        JsonNode jsonNode = objectMapper.readTree(jsonWithoutData);
        Assert.assertFalse(ProcessChainUtils.isSemanticSearchEnabled(jsonNode));
    }
}
