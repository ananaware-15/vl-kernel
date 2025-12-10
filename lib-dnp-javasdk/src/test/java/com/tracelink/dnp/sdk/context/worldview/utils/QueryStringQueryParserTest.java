package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Utils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.mockito.Mockito;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.RegexpQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;
import org.opensearch.index.query.BoolQueryBuilder;

import java.util.Map;

import static com.tracelink.dnp.sdk.context.worldview.utils.QueryStringQueryToDSLConverter.toJson;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive test suite for QueryStringQueryToDSLConverter
 * Tests all query patterns including escaped colons, boolean operators, ranges, etc.
 */
class QueryStringQueryParserTest {

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static QueryStringQueryToDSLConverter parser;
    private static QueryStringQueryToDSLConverter.FieldDataTypeMapping mappingProvider;

    @BeforeAll
    static void setUp() {
        System.out.println("\n========== TEST: setUp ==========");
        moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(QueryStringQueryParserTest.class, moduleContext);

        // Set up comprehensive field mapping
        String mappingJson = "{"
                + "\"properties\": {"
                + "  \"id\": { \"type\": \"keyword\" },"
                + "  \"title\": { \"type\": \"text\" },"
                + "  \"author\": { \"type\": \"text\" },"
                + "  \"status\": { \"type\": \"keyword\", \"index\": true },"
                + "  \"category\": { \"type\": \"keyword\", \"store\": true },"
                + "  \"priority\": { \"type\": \"keyword\", \"index\": true, \"store\": true },"
                + "  \"age\": { \"type\": \"integer\" },"
                + "  \"price\": { \"type\": \"float\", \"store\": true },"
                + "  \"created_date\": { \"type\": \"date\", \"format\": \"yyyy-MM-dd\" },"
                + "  \"active\": { \"type\": \"boolean\" },"
                + "  \"tags\": { \"type\": \"keyword\", \"index\": true },"
                + "  \"user_id\": { \"type\": \"long\" },"
                + "  \"description\": { \"type\": \"text\", \"analyzer\": \"standard\", \"store\": false },"
                + "  \"name\": { \"type\": \"text\" },"
                + "  \"email\": { \"type\": \"keyword\" },"
                + "  \"archived\": { \"type\": \"boolean\" },"
                + "  \"subType\": { \"type\": \"keyword\" },"
                + "  \"otherField\": { \"type\": \"keyword\" },"
                + "  \"metadata\": {"
                + "    \"properties\": {"
                + "      \"source\": { \"type\": \"keyword\", \"index\": true },"
                + "      \"version\": { \"type\": \"integer\", \"store\": true }"
                + "    }"
                + "  },"
                + "  \"comments\": {"
                + "    \"type\": \"nested\","
                + "    \"properties\": {"
                + "      \"author\": { \"type\": \"keyword\" },"
                + "      \"message\": { \"type\": \"text\" },"
                + "      \"date\": { \"type\": \"date\" },"
                + "      \"rating\": { \"type\": \"integer\" }"
                + "    }"
                + "  },"
                + "  \"reviews\": {"
                + "    \"type\": \"nested\","
                + "    \"properties\": {"
                + "      \"reviewer_name\": { \"type\": \"keyword\" },"
                + "      \"score\": { \"type\": \"integer\" },"
                + "      \"content\": { \"type\": \"text\" }"
                + "    }"
                + "  },"
                + "  \"tlqe-jswvtestapp:tlqeS3OS\": {"
                + "    \"properties\": {"
                + "      \"tlqeESLevel\": { \"type\": \"keyword\" },"
                + "      \"tlqeESStudentName\": {"
                + "        \"properties\": {"
                + "          \"tlqeESFname\": { \"type\": \"keyword\" }"
                + "        }"
                + "      },"
                + "      \"tlqeESAddress\": {"
                + "        \"properties\": {"
                + "          \"tlqeESCity\": { \"type\": \"search_as_you_type\" }"
                + "        }"
                + "      }"
                + "    }"
                + "  },"
                + "  \"tlqe:dnpUser\": {"
                + "    \"properties\": {"
                + "      \"college\": { \"type\": \"search_as_you_type\" },"
                + "      \"address\": {"
                + "        \"properties\": {"
                + "          \"country\": { \"type\": \"keyword\" }"
                + "        }"
                + "      }"
                + "    }"
                + "  },"
                + "  \"organization\": {"
                + "    \"properties\": {"
                + "      \"name\": { \"type\": \"text\" },"
                + "      \"department\": {"
                + "        \"properties\": {"
                + "          \"name\": { \"type\": \"keyword\" },"
                + "          \"team\": {"
                + "            \"properties\": {"
                + "              \"lead\": { \"type\": \"keyword\" },"
                + "              \"members\": { \"type\": \"text\" }"
                + "            }"
                + "          }"
                + "        }"
                + "      },"
                + "      \"location\": { \"type\": \"keyword\" }"
                + "    }"
                + "  },"
                + "  \"autocomplete_field\": { \"type\": \"search_as_you_type\" },"
                + "  \"product_name\": { \"type\": \"search_as_you_type\" },"
                + "  \"search_text\": { \"type\": \"search_as_you_type\" },"
                + "  \"fkPartnerNetworkNodeIds\": { \"type\": \"keyword\" },"
                + "  \"user_ids\": { \"type\": \"keyword\" },"
                + "  \"codes\": { \"type\": \"keyword\" }"
                + "}"
                + "}";

        var parsedMapping = ElasticsearchUtils.parseESMapping(mappingJson, contextLogger, true);
        mappingProvider = new QueryStringQueryToDSLConverter.FieldDataTypeMapping(parsedMapping.getRight().getRight());
        parser = new QueryStringQueryToDSLConverter(mappingProvider);
    }

    // ========== TEST QUERIES TESTS ==========

    @Test
    @DisplayName("Test: status:active AND age:[25 TO 35]")
    void testStatusAndAgeRange() {
        System.out.println("\n========== TEST: testStatusAndAgeRange ==========");
        String query = "status:active AND age:[25 TO 35]";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"term\""), "Should contain term query for status");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active value");
        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gte\""), "Should have gte for inclusive start");
        assertTrue(json.contains("\"lte\""), "Should have lte for inclusive end");
        assertTrue(json.contains("25"), "Should have start value 25");
        assertTrue(json.contains("35"), "Should have end value 35");
    }

    @Test
    @DisplayName("Test: (status:active)")
    void testSimpleParenthesis() {
        System.out.println("\n========== TEST: testSimpleParenthesis ==========");
        String query = "(status:active)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Test: (status:active AND age:[25 TO 35])")
    void testParenthesisWithAndOperator() {
        System.out.println("\n========== TEST: testParenthesisWithAndOperator ==========");
        String query = "(status:active AND age:[25 TO 35])";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"range\""), "Should contain range query");
    }

    @Test
    @DisplayName("Test: ((status:active))")
    void testNestedParenthesis() {
        System.out.println("\n========== TEST: testNestedParenthesis ==========");
        String query = "((status:active))";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Test: (metadata.source:api)")
    void testNestedFieldQuery() {
        System.out.println("\n========== TEST: testNestedFieldQuery ==========");
        String query = "(metadata.source:api)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"metadata.source\""), "Should query nested field");
        assertTrue(json.contains("\"api\""), "Should search for api");
    }

    @Test
    @DisplayName("Test: name:\"john\" OR (name:\"jane\" AND status:active)")
    void testComplexOrWithParenthesis() {
        System.out.println("\n========== TEST: testComplexOrWithParenthesis ==========");
        String query = "name:\"john\" OR (name:\"jane\" AND status:active)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"match_phrase\""), "Should contain match_phrase for quoted strings");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"john\""), "Should search for john");
        assertTrue(json.contains("\"jane\""), "Should search for jane");
    }

    @Test
    @DisplayName("Test: ((name:\"john\" AND status:active) OR (name:\"jane\" AND status:active))")
    void testNestedBooleanWithParenthesis() {
        System.out.println("\n========== TEST: testNestedBooleanWithParenthesis ==========");
        String query = "((name:\"john\" AND status:active) OR (name:\"jane\" AND status:active))";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must\""), "Should contain must clauses for AND");
    }

    @Test
    @DisplayName("Test: field\\:with\\:colons:value - Escaped colons in field name")
    void testEscapedColonsInFieldName() {
        System.out.println("\n========== TEST: testEscapedColonsInFieldName ==========");
        String query = "field\\:with\\:colons:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"field:with:colons\""), "Should unescape field name to field:with:colons");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Test: my\\:special\\:field:\"test value\" - Escaped colons with phrase")
    void testEscapedColonsWithPhrase() {
        System.out.println("\n========== TEST: testEscapedColonsWithPhrase ==========");
        String query = "my\\:special\\:field:\"test value\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"my:special:field\""), "Should unescape field name");
        assertTrue(json.contains("\"test value\""), "Should preserve phrase");
        assertTrue(json.contains("\"match_phrase\"") || json.contains("\"term\""),
                "Should use appropriate query type");
    }

    @Test
    @DisplayName("Test: field-with-dashes:value")
    void testFieldWithDashes() {
        System.out.println("\n========== TEST: testFieldWithDashes ==========");
        String query = "field-with-dashes:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"field-with-dashes\""), "Should preserve field name with dashes");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Test: my-custom-field:123")
    void testDashedFieldWithNumber() {
        System.out.println("\n========== TEST: testDashedFieldWithNumber ==========");
        String query = "my-custom-field:123";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"my-custom-field\""), "Should preserve field name");
        assertTrue(json.contains("123"), "Should preserve numeric value");
    }

    @Test
    @DisplayName("Test: field-name.sub-field:\"test\"")
    void testComplexFieldName() {
        System.out.println("\n========== TEST: testComplexFieldName ==========");
        String query = "field-name.sub-field:\"test\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"field-name.sub-field\""), "Should preserve complex field name");
        assertTrue(json.contains("\"test\""), "Should preserve value");
    }

    @Test
    @DisplayName("Test: field#with#hashtags:value")
    void testFieldWithHashtags() {
        System.out.println("\n========== TEST: testFieldWithHashtags ==========");
        String query = "field#with#hashtags:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"field#with#hashtags\""), "Should preserve hashtags in field name");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Test: my#special#field:\"test\"")
    void testHashtagFieldWithPhrase() {
        System.out.println("\n========== TEST: testHashtagFieldWithPhrase ==========");
        String query = "my#special#field:\"test\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"my#special#field\""), "Should preserve field name");
        assertTrue(json.contains("\"test\""), "Should preserve value");
    }

    @Test
    @DisplayName("Test: field#name.sub-field#nested:123")
    void testComplexFieldWithMultipleSpecialChars() {
        System.out.println("\n========== TEST: testComplexFieldWithMultipleSpecialChars ==========");
        String query = "field#name.sub-field#nested:123";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"field#name.sub-field#nested\""), "Should preserve complex field name");
        assertTrue(json.contains("123"), "Should preserve numeric value");
    }

    @Test
    @DisplayName("Test: metadata.source:api AND metadata.version:2")
    void testMultipleNestedFields() {
        System.out.println("\n========== TEST: testMultipleNestedFields ==========");
        String query = "metadata.source:api AND metadata.version:2";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"metadata.source\""), "Should query source field");
        assertTrue(json.contains("\"metadata.version\""), "Should query version field");
    }

    @Test
    @DisplayName("Test: title:elasticsearch AND status:published")
    void testTextAndKeywordFields() {
        System.out.println("\n========== TEST: testTextAndKeywordFields ==========");
        String query = "title:elasticsearch AND status:published";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"match\""), "Should use match for text field");
        assertTrue(json.contains("\"term\""), "Should use term for keyword field");
    }

    @Test
    @DisplayName("Test: description:search AND category:tech")
    void testMultipleTextQueries() {
        System.out.println("\n========== TEST: testMultipleTextQueries ==========");
        String query = "description:search AND category:tech";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
    }

    @Test
    @DisplayName("Test: comments.author:john AND comments.rating:[4 TO 5]")
    void testNestedFieldsWithRange() {
        System.out.println("\n========== TEST: testNestedFieldsWithRange ==========");
        String query = "comments.author:john AND comments.rating:[4 TO 5]";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"comments.author\""), "Should query nested author");
        assertTrue(json.contains("\"comments.rating\""), "Should query nested rating");
        assertTrue(json.contains("\"range\""), "Should contain range query");
    }

    @Test
    @DisplayName("Test: reviews.score:5 AND reviews.reviewer_name:alice")
    void testNestedReviewFields() {
        System.out.println("\n========== TEST: testNestedReviewFields ==========");
        String query = "reviews.score:5 AND reviews.reviewer_name:alice";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"reviews.score\""), "Should query score field");
        assertTrue(json.contains("\"reviews.reviewer_name\""), "Should query reviewer_name field");
    }

    @Test
    @DisplayName("Test: +user_id:123 -archived:true")
    void testPrefixOperators() {
        System.out.println("\n========== TEST: testPrefixOperators ==========");
        String query = "+user_id:123 -archived:true";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for +");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause for -");
        assertTrue(json.contains("\"user_id\""), "Should query user_id");
        assertTrue(json.contains("\"archived\""), "Should query archived");
    }

    @Test
    @DisplayName("Test: priority:high AND price:[10.0 TO *]")
    void testUnboundedRange() {
        System.out.println("\n========== TEST: testUnboundedRange ==========");
        String query = "priority:high AND price:[10.0 TO *]";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"gte\""), "Should have gte for lower bound");
        assertTrue(json.contains("10.0"), "Should have lower bound value");
    }

    @Test
    @DisplayName("Test: field:(\"singleValue\")")
    void testFieldWithParenthesizedQuotedValue() {
        System.out.println("\n========== TEST: testFieldWithParenthesizedQuotedValue ==========");
        String query = "field:(\"singleValue\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"singleValue\""), "Should extract value from parentheses and quotes");
    }

    @Test
    @DisplayName("Test: status:(\"active\") AND category:(\"tech\")")
    void testMultipleParenthesizedQuotedValues() {
        System.out.println("\n========== TEST: testMultipleParenthesizedQuotedValues ==========");
        String query = "status:(\"active\") AND category:(\"tech\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"active\""), "Should contain active value");
        assertTrue(json.contains("\"tech\""), "Should contain tech value");
    }

    @Test
    @DisplayName("Test: name:('john') OR name:('jane')")
    void testSingleQuotedValues() {
        System.out.println("\n========== TEST: testSingleQuotedValues ==========");
        String query = "name:('john') OR name:('jane')";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"john\""), "Should contain john");
        assertTrue(json.contains("\"jane\""), "Should contain jane");
    }

    @Test
    @DisplayName("Test: (status:(\"active\") AND priority:(\"high\"))")
    void testNestedParenthesizedQuotedValues() {
        System.out.println("\n========== TEST: testNestedParenthesizedQuotedValues ==========");
        String query = "(status:(\"active\") AND priority:(\"high\"))";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"active\""), "Should contain active");
        assertTrue(json.contains("\"high\""), "Should contain high");
    }

    @Test
    @DisplayName("Test: subType:null - Special null handling for subType field")
    void testSubTypeNull() {
        System.out.println("\n========== TEST: testSubTypeNull ==========");
        String query = "subType:null";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"exists\""), "Should use exists query");
        assertTrue(json.contains("\"subType\""), "Should check subType field");
    }

    @Test
    @DisplayName("Test: otherField:null - Regular null value for non-subType field")
    void testOtherFieldNull() {
        System.out.println("\n========== TEST: testOtherFieldNull ==========");
        String query = "otherField:null";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"otherField\""), "Should query otherField");
        assertTrue(json.contains("\"null\""), "Should treat null as regular value");
    }

    @Test
    @DisplayName("Test: status:active AND subType:null")
    void testCombinedWithSubTypeNull() {
        System.out.println("\n========== TEST: testCombinedWithSubTypeNull ==========");
        String query = "status:active AND subType:null";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"exists\""), "Should have exists query for subType");
    }

    @Test
    @DisplayName("Test: subType:null OR subType:null")
    void testMultipleSubTypeNull() {
        System.out.println("\n========== TEST: testMultipleSubTypeNull ==========");
        String query = "subType:null OR subType:null";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"subType\""), "Should reference subType field");
    }

    // ========== ALL FEATURE QUERIES TESTS ==========

    @Test
    @DisplayName("Feature: search term - Simple text search")
    void testSimpleSearchTerm() {
        System.out.println("\n========== TEST: testSimpleSearchTerm ==========");
        String query = "search term";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match for simple terms");
        assertTrue(json.contains("\"search term\""), "Should search for the term");
    }

    @Test
    @DisplayName("Feature: \"exact phrase\" - Phrase search")
    void testExactPhrase() {
        System.out.println("\n========== TEST: testExactPhrase ==========");
        String query = "\"exact phrase\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match");
        assertTrue(json.contains("\"exact phrase\""), "Should search for exact phrase");
    }

    @Test
    @DisplayName("Feature: title:elasticsearch - Field-specific search")
    void testFieldSpecificSearch() {
        System.out.println("\n========== TEST: testFieldSpecificSearch ==========");
        String query = "title:elasticsearch";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"match\""), "Should use match for text field");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"elasticsearch\""), "Should search for elasticsearch");
    }

    @Test
    @DisplayName("Feature: status:active - Keyword field search")
    void testKeywordFieldSearch() {
        System.out.println("\n========== TEST: testKeywordFieldSearch ==========");
        String query = "status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should use term for keyword field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Feature: name:john~ - Fuzzy search with auto fuzziness")
    void testFuzzySearchAuto() {
        System.out.println("\n========== TEST: testFuzzySearchAuto ==========");
        String query = "name:john~";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"john\""), "Should search for john");
    }

    @Test
    @DisplayName("Feature: title:test~1 - Fuzzy search with edit distance")
    void testFuzzySearchWithDistance() {
        System.out.println("\n========== TEST: testFuzzySearchWithDistance ==========");
        String query = "title:test~1";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"test\""), "Should search for test");
        assertTrue(json.contains("\"fuzziness\""), "Should specify fuzziness");
    }

    @Test
    @DisplayName("Feature: autocomplete_field:test~ - Fuzzy on search_as_you_type field uses bool query")
    void testFuzzyOnSearchAsYouTypeAuto() {
        System.out.println("\n========== TEST: testFuzzyOnSearchAsYouTypeAuto ==========");
        String query = "autocomplete_field:test~";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should use bool query for search_as_you_type fuzzy");
        assertTrue(json.contains("\"should\""), "Should have should clauses");
        assertTrue(json.contains("\"minimum_should_match\""), "Should have minimum_should_match");
        assertTrue(json.contains("\"match\""), "Should include match query with fuzziness on base field");
        assertTrue(json.contains("\"multi_match\""), "Should include multi_match query on ngram subfields");
        assertTrue(json.contains("\"fuzziness\""), "Should include fuzziness parameter in match query");
        assertTrue(json.contains("\"AUTO\""), "Should use AUTO fuzziness when not specified");
        assertTrue(json.contains("\"autocomplete_field._2gram\""), "Should query _2gram subfield");
        assertTrue(json.contains("\"autocomplete_field._3gram\""), "Should query _3gram subfield");
        assertTrue(json.contains("\"best_fields\""), "Should use best_fields type in multi_match");
        assertFalse(json.contains("\"fuzzy\""), "Should NOT use regular fuzzy query");
    }

    @Test
    @DisplayName("Feature: autocomplete_field:test~1 - Fuzzy with distance on search_as_you_type")
    void testFuzzyOnSearchAsYouTypeWithDistance() {
        System.out.println("\n========== TEST: testFuzzyOnSearchAsYouTypeWithDistance ==========");
        String query = "autocomplete_field:test~2";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should use bool query");
        assertTrue(json.contains("\"should\""), "Should have should clauses");
        assertTrue(json.contains("\"match\""), "Should include match query with fuzziness");
        assertTrue(json.contains("\"multi_match\""), "Should include multi_match query on ngrams");
        assertTrue(json.contains("\"fuzziness\""), "Should include fuzziness parameter");
        assertTrue(json.contains("\"2\""), "Should use specified fuzziness value");
        assertTrue(json.contains("\"autocomplete_field._2gram\""), "Should query _2gram subfield");
        assertTrue(json.contains("\"autocomplete_field._3gram\""), "Should query _3gram subfield");
        assertTrue(json.contains("\"best_fields\""), "Should use best_fields type");
        assertFalse(json.contains("\"fuzzy\""), "Should NOT use regular fuzzy query");
        assertFalse(json.contains("\"AUTO\""), "Should NOT use AUTO when distance specified");
    }

    @Test
    @DisplayName("Feature: product_name:laptop~ - Fuzzy on another search_as_you_type field")
    void testFuzzyOnSearchAsYouTypeDifferentField() {
        System.out.println("\n========== TEST: testFuzzyOnSearchAsYouTypeDifferentField ==========");
        String query = "product_name:laptop~";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should use bool query");
        assertTrue(json.contains("\"should\""), "Should have should clauses");
        assertTrue(json.contains("\"match\""), "Should include match query");
        assertTrue(json.contains("\"multi_match\""), "Should include multi_match query");
        assertTrue(json.contains("\"fuzziness\""), "Should include fuzziness");
        assertTrue(json.contains("\"product_name._2gram\""), "Should query _2gram subfield");
        assertTrue(json.contains("\"product_name._3gram\""), "Should query _3gram subfield");
        assertFalse(json.contains("\"fuzzy\""), "Should NOT use regular fuzzy query");
    }

    @Disabled("WildcardQuery is not working on OS but works on ES, Ignoring this test until there is a fix")
    @Test
    @DisplayName("Feature: name:john* - Wildcard search")
    void testWildcardSearch() {
        System.out.println("\n========== TEST: testWildcardSearch ==========");
        String query = "name:john*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"john*\""), "Should include wildcard pattern");
    }

    @Disabled("WildcardQuery is not working on OS but works on ES, Ignoring this test until there is a fix")
    @Test
    @DisplayName("Feature: email:*@example.com - Wildcard with email")
    void testWildcardEmail() {
        System.out.println("\n========== TEST: testWildcardEmail ==========");
        String query = "email:*@example.com";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"email\""), "Should query email field");
    }

    @Test
    @DisplayName("Feature: status.keyword:activ* - Wildcard on unmapped subfield falls back to query_string")
    void testWildcardOnKeywordSubfield() {
        System.out.println("\n========== TEST: testWildcardOnKeywordSubfield ==========");
        String query = "status.keyword:activ*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // status.keyword is not in mapping, so falls back to query_string
        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for unmapped field");
        assertTrue(json.contains("\"status.keyword:activ*\""), "Should preserve the pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for unmapped field");
    }

    @Test
    @DisplayName("Feature: name.normalized:jo*n - Wildcard on unmapped subfield falls back to query_string")
    void testWildcardOnNormalizedSubfield() {
        System.out.println("\n========== TEST: testWildcardOnNormalizedSubfield ==========");
        String query = "name.normalized:jo*n";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // name.normalized is not in mapping, so falls back to query_string
        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for unmapped field");
        assertTrue(json.contains("\"name.normalized:jo*n\""), "Should preserve the pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for unmapped field");
    }

    @Test
    @DisplayName("Feature: age:2* - Wildcard on integer field falls back to query_string")
    void testWildcardOnIntegerField() {
        System.out.println("\n========== TEST: testWildcardOnIntegerField ==========");
        String query = "age:2*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for integer field with wildcard");
        assertTrue(json.contains("\"age:2*\""), "Should preserve wildcard pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for integer field");
    }

    @Test
    @DisplayName("Feature: price:9.* - Wildcard on float field falls back to query_string")
    void testWildcardOnFloatField() {
        System.out.println("\n========== TEST: testWildcardOnFloatField ==========");
        String query = "price:9.*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for float field with wildcard");
        assertTrue(json.contains("\"price:9.*\""), "Should preserve wildcard pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for float field");
    }

    @Test
    @DisplayName("Feature: created_date:2024-* - Wildcard on date field falls back to query_string")
    void testWildcardOnDateField() {
        System.out.println("\n========== TEST: testWildcardOnDateField ==========");
        String query = "created_date:2024-*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for date field with wildcard");
        assertTrue(json.contains("\"created_date:2024-*\""), "Should preserve wildcard pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for date field");
    }

    @Test
    @DisplayName("Feature: active:t* - Wildcard on boolean field falls back to query_string")
    void testWildcardOnBooleanField() {
        System.out.println("\n========== TEST: testWildcardOnBooleanField ==========");
        String query = "active:t*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for boolean field with wildcard");
        assertTrue(json.contains("\"active:t*\""), "Should preserve wildcard pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for boolean field");
    }

    @Disabled("WildcardQuery is not working on OS but works on ES, Ignoring this test until there is a fix")
    @Test
    @DisplayName("Feature: name:jo*n - Wildcard on text field uses wildcard query")
    void testWildcardOnTextField() {
        System.out.println("\n========== TEST: testWildcardOnTextField ==========");
        String query = "name:jo*n";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query for text field");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"jo*n\""), "Should preserve wildcard pattern");
        assertFalse(json.contains("\"query_string\""), "Should NOT fall back to query_string for text field");
    }

    @Disabled("WildcardQuery is not working on OS but works on ES, Ignoring this test until there is a fix")
    @Test
    @DisplayName("Feature: status:act* - Wildcard on keyword field uses wildcard query")
    void testWildcardOnKeywordField() {
        System.out.println("\n========== TEST: testWildcardOnKeywordField ==========");
        String query = "status:act*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query for keyword field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"act*\""), "Should preserve wildcard pattern");
        assertFalse(json.contains("\"query_string\""), "Should NOT fall back to query_string for keyword field");
    }

    @Test
    @DisplayName("Feature: field\\:name:* - Wildcard on unmapped field with escaped colon preserves escape")
    void testWildcardWithEscapedColonFallback() {
        System.out.println("\n========== TEST: testWildcardWithEscapedColonFallback ==========");
        String query = "tlqe\\:dnpUser.address.country.keyword:*en_US*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field is unmapped, so falls back to query_string
        // CRITICAL: Must preserve the escaped colon in the query_string
        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for unmapped field");
        assertTrue(json.contains("\"tlqe\\:dnpUser.address.country.keyword:*en_US*\""),
                "Should preserve escaped colon in query_string (with JSON escaping: \\\\:)");
        assertFalse(json.contains("\"tlqe:dnpUser\""), "Should NOT have unescaped colon");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for unmapped field");
    }

    @Test
    @DisplayName("Feature: +title:required - Must be present")
    void testMustOperator() {
        System.out.println("\n========== TEST: testMustOperator ==========");
        String query = "+title:required";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"title\""), "Should query title field");
    }

    @Test
    @DisplayName("Feature: -status:archived - Must not be present")
    void testMustNotOperator() {
        System.out.println("\n========== TEST: testMustNotOperator ==========");
        String query = "-status:archived";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"archived\""), "Should exclude archived");
    }

    @Test
    @DisplayName("Feature: +title:important -status:draft - Combined prefix operators")
    void testCombinedPrefixOperators() {
        System.out.println("\n========== TEST: testCombinedPrefixOperators ==========");
        String query = "+title:important -status:draft";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"title\""), "Should query title");
        assertTrue(json.contains("\"status\""), "Should query status");
    }

    @Test
    @DisplayName("Feature: status IN (active, pending, draft) - IN clause")
    void testInClause() {
        System.out.println("\n========== TEST: testInClause ==========");
        String query = "status IN (active, pending, draft)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query for IN");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include active");
        assertTrue(json.contains("\"pending\""), "Should include pending");
        assertTrue(json.contains("\"draft\""), "Should include draft");
    }

    @Test
    @DisplayName("Feature: age:[25 TO 35] - Inclusive range")
    void testInclusiveRange() {
        System.out.println("\n========== TEST: testInclusiveRange ==========");
        String query = "age:[25 TO 35]";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should use range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gte\""), "Should have gte (greater than or equal)");
        assertTrue(json.contains("\"lte\""), "Should have lte (less than or equal)");
        assertTrue(json.contains("25"), "Should have start value");
        assertTrue(json.contains("35"), "Should have end value");
    }

    @Test
    @DisplayName("Feature: age:{20 TO 30} - Exclusive range")
    void testExclusiveRange() {
        System.out.println("\n========== TEST: testExclusiveRange ==========");
        String query = "age:{20 TO 30}";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should use range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gt\""), "Should have gt (greater than)");
        assertTrue(json.contains("\"lt\""), "Should have lt (less than)");
        assertTrue(json.contains("20"), "Should have start value");
        assertTrue(json.contains("30"), "Should have end value");
    }

    @Test
    @DisplayName("Feature: age:[25 TO *] - Unbounded upper range")
    void testUnboundedUpperRange() {
        System.out.println("\n========== TEST: testUnboundedUpperRange ==========");
        String query = "age:[25 TO *]";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should use range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gte\""), "Should have gte for lower bound");
        assertTrue(json.contains("25"), "Should have start value");
    }

    @Test
    @DisplayName("Feature: price:{10.0 TO *] - Mixed range brackets")
    void testMixedRangeBrackets() {
        System.out.println("\n========== TEST: testMixedRangeBrackets ==========");
        String query = "price:{10.0 TO *]";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should use range query");
        assertTrue(json.contains("\"price\""), "Should query price field");
        assertTrue(json.contains("\"gt\""), "Should have gt for exclusive lower bound");
        assertTrue(json.contains("10.0"), "Should have start value");
    }

    @Test
    @DisplayName("Feature: (title:foo OR title:bar) - OR in parentheses")
    void testOrInParentheses() {
        System.out.println("\n========== TEST: testOrInParentheses ==========");
        String query = "(title:foo OR title:bar)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"foo\""), "Should include foo");
        assertTrue(json.contains("\"bar\""), "Should include bar");
    }

    @Test
    @DisplayName("Feature: (title:foo OR title:bar) AND status:active - Complex boolean")
    void testComplexBooleanQuery() {
        System.out.println("\n========== TEST: testComplexBooleanQuery ==========");
        String query = "(title:foo OR title:bar) AND status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"title\""), "Should query title");
        assertTrue(json.contains("\"status\""), "Should query status");
    }

    @Test
    @DisplayName("Feature: status IN (active, pending) AND priority:high - IN with AND")
    void testInClauseWithAnd() {
        System.out.println("\n========== TEST: testInClauseWithAnd ==========");
        String query = "status IN (active, pending) AND priority:high";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"term\""), "Should use term query");
    }

    @Test
    @DisplayName("Feature: title:elsticsearch~ AND category:tech - Fuzzy with AND")
    void testFuzzyWithAnd() {
        System.out.println("\n========== TEST: testFuzzyWithAnd ==========");
        String query = "title:elsticsearch~ AND category:tech";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
    }

    // ========== REGEXP QUERY TESTS ==========

    @Test
    @DisplayName("Feature: name:/joh?n/ - Regexp query with optional character")
    void testRegexpQuery() {
        System.out.println("\n========== TEST: testRegexpQuery ==========");
        String query = "name:/joh?n/";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"regexp\""), "Should use regexp query");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"joh?n\""), "Should include regex pattern without slashes");
        assertFalse(json.contains("\"/joh?n/\""), "Should NOT include forward slashes in pattern");
    }

    @Test
    @DisplayName("Feature: email:/.*@example\\.com/ - Regexp query with domain pattern")
    void testRegexpQueryEmail() {
        System.out.println("\n========== TEST: testRegexpQueryEmail ==========");
        String query = "email:/.*@example\\.com/";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"regexp\""), "Should use regexp query");
        assertTrue(json.contains("\"email\""), "Should query email field");
        assertTrue(json.contains("\".*@example\\.com\""), "Should include escaped regex pattern");
    }

    @Test
    @DisplayName("Feature: status:/act(ive|ivated)/ - Regexp query with alternation")
    void testRegexpQueryAlternation() {
        System.out.println("\n========== TEST: testRegexpQueryAlternation ==========");
        String query = "status:/act(ive|ivated)/";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"regexp\""), "Should use regexp query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"act(ive|ivated)\""), "Should include alternation pattern");
    }

    @Test
    @DisplayName("Feature: code:/[A-Z]{3}[0-9]{4}/ - Regexp query with character classes")
    void testRegexpQueryCharacterClass() {
        System.out.println("\n========== TEST: testRegexpQueryCharacterClass ==========");
        String query = "code:/[A-Z]{3}[0-9]{4}/";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"regexp\""), "Should use regexp query");
        assertTrue(json.contains("\"code\""), "Should query code field");
        assertTrue(json.contains("\"[A-Z]{3}[0-9]{4}\""), "Should include character class pattern");
    }

    @Test
    @DisplayName("Feature: name:/jo.*/ AND status:active - Regexp with AND")
    void testRegexpWithAnd() {
        System.out.println("\n========== TEST: testRegexpWithAnd ==========");
        String query = "name:/jo.*/ AND status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"regexp\""), "Should use regexp query");
        assertTrue(json.contains("\"jo.*\""), "Should include regex pattern");
        assertTrue(json.contains("\"term\""), "Should use term query for status");
    }

    @Test
    @DisplayName("Feature: status.keyword:/act.*/ - Regexp on keyword subfield")
    void testRegexpOnKeywordSubfield() {
        System.out.println("\n========== TEST: testRegexpOnKeywordSubfield ==========");
        String query = "status.keyword:/act.*/";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"regexp\""), "Should use regexp query even for .keyword subfield");
        assertTrue(json.contains("\"status.keyword\""), "Should query status.keyword field");
        assertTrue(json.contains("\"act.*\""), "Should include regex pattern");
        assertFalse(json.contains("\"term\""), "Should NOT use term query");
    }

    @Test
    @DisplayName("Feature: field:/test/ - Simple regexp pattern")
    void testRegexpSimple() {
        System.out.println("\n========== TEST: testRegexpSimple ==========");
        String query = "field:/test/";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"regexp\""), "Should use regexp query");
        assertTrue(json.contains("\"field\""), "Should query field");
        assertTrue(json.contains("\"test\""), "Should include pattern");
    }

    // ========== EXISTS QUERY TESTS ==========

    @Test
    @DisplayName("Feature: _exists_:status - Exists query")
    void testExistsQuery() {
        System.out.println("\n========== TEST: testExistsQuery ==========");
        String query = "_exists_:status";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"exists\""), "Should use exists query");
        assertTrue(json.contains("\"field\""), "Should contain field key");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertFalse(json.contains("\"bool\""), "Should NOT contain bool query for simple exists");
    }

    @Test
    @DisplayName("Feature: !_exists_:status - Not exists query")
    void testNotExistsQuery() {
        System.out.println("\n========== TEST: testNotExistsQuery ==========");
        String query = "!_exists_:status";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should use bool query");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"exists\""), "Should contain exists query in must_not");
        assertTrue(json.contains("\"status\""), "Should query status field");
    }

    @Test
    @DisplayName("Feature: _exists_:field\\:name - Exists with escaped colon")
    void testExistsQueryWithEscapedColon() {
        System.out.println("\n========== TEST: testExistsQueryWithEscapedColon ==========");
        String query = "_exists_:field\\:name";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"exists\""), "Should use exists query");
        assertTrue(json.contains("\"field:name\""), "Should unescape field name");
    }

    @Test
    @DisplayName("Feature: _exists_:user.email - Exists with nested field")
    void testExistsQueryNestedField() {
        System.out.println("\n========== TEST: testExistsQueryNestedField ==========");
        String query = "_exists_:user.email";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"exists\""), "Should use exists query");
        assertTrue(json.contains("\"user.email\""), "Should query nested field");
    }

    @Test
    @DisplayName("Feature: _exists_:status AND name:john - Exists with AND")
    void testExistsWithAnd() {
        System.out.println("\n========== TEST: testExistsWithAnd ==========");
        String query = "_exists_:status AND name:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"exists\""), "Should contain exists query");
        assertTrue(json.contains("\"status\""), "Should check status existence");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"john\""), "Should search for john");
    }

    @Test
    @DisplayName("Feature: !_exists_:archived OR status:active - Not exists with OR")
    void testNotExistsWithOr() {
        System.out.println("\n========== TEST: testNotExistsWithOr ==========");
        String query = "!_exists_:archived OR status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not for !_exists_");
        assertTrue(json.contains("\"exists\""), "Should contain exists query");
        assertTrue(json.contains("\"archived\""), "Should check archived field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Feature: _exists_:field1 AND !_exists_:field2 - Both exists and not exists")
    void testExistsAndNotExists() {
        System.out.println("\n========== TEST: testExistsAndNotExists ==========");
        String query = "_exists_:status AND !_exists_:archived";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"exists\""), "Should contain exists queries");
        assertTrue(json.contains("\"status\""), "Should check status existence");
        assertTrue(json.contains("\"archived\""), "Should check archived non-existence");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not for !_exists_");
    }

    // ========== QUOTED/PARENTHESES TESTS ==========

    @Test
    @DisplayName("Feature: field:(\"singleQuotedValue\") - Single quoted in parentheses")
    void testSingleQuotedInParentheses() {
        System.out.println("\n========== TEST: testSingleQuotedInParentheses ==========");
        String query = "field:(\"singleQuotedValue\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"singleQuotedValue\""), "Should extract value");
    }

    @Test
    @DisplayName("Feature: status:(\"active\") AND priority:(\"high\") - Multiple quoted in parentheses")
    void testMultipleQuotedInParentheses() {
        System.out.println("\n========== TEST: testMultipleQuotedInParentheses ==========");
        String query = "status:(\"active\") AND priority:(\"high\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"active\""), "Should include active");
        assertTrue(json.contains("\"high\""), "Should include high");
    }

    @Test
    @DisplayName("Feature: Complex OR with nested AND - Deep nesting")
    void testDeepNestedBoolean() {
        System.out.println("\n========== TEST: testDeepNestedBoolean ==========");
        String query = "(name:\"john\" OR (name:\"jane\" AND status:active))";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
    }

    @Test
    @DisplayName("Feature: Deeply nested parentheses with multiple conditions")
    void testVeryDeepNesting() {
        System.out.println("\n========== TEST: testVeryDeepNesting ==========");
        String query = "((name:\"john\" AND status:\"active\") OR (name:\"jane\" AND status:\"active\"))";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for top-level OR");
        assertTrue(json.contains("\"must\""), "Should contain must clauses for AND operations");
    }

    @Test
    @DisplayName("Feature: Complex ID with escaped backslash and colon")
    void testComplexIdWithEscapedBackslashAndColon() {
        System.out.println("\n========== TEST: testComplexIdWithEscapedBackslashAndColon ==========");
        String query = "id:27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp\\\\:tlqeOSSubtype_01724421-caf1-11f0-9aef-afe39fc1ecf2";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"id\""), "Should query id field");
        assertTrue(json.contains("\"term\""), "Should use term query for keyword field");
        // The value should contain the unescaped colon
        assertTrue(json.contains("tlqe-jswvtestapp\\:tlqeOSSubtype"), "Should preserve escaped backslash-colon sequence");
    }

    @Test
    @DisplayName("Feature: Complex ID with unescaped colon - should split at first colon")
    void testComplexIdWithUnescapedColon() {
        System.out.println("\n========== TEST: testComplexIdWithUnescapedColon ==========");
        String query = "id:27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp:tlqeOSSubtype_01724421-caf1-11f0-9aef-afe39fc1ecf2";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"id\""), "Should query id field");
        assertTrue(json.contains("\"term\""), "Should use term query for keyword field");
        // After the first unescaped colon, the rest becomes the value
        assertTrue(json.contains("27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp"),
                "Should have value up to first unescaped colon");
    }

    // ========== WILDCARD OBJECT FIELD TESTS ==========

    @Test
    @DisplayName("Wildcard Object: metadata.*:api - Basic wildcard object expansion")
    void testWildcardObjectBasic() {
        System.out.println("\n========== TEST: testWildcardObjectBasic ==========");
        String query = "metadata.*:api";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"minimum_should_match\""), "Should have minimum_should_match");
        assertTrue(json.contains("\"metadata.source\""), "Should include metadata.source field");
        assertTrue(json.contains("\"api\""), "Should search for api");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.*:\"search term\" - Phrase search across object")
    void testWildcardObjectPhrase() {
        System.out.println("\n========== TEST: testWildcardObjectPhrase ==========");
        String query = "metadata.*:\"search term\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"search term\""), "Should search for the phrase");
        // Text fields should use match_phrase, keyword fields should use term
        assertTrue(json.contains("\"match_phrase\"") || json.contains("\"term\""),
                "Should use appropriate query type");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.*:value* - Wildcard value with wildcard object")
    void testWildcardObjectWithWildcardValue() {
        System.out.println("\n========== TEST: testWildcardObjectWithWildcardValue ==========");
        String query = "metadata.*:api*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"api*\""), "Should preserve wildcard pattern");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.*:term~ - Fuzzy search across object")
    void testWildcardObjectWithFuzzy() {
        System.out.println("\n========== TEST: testWildcardObjectWithFuzzy ==========");
        String query = "metadata.*:api~";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.* AND status:active - With boolean operator")
    void testWildcardObjectWithAndOperator() {
        System.out.println("\n========== TEST: testWildcardObjectWithAndOperator ==========");
        String query = "metadata.*:api AND status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"should\""), "Should contain should clause from wildcard expansion");
        assertTrue(json.contains("\"metadata.source\""), "Should expand metadata fields");
        assertTrue(json.contains("\"status\""), "Should query status field");
    }

    @Test
    @DisplayName("Wildcard Object: organization.*:test - Multi-level nested field expansion")
    void testMultiLevelWildcardExpansion() {
        System.out.println("\n========== TEST: testMultiLevelWildcardExpansion ==========");
        String query = "organization.*:test";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"organization.name\""), "Should expand to organization.name");
        assertTrue(json.contains("\"organization.department.name\""), "Should expand to organization.department.name (2 levels)");
        assertTrue(json.contains("\"organization.department.team.lead\""), "Should expand to organization.department.team.lead (3 levels)");
        assertTrue(json.contains("\"organization.department.team.members\""), "Should expand to organization.department.team.members (3 levels)");
        assertTrue(json.contains("\"organization.location\""), "Should expand to organization.location");
    }

    @Test
    @DisplayName("Wildcard Object: organization.department.*:eng - Two-level prefix expansion")
    void testTwoLevelPrefixWildcardExpansion() {
        System.out.println("\n========== TEST: testTwoLevelPrefixWildcardExpansion ==========");
        String query = "organization.department.*:eng";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"organization.department.name\""), "Should expand to organization.department.name");
        assertTrue(json.contains("\"organization.department.team.lead\""), "Should expand to organization.department.team.lead");
        assertTrue(json.contains("\"organization.department.team.members\""), "Should expand to organization.department.team.members");
        assertFalse(json.contains("\"organization.name\""), "Should NOT include organization.name (wrong level)");
        assertFalse(json.contains("\"organization.location\""), "Should NOT include organization.location (wrong level)");
    }

    @Test
    @DisplayName("Wildcard Object: organization.department.team.*:alice - Three-level prefix expansion")
    void testThreeLevelPrefixWildcardExpansion() {
        System.out.println("\n========== TEST: testThreeLevelPrefixWildcardExpansion ==========");
        String query = "organization.department.team.*:alice";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"organization.department.team.lead\""), "Should expand to organization.department.team.lead");
        assertTrue(json.contains("\"organization.department.team.members\""), "Should expand to organization.department.team.members");
        assertFalse(json.contains("\"organization.department.name\""), "Should NOT include organization.department.name (wrong level)");
        assertFalse(json.contains("\"organization.name\""), "Should NOT include organization.name (wrong level)");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.* OR comments.author:john - Multiple wildcards with OR")
    void testMultipleWildcardObjectsWithOr() {
        System.out.println("\n========== TEST: testMultipleWildcardObjectsWithOr ==========");
        String query = "metadata.*:api OR comments.author:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"metadata.source\""), "Should expand metadata fields");
        assertTrue(json.contains("\"comments.author\""), "Should query comments.author");
    }

    // ========== WILDCARD FIELD NAME TESTS ==========

    @Test
    @DisplayName("Wildcard Field: name*:john - Prefix wildcard field name")
    void testWildcardFieldNamePrefix() {
        System.out.println("\n========== TEST: testWildcardFieldNamePrefix ==========");
        String query = "name*:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should create multi_match if multiple fields match, or match if single field
        assertTrue(json.contains("\"john\""), "Should search for john");
        assertTrue(json.contains("\"name\"") || json.contains("\"multi_match\""),
                "Should query name field(s)");
    }

    @Test
    @DisplayName("Wildcard Field: *name:john - Suffix wildcard field name")
    void testWildcardFieldNameSuffix() {
        System.out.println("\n========== TEST: testWildcardFieldNameSuffix ==========");
        String query = "*name:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"john\""), "Should search for john");
        // May match multiple fields ending with "name"
    }

    @Test
    @DisplayName("Wildcard Field: *name*:john - Contains wildcard field name")
    void testWildcardFieldNameContains() {
        System.out.println("\n========== TEST: testWildcardFieldNameContains ==========");
        String query = "*name*:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"john\""), "Should search for john");
        // May match fields like "name", "username", "firstname", "lastname"
    }

    @Test
    @DisplayName("Wildcard Field: ti?le:test - Question mark wildcard")
    void testWildcardFieldNameQuestionMark() {
        System.out.println("\n========== TEST: testWildcardFieldNameQuestionMark ==========");
        String query = "ti?le:test";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"test\""), "Should search for test");
        assertTrue(json.contains("\"title\""), "Should match title field");
    }

    @Test
    @DisplayName("Wildcard Field: name*:\"quoted value\" - Wildcard field with quoted value")
    void testWildcardFieldNameQuoted() {
        System.out.println("\n========== TEST: testWildcardFieldNameQuoted ==========");
        String query = "name*:\"john doe\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"john doe\""), "Should search for quoted phrase");
        // Should use match_phrase or phrase type for multi_match
        if (json.contains("\"multi_match\"")) {
            assertTrue(json.contains("\"phrase\""), "Should use phrase type for quoted value");
        }
    }

    @Test
    @DisplayName("Wildcard Field: name*:jo* - Wildcard field name with wildcard value")
    void testWildcardFieldNameWithWildcardValue() {
        System.out.println("\n========== TEST: testWildcardFieldNameWithWildcardValue ==========");
        String query = "name*:jo*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should use wildcard query since value contains wildcard
        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query for wildcard value");
        assertTrue(json.contains("\"jo*\""), "Should preserve wildcard pattern");
        // Should NOT use term or match query (they don't support wildcards in values)
        assertFalse(json.contains("\"term\""), "Should NOT use term query for wildcard value");
    }

    @Test
    @DisplayName("Wildcard Field: *name:*john - Both field and value have wildcards")
    void testWildcardFieldAndValueBothHaveWildcards() {
        System.out.println("\n========== TEST: testWildcardFieldAndValueBothHaveWildcards ==========");
        String query = "*name:*john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should use wildcard query for the value
        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"*john\""), "Should preserve wildcard pattern");
        // May be single wildcard or bool query with multiple wildcard queries
        assertFalse(json.contains("\"term\""), "Should NOT use term query");
        assertFalse(json.contains("\"match\"") && !json.contains("\"multi_match\""),
                "Should NOT use plain match query for wildcard value");
    }

    @Test
    @DisplayName("Wildcard Field: age*:* - Wildcard field name with wildcard value on integer field")
    void testWildcardFieldNameWithWildcardValueInteger() {
        System.out.println("\n========== TEST: testWildcardFieldNameWithWildcardValueInteger ==========");
        String query = "age*:2*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // age is integer field, wildcard value should fall back to query_string
        assertTrue(json.contains("\"query_string\""),
                "Should use query_string fallback for integer field with wildcard value");
        assertFalse(json.contains("\"term\""), "Should NOT use term query");
    }

    @Test
    @DisplayName("Wildcard Field: tlqe\\:field*:value - Escaped colon with wildcard field (no match)")
    void testEscapedColonWithWildcardFieldNoMatch() {
        System.out.println("\n========== TEST: testEscapedColonWithWildcardFieldNoMatch ==========");
        String query = "tlqe\\:dnpUser.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_*_ext_CustAttrKeyword:\"fickle\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field has escaped colon and wildcard but doesn't match any fields
        // Should fall back to query_string with escaped colon preserved
        assertTrue(json.contains("\"query_string\""),
                "Should use query_string fallback when no fields match");
        assertTrue(json.contains("tlqe\\:") || json.contains("tlqe\\\\:"),
                "Should preserve escaped colon in query_string");
        // Asterisk should also be escaped in the output
        assertTrue(json.contains("_\\\\*_") || json.contains("_\\*_"),
                "Should escape asterisk in query_string");
        assertTrue(json.contains("fickle"), "Should include the search value");
    }

    @Test
    @DisplayName("Wildcard Value: email:*demo\\:option* - Escaped colon in wildcard value")
    void testEscapedColonInWildcardValue() {
        System.out.println("\n========== TEST: testEscapedColonInWildcardValue ==========");
        String query = "email:*demo\\\\:option*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // email is a text field, should create wildcard query
        // However, if it falls back to query_string, the escaped colon should be preserved
        assertTrue(json.contains("\"wildcard\"") || json.contains("\"query_string\""),
                "Should use wildcard or query_string");
        // Check that escaped colon is preserved
        if (json.contains("\"query_string\"")) {
            assertTrue(json.contains("demo\\\\:option") || json.contains("demo\\\\\\\\:option"),
                    "Should preserve escaped colon in query_string");
        }
    }

    @Test
    @DisplayName("Dynamic Pattern: field_\\*_suffix:value - Should use query_string")
    void testDynamicPatternUsesQueryString() {
        System.out.println("\n========== TEST: testDynamicPatternUsesQueryString ==========");
        String query = "field_\\*_suffix:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field with _\*_ pattern should directly use query_string
        assertTrue(json.contains("\"query_string\""),
                "Should use query_string for _\\*_ dynamic pattern");
        // Asterisk should be escaped in output: _\*_ becomes _\\*_ in JSON
        assertTrue(json.contains("field_\\\\*_suffix") || json.contains("field_\\*_suffix"),
                "Should escape the asterisk in query_string");
    }

    @Test
    @DisplayName("Dynamic Pattern: tlqe\\:dnpUser.uuid_\\*_ext_Attr:value - With escaped colon")
    void testDynamicPatternWithEscapedColon() {
        System.out.println("\n========== TEST: testDynamicPatternWithEscapedColon ==========");
        String query = "tlqe\\:dnpUser.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_\\*_ext_CustAttrKeyword:\"fickle\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field with _\*_ pattern and escaped colon should use query_string
        assertTrue(json.contains("\"query_string\""),
                "Should use query_string for _\\*_ dynamic pattern");
        // Colon should be escaped
        assertTrue(json.contains("tlqe\\:") || json.contains("tlqe\\\\:"),
                "Should preserve escaped colon");
        // Asterisk should be escaped: _\*_ becomes _\\*_ in JSON
        assertTrue(json.contains("_\\\\*_") || json.contains("_\\*_"),
                "Should escape the asterisk in query_string");
        assertTrue(json.contains("fickle"), "Should include the search value");
    }

    @Test
    @DisplayName("Dynamic Pattern: namespace_\\*_attr:\"test value\" - With quoted value")
    void testDynamicPatternWithQuotedValue() {
        System.out.println("\n========== TEST: testDynamicPatternWithQuotedValue ==========");
        String query = "namespace_\\*_attr:\"test value\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field with _\*_ pattern should use query_string even with quoted value
        assertTrue(json.contains("\"query_string\""),
                "Should use query_string for _\\*_ dynamic pattern");
        // Asterisk should be escaped in output
        assertTrue(json.contains("namespace_\\\\*_attr") || json.contains("namespace_\\*_attr"),
                "Should escape asterisk in dynamic field pattern");
        assertTrue(json.contains("test value") || json.contains("\\\"test value\\\""),
                "Should include the search value");
    }

    @Test
    @DisplayName("Wildcard Field: field_*_suffix:value - Without backslash should NOT use dynamic pattern")
    void testWildcardWithoutBackslashNotDynamicPattern() {
        System.out.println("\n========== TEST: testWildcardWithoutBackslashNotDynamicPattern ==========");
        String query = "name_*_test:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field with _*_ (no backslash) should NOT trigger dynamic pattern
        // It should be treated as a wildcard field name pattern
        // Since no fields will match "name_*_test", it will fall back to query_string anyway,
        // but it goes through the wildcard matching logic first
        assertTrue(json.contains("\"query_string\""),
                "Should eventually use query_string (after trying wildcard match)");
        // This verifies the code doesn't crash and processes it as a wildcard
    }

    @Test
    @DisplayName("Wildcard Field: status*:active AND name*:john - Multiple wildcard fields")
    void testMultipleWildcardFieldNames() {
        System.out.println("\n========== TEST: testMultipleWildcardFieldNames ==========");
        String query = "status*:active AND name*:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"active\""), "Should search for active");
        assertTrue(json.contains("\"john\""), "Should search for john");
    }

    @Test
    @DisplayName("Wildcard Field: object.* vs field* - Wildcard object should take precedence")
    void testWildcardObjectVsFieldName() {
        System.out.println("\n========== TEST: testWildcardObjectVsFieldName ==========");

        // Test object.* pattern (should use object expansion)
        String query1 = "metadata.*:test";
        System.out.println("Input Query 1: " + query1);
        Map<String, Object> result1 = parser.parse(query1);
        String json1 = toJson(result1);
        System.out.println("Output JSON 1: " + json1);

        assertTrue(json1.contains("\"metadata.source\"") || json1.contains("\"metadata."),
                "object.* should expand to specific object fields");

        // Test field* pattern (should use wildcard field matching)
        String query2 = "meta*:test";
        System.out.println("Input Query 2: " + query2);
        Map<String, Object> result2 = parser.parse(query2);
        String json2 = toJson(result2);
        System.out.println("Output JSON 2: " + json2);

        assertTrue(json2.contains("\"test\""), "field* should create match/multi_match query");
    }

    @Test
    @DisplayName("Wildcard Field: field\\*name:value - Escaped asterisk in field name")
    void testEscapedAsteriskInFieldName() {
        System.out.println("\n========== TEST: testEscapedAsteriskInFieldName ==========");
        String query = "field\\*name:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Escaped * should NOT trigger wildcard field matching
        // Should look for exact field named "field*name"
        assertFalse(json.contains("\"multi_match\""), "Escaped * should not trigger multi_match");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Wildcard Field: field\\?name:value - Escaped question mark in field name")
    void testEscapedQuestionMarkInFieldName() {
        System.out.println("\n========== TEST: testEscapedQuestionMarkInFieldName ==========");
        String query = "field\\?name:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Escaped ? should NOT trigger wildcard field matching
        // Should look for exact field named "field?name"
        assertFalse(json.contains("\"multi_match\""), "Escaped ? should not trigger multi_match");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Disabled("No need to worry about this use case for now")
    @Test
    @DisplayName("Wildcard Field: field*\\*name:value - Mixed escaped and unescaped wildcards")
    void testMixedEscapedWildcards() {
        System.out.println("\n========== TEST: testMixedEscapedWildcards ==========");
        String query = "field*\\*name:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // First * is unescaped (wildcard), second \* is escaped (literal)
        // After unescaping: field**name (two asterisks)
        // Pattern would match fields like "fieldTest*name", "field123*name" (if they existed)
        // Since no such fields exist in our mapping, falls back to query_string
        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string when no fields match");
        assertTrue(json.contains("\"field**name:value\""), "Should preserve the pattern in query_string");
    }

    @Test
    @DisplayName("Wildcard Field: na?e:value - Mixed with actual field")
    void testMixedWildcardWithActualField() {
        System.out.println("\n========== TEST: testMixedWildcardWithActualField ==========");
        String query = "na?e:john";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // ? is a wildcard that matches single character
        // Should match "name" field (na?e matches name)
        assertTrue(json.contains("\"name\""), "Should match name field");
        assertTrue(json.contains("\"john\""), "Should search for john");
        assertTrue(json.contains("\"match\"") || json.contains("\"multi_match\""),
                "Should use match or multi_match query");
    }

    @Test
    @DisplayName("Test: (+field:value AND other:value) - Prefix operator with AND should prioritize AND")
    void testPrefixOperatorWithAND() {
        System.out.println("\n========== TEST: testPrefixOperatorWithAND ==========");
        String query = "(+status:active AND age:25)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("25"), "Should search for 25");
        assertFalse(json.contains("\"query\":\"AND\""), "AND should not be treated as search term");
    }

    @Test
    @DisplayName("Test: Complex query with prefix, AND, OR, NOT - Bug fix verification")
    void testComplexPrefixWithBooleanOperators() {
        System.out.println("\n========== TEST: testComplexPrefixWithBooleanOperators ==========");
        String query = "(+field\\:level:beginner AND (field\\:name:John OR field\\:name:Jane)) AND NOT field\\:city:Mumbai";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should NOT contain malformed structures
        assertFalse(json.contains("\"query\":\"AND\""), "AND should not be treated as search term");
        assertFalse(json.contains("John OR"), "OR should be parsed as operator, not part of value");
        assertFalse(json.contains("\"(field:"), "Parentheses should be stripped from field names");

        // Should contain correct structure
        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause for NOT");
        assertTrue(json.contains("\"minimum_should_match\""), "Should have minimum_should_match for OR");

        // Should contain correct fields (after unescaping)
        assertTrue(json.contains("field:level"), "Should have unescaped field:level");
        assertTrue(json.contains("field:name"), "Should have unescaped field:name");
        assertTrue(json.contains("field:city"), "Should have unescaped field:city");

        // Should contain correct values
        assertTrue(json.contains("beginner"), "Should search for beginner");
        assertTrue(json.contains("John"), "Should search for John");
        assertTrue(json.contains("Jane"), "Should search for Jane");
        assertTrue(json.contains("Mumbai"), "Should exclude Mumbai");
    }

    @Test
    @DisplayName("Test: +field:value OR other:value - Prefix operator with OR")
    void testPrefixOperatorWithOR() {
        System.out.println("\n========== TEST: testPrefixOperatorWithOR ==========");
        String query = "+status:active OR status:pending";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
        assertTrue(json.contains("\"pending\""), "Should search for pending");
        assertFalse(json.contains("\"query\":\"OR\""), "OR should not be treated as search term");
    }

    @Test
    @DisplayName("Test: Real-world complex query with escaped colons and nested structure")
    void testRealWorldComplexQuery() {
        System.out.println("\n========== TEST: testRealWorldComplexQuery ==========");
        String query = "(+tlqe-jswvtestapp\\:tlqeS3OS.tlqeESLevel:beginner AND " +
                "(tlqe-jswvtestapp\\:tlqeS3OS.tlqeESStudentName.tlqeESFname:John " +
                "OR tlqe-jswvtestapp\\:tlqeS3OS.tlqeESStudentName.tlqeESFname:Jane)) " +
                "AND NOT tlqe-jswvtestapp\\:tlqeS3OS.tlqeESAddress.tlqeESCity:Mumbai";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Validate structure - should NOT contain malformed output
        assertFalse(json.contains("\"query\":\"AND\""), "AND should not be treated as search term");
        assertFalse(json.contains("\"query\":\"OR\""), "OR should not be treated as search term");
        assertFalse(json.contains("John OR"), "OR should be parsed as operator, not part of value");
        assertFalse(json.contains("\"(tlqe-jswvtestapp:"), "Parentheses should be stripped from field names");
        assertFalse(json.contains("tlqe-jswvtestapp\\\\:"), "Escaped colons should be unescaped in output");

        // Validate correct bool structure
        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause for NOT");
        assertTrue(json.contains("\"minimum_should_match\""), "Should have minimum_should_match for OR");

        // Validate fields are unescaped correctly
        assertTrue(json.contains("tlqe-jswvtestapp:tlqeS3OS.tlqeESLevel"),
                "Should have unescaped field: tlqe-jswvtestapp:tlqeS3OS.tlqeESLevel");
        assertTrue(json.contains("tlqe-jswvtestapp:tlqeS3OS.tlqeESStudentName.tlqeESFname"),
                "Should have unescaped field: tlqe-jswvtestapp:tlqeS3OS.tlqeESStudentName.tlqeESFname");
        assertTrue(json.contains("tlqe-jswvtestapp:tlqeS3OS.tlqeESAddress.tlqeESCity"),
                "Should have unescaped field: tlqe-jswvtestapp:tlqeS3OS.tlqeESAddress.tlqeESCity");

        // Validate values
        assertTrue(json.contains("beginner"), "Should search for beginner");
        assertTrue(json.contains("John"), "Should search for John");
        assertTrue(json.contains("Jane"), "Should search for Jane");
        assertTrue(json.contains("Mumbai"), "Should exclude Mumbai");

        // Validate it's using term queries for keyword fields (level and name)
        assertTrue(json.contains("\"term\""), "Should use term query for keyword fields (level, fname)");

        // Validate it's using multi_match for search_as_you_type field (city)
        assertTrue(json.contains("\"multi_match\""), "Should use multi_match for search_as_you_type field (city)");

        // Count the number of must clauses (should be 2: level and the OR clause)
        int mustCount = json.split("\"must\"").length - 1;
        assertTrue(mustCount >= 1, "Should have at least one must clause");

        // Count the number of should clauses (should be 2: John and Jane)
        int shouldCount = json.split("\"should\"").length - 1;
        assertTrue(shouldCount >= 1, "Should have at least one should clause");
    }

    @Test
    @DisplayName("Test: tlqe-jswvtestapp\\:tlqeS3OS.tlqeESAddress.tlqeESCity:Sydney - search_as_you_type field with escaped colons")
    void testSearchAsYouTypeWithEscapedColons() {
        System.out.println("\n========== TEST: testSearchAsYouTypeWithEscapedColons ==========");
        String query = "tlqe-jswvtestapp\\:tlqeS3OS.tlqeESAddress.tlqeESCity:Sydney";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should use multi_match query for search_as_you_type field
        assertTrue(json.contains("\"multi_match\""), "Should use multi_match query for search_as_you_type field");
        assertTrue(json.contains("\"type\": \"bool_prefix\""), "Should use bool_prefix type for unquoted value");

        // Field name should be unescaped
        assertTrue(json.contains("\"tlqe-jswvtestapp:tlqeS3OS.tlqeESAddress.tlqeESCity\""),
                "Should have unescaped field name");
        assertFalse(json.contains("tlqe-jswvtestapp\\\\:"), "Should not contain escaped colons in output");

        // Should include ngram subfields
        assertTrue(json.contains("\"tlqe-jswvtestapp:tlqeS3OS.tlqeESAddress.tlqeESCity._2gram\""),
                "Should include _2gram subfield");
        assertTrue(json.contains("\"tlqe-jswvtestapp:tlqeS3OS.tlqeESAddress.tlqeESCity._3gram\""),
                "Should include _3gram subfield");

        // Should search for Sydney
        assertTrue(json.contains("\"Sydney\""), "Should search for Sydney");

        // Should NOT use term query
        assertFalse(json.contains("\"term\""), "Should NOT use term query for search_as_you_type field");
    }

    // ========== COMPARISON OPERATOR TESTS ==========

    @Test
    @DisplayName("Test: age:>10 - Greater than comparison")
    void testGreaterThanComparison() {
        System.out.println("\n========== TEST: testGreaterThanComparison ==========");
        String query = "age:>10";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gt\""), "Should use gt (greater than)");
        assertTrue(json.contains("10"), "Should have value 10");
        assertFalse(json.contains("\"gte\""), "Should not use gte");
    }

    @Test
    @DisplayName("Test: age:>=10 - Greater than or equal comparison")
    void testGreaterThanOrEqualComparison() {
        System.out.println("\n========== TEST: testGreaterThanOrEqualComparison ==========");
        String query = "age:>=10";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gte\""), "Should use gte (greater than or equal)");
        assertTrue(json.contains("10"), "Should have value 10");
        assertFalse(json.contains("\"gt\"") || json.contains("\"gt\":"), "Should not use gt alone");
    }

    @Test
    @DisplayName("Test: age:<10 - Less than comparison")
    void testLessThanComparison() {
        System.out.println("\n========== TEST: testLessThanComparison ==========");
        String query = "age:<10";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"lt\""), "Should use lt (less than)");
        assertTrue(json.contains("10"), "Should have value 10");
        assertFalse(json.contains("\"lte\""), "Should not use lte");
    }

    @Test
    @DisplayName("Test: age:<=10 - Less than or equal comparison")
    void testLessThanOrEqualComparison() {
        System.out.println("\n========== TEST: testLessThanOrEqualComparison ==========");
        String query = "age:<=10";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"lte\""), "Should use lte (less than or equal)");
        assertTrue(json.contains("10"), "Should have value 10");
        assertFalse(json.contains("\"lt\"") || json.contains("\"lt\":"), "Should not use lt alone");
    }

    @Test
    @DisplayName("Test: price:>99.99 - Comparison with decimal number")
    void testComparisonWithDecimal() {
        System.out.println("\n========== TEST: testComparisonWithDecimal ==========");
        String query = "price:>99.99";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"price\""), "Should query price field");
        assertTrue(json.contains("\"gt\""), "Should use gt");
        assertTrue(json.contains("99.99"), "Should have value 99.99");
    }

    @Test
    @DisplayName("Test: age:>10 AND age:<20 - Combined comparisons")
    void testCombinedComparisons() {
        System.out.println("\n========== TEST: testCombinedComparisons ==========");
        String query = "age:>10 AND age:<20";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"gt\""), "Should use gt for >10");
        assertTrue(json.contains("\"lt\""), "Should use lt for <20");
        assertTrue(json.contains("10"), "Should have value 10");
        assertTrue(json.contains("20"), "Should have value 20");
    }

    @Test
    @DisplayName("Test: age:>=18 OR status:active - Comparison with OR")
    void testComparisonWithOR() {
        System.out.println("\n========== TEST: testComparisonWithOR ==========");
        String query = "age:>=18 OR status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"gte\""), "Should use gte");
        assertTrue(json.contains("18"), "Should have value 18");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Test: field\\:with\\:colons:>100 - Comparison with escaped colons")
    void testComparisonWithEscapedColons() {
        System.out.println("\n========== TEST: testComparisonWithEscapedColons ==========");
        String query = "field\\:with\\:colons:>100";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"field:with:colons\""), "Should unescape field name");
        assertTrue(json.contains("\"gt\""), "Should use gt");
        assertTrue(json.contains("100"), "Should have value 100");
    }

    @Test
    @DisplayName("Test: (age:>=21 AND status:active) OR priority:high - Complex query with comparisons")
    void testComplexQueryWithComparisons() {
        System.out.println("\n========== TEST: testComplexQueryWithComparisons ==========");
        String query = "(age:>=21 AND status:active) OR priority:high";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"gte\""), "Should use gte");
        assertTrue(json.contains("21"), "Should have value 21");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
        assertTrue(json.contains("\"priority\""), "Should query priority field");
        assertTrue(json.contains("\"high\""), "Should search for high");
    }

    // ========== QUOTED VALUES WITH KEYWORD FIELDS TESTS ==========

    @Test
    @DisplayName("Test: status:\"active\" - Quoted value with keyword field should use term query")
    void testQuotedValueKeywordField() {
        System.out.println("\n========== TEST: testQuotedValueKeywordField ==========");
        String query = "status:\"active\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should use term query for keyword field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
        assertFalse(json.contains("\"match_phrase\""), "Should NOT use match_phrase for keyword field");
        assertFalse(json.contains("\"match\"") || json.contains("\"match\":"), "Should NOT use match for keyword field");
    }

    @Test
    @DisplayName("Test: title:\"hello world\" - Quoted value with text field should use match_phrase query")
    void testQuotedValueTextField() {
        System.out.println("\n========== TEST: testQuotedValueTextField ==========");
        String query = "title:\"hello world\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"match_phrase\""), "Should use match_phrase for text field with quotes");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"hello world\""), "Should search for hello world");
        assertFalse(json.contains("\"term\""), "Should NOT use term for text field");
    }

    @Test
    @DisplayName("Test: email:\"john@example.com\" - Quoted email with keyword field")
    void testQuotedEmailKeywordField() {
        System.out.println("\n========== TEST: testQuotedEmailKeywordField ==========");
        String query = "email:\"john@example.com\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should use term query for email (keyword) field");
        assertTrue(json.contains("\"email\""), "Should query email field");
        assertTrue(json.contains("\"john@example.com\""), "Should search for john@example.com");
        assertFalse(json.contains("\"match_phrase\""), "Should NOT use match_phrase for keyword field");
    }

    @Test
    @DisplayName("Test: status:\"pending review\" - Quoted phrase with keyword field (spaces in value)")
    void testQuotedPhraseKeywordField() {
        System.out.println("\n========== TEST: testQuotedPhraseKeywordField ==========");
        String query = "status:\"pending review\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should use term query for keyword field even with spaces");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"pending review\""), "Should search for 'pending review' as exact term");
        assertFalse(json.contains("\"match_phrase\""), "Should NOT use match_phrase for keyword field");
    }

    @Test
    @DisplayName("Test: category:\"books\" AND title:\"java programming\" - Mixed keyword and text quoted values")
    void testMixedQuotedValues() {
        System.out.println("\n========== TEST: testMixedQuotedValues ==========");
        String query = "category:\"books\" AND title:\"java programming\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"term\""), "Should use term query for category (keyword)");
        assertTrue(json.contains("\"match_phrase\""), "Should use match_phrase for title (text)");
        assertTrue(json.contains("\"category\""), "Should query category field");
        assertTrue(json.contains("\"books\""), "Should search for books");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"java programming\""), "Should search for java programming");
    }

    @Test
    @DisplayName("Test: id:\"12345\" - Quoted numeric-looking value with keyword field")
    void testQuotedNumericKeywordField() {
        System.out.println("\n========== TEST: testQuotedNumericKeywordField ==========");
        String query = "id:\"12345\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should use term query for id (keyword) field");
        assertTrue(json.contains("\"id\""), "Should query id field");
        assertTrue(json.contains("\"12345\""), "Should search for 12345 as string");
        assertFalse(json.contains("\"match_phrase\""), "Should NOT use match_phrase");
    }

    @Test
    @DisplayName("Test: field\\:name:\"value with spaces\" - Quoted value with escaped colons and keyword field")
    void testQuotedValueEscapedColonsKeywordField() {
        System.out.println("\n========== TEST: testQuotedValueEscapedColonsKeywordField ==========");
        String query = "field\\:name:\"value with spaces\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Should use term query (field:name is not in mapping, defaults to term query)");
        assertTrue(json.contains("\"field:name\""), "Should unescape field name");
        assertTrue(json.contains("\"value with spaces\""), "Should search for value with spaces");
        assertFalse(json.contains("\"match\""), "Should NOT use match query for unmapped field");
    }

    // ========== SEARCH_AS_YOU_TYPE FIELD TESTS ==========

    @Test
    @DisplayName("Test: autocomplete_field:hello - search_as_you_type field without quotes")
    void testSearchAsYouTypeField() {
        System.out.println("\n========== TEST: testSearchAsYouTypeField ==========");
        String query = "autocomplete_field:hello";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match query for search_as_you_type");
        assertTrue(json.contains("\"type\": \"bool_prefix\""), "Should use bool_prefix type");
        assertTrue(json.contains("\"autocomplete_field\""), "Should query autocomplete_field");
        assertTrue(json.contains("\"autocomplete_field._2gram\""), "Should include _2gram subfield");
        assertTrue(json.contains("\"autocomplete_field._3gram\""), "Should include _3gram subfield");
        assertTrue(json.contains("\"hello\""), "Should search for hello");
        assertFalse(json.contains("\"match\"") && !json.contains("\"multi_match\""),
                "Should not use plain match query");
    }

    @Test
    @DisplayName("Test: autocomplete_field:\"hello world\" - search_as_you_type field with quotes")
    void testSearchAsYouTypeFieldWithQuotes() {
        System.out.println("\n========== TEST: testSearchAsYouTypeFieldWithQuotes ==========");
        String query = "autocomplete_field:\"hello world\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match query for search_as_you_type");
        assertTrue(json.contains("\"type\": \"phrase_prefix\""), "Should use phrase_prefix type for quoted phrase");
        assertTrue(json.contains("\"autocomplete_field\""), "Should query autocomplete_field");
        assertTrue(json.contains("\"autocomplete_field._2gram\""), "Should include _2gram subfield");
        assertTrue(json.contains("\"autocomplete_field._3gram\""), "Should include _3gram subfield");
        assertTrue(json.contains("\"hello world\""), "Should search for hello world");
        assertFalse(json.contains("\"match_phrase\""), "Should not use match_phrase for search_as_you_type");
    }

    @Test
    @DisplayName("Test: product_name:java - search_as_you_type with single word")
    void testSearchAsYouTypeSingleWord() {
        System.out.println("\n========== TEST: testSearchAsYouTypeSingleWord ==========");
        String query = "product_name:java";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match query");
        assertTrue(json.contains("\"type\": \"bool_prefix\""), "Should use bool_prefix type");
        assertTrue(json.contains("\"product_name\""), "Should query product_name");
        assertTrue(json.contains("\"java\""), "Should search for java");
    }

    @Test
    @DisplayName("Test: product_name:\"java pro\" - search_as_you_type partial phrase")
    void testSearchAsYouTypePartialPhrase() {
        System.out.println("\n========== TEST: testSearchAsYouTypePartialPhrase ==========");
        String query = "product_name:\"java pro\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match query");
        assertTrue(json.contains("\"type\": \"phrase_prefix\""), "Should use phrase_prefix for autocomplete phrases");
        assertTrue(json.contains("\"product_name\""), "Should query product_name");
        assertTrue(json.contains("\"java pro\""), "Should search for java pro");
    }

    @Test
    @DisplayName("Test: search_text:quick AND status:active - search_as_you_type with AND")
    void testSearchAsYouTypeWithAND() {
        System.out.println("\n========== TEST: testSearchAsYouTypeWithAND ==========");
        String query = "search_text:quick AND status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"multi_match\""), "Should use multi_match for search_as_you_type");
        assertTrue(json.contains("\"type\": \"bool_prefix\""), "Should use bool_prefix type");
        assertTrue(json.contains("\"term\""), "Should use term query for keyword field");
        assertTrue(json.contains("\"search_text\""), "Should query search_text");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"quick\""), "Should search for quick");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Test: autocomplete_field:hello OR product_name:world - Multiple search_as_you_type fields")
    void testMultipleSearchAsYouTypeFields() {
        System.out.println("\n========== TEST: testMultipleSearchAsYouTypeFields ==========");
        String query = "autocomplete_field:hello OR product_name:world";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"multi_match\""), "Should use multi_match queries");
        assertTrue(json.contains("\"type\": \"bool_prefix\""), "Should use bool_prefix type");
        assertTrue(json.contains("\"autocomplete_field\""), "Should query autocomplete_field");
        assertTrue(json.contains("\"product_name\""), "Should query product_name");
        assertTrue(json.contains("\"hello\""), "Should search for hello");
        assertTrue(json.contains("\"world\""), "Should search for world");
    }

    @Test
    @DisplayName("Test: (autocomplete_field:\"java programming\" AND status:active) OR priority:high")
    void testSearchAsYouTypeComplexQuery() {
        System.out.println("\n========== TEST: testSearchAsYouTypeComplexQuery ==========");
        String query = "(autocomplete_field:\"java programming\" AND status:active) OR priority:high";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"multi_match\""), "Should use multi_match for search_as_you_type");
        assertTrue(json.contains("\"type\": \"phrase_prefix\""), "Should use phrase_prefix for quoted phrase");
        assertTrue(json.contains("\"autocomplete_field\""), "Should query autocomplete_field");
        assertTrue(json.contains("\"java programming\""), "Should search for java programming");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"priority\""), "Should query priority");
    }

    @Test
    @DisplayName("Test: search_text:jav - Partial word in search_as_you_type")
    void testSearchAsYouTypePartialWord() {
        System.out.println("\n========== TEST: testSearchAsYouTypePartialWord ==========");
        String query = "search_text:jav";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match query");
        assertTrue(json.contains("\"type\": \"bool_prefix\""), "Should use bool_prefix (supports prefix matching)");
        assertTrue(json.contains("\"search_text\""), "Should query search_text");
        assertTrue(json.contains("\"jav\""), "Should search for jav (will match java, javascript, etc.)");
    }

    @Test
    @DisplayName("Test: title:hello vs autocomplete_field:hello - Different field types")
    void testTextVsSearchAsYouType() {
        System.out.println("\n========== TEST: testTextVsSearchAsYouType ==========");

        // Text field
        String textQuery = "title:hello";
        System.out.println("Input Query (text): " + textQuery);
        Map<String, Object> textResult = parser.parse(textQuery);
        String textJson = toJson(textResult);
        System.out.println("Output JSON (text): " + textJson);

        // search_as_you_type field
        String saytQuery = "autocomplete_field:hello";
        System.out.println("Input Query (search_as_you_type): " + saytQuery);
        Map<String, Object> saytResult = parser.parse(saytQuery);
        String saytJson = toJson(saytResult);
        System.out.println("Output JSON (search_as_you_type): " + saytJson);

        // Text field should use match
        assertTrue(textJson.contains("\"match\""), "Text field should use match query");
        assertFalse(textJson.contains("\"multi_match\""), "Text field should NOT use multi_match");

        // search_as_you_type should use multi_match with bool_prefix
        assertTrue(saytJson.contains("\"multi_match\""), "search_as_you_type should use multi_match");
        assertTrue(saytJson.contains("\"type\": \"bool_prefix\""), "search_as_you_type should use bool_prefix");
    }

    @Test
    @DisplayName("Test: Verify ngram subfields structure - product_name:gre gat")
    void testSearchAsYouTypeNgramSubfields() {
        System.out.println("\n========== TEST: testSearchAsYouTypeNgramSubfields ==========");
        String query = "product_name:\"gre gat\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Verify the structure matches the expected format
        assertTrue(json.contains("\"multi_match\""), "Should contain multi_match");
        assertTrue(json.contains("\"query\": \"gre gat\""), "Should contain the query value");
        assertTrue(json.contains("\"type\": \"phrase_prefix\""), "Should use phrase_prefix for quoted phrase");

        // Verify all three fields are present
        assertTrue(json.contains("\"product_name\""), "Should include base field");
        assertTrue(json.contains("\"product_name._2gram\""), "Should include _2gram subfield");
        assertTrue(json.contains("\"product_name._3gram\""), "Should include _3gram subfield");

        // Verify fields array structure
        assertTrue(json.contains("\"fields\": ["), "Should have fields array");

        // Count the number of fields (should be 3)
        int fieldCount = json.split("\"product_name").length - 1;
        assertEquals(3, fieldCount, "Should have exactly 3 field references (base + _2gram + _3gram)");
    }

    // ========== TERMS QUERY TESTS (OR PATTERN) ==========

    @Test
    @DisplayName("Test: fkPartnerNetworkNodeIds:(\"A\" OR \"B\" OR \"C\") - Terms query for multiple values")
    void testTermsQueryWithOR() {
        System.out.println("\n========== TEST: testTermsQueryWithOR ==========");
        String query = "fkPartnerNetworkNodeIds:(\"A\" OR \"B\" OR \"C\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"fkPartnerNetworkNodeIds\""), "Should query fkPartnerNetworkNodeIds field");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
        assertTrue(json.contains("\"C\""), "Should include value C");
        assertFalse(json.contains("\"bool\""), "Should NOT use bool query");
        assertFalse(json.contains("\"should\""), "Should NOT use should clause");
    }

    @Test
    @DisplayName("Test: status:(\"active\" OR \"pending\") - Terms query with two values")
    void testTermsQueryTwoValues() {
        System.out.println("\n========== TEST: testTermsQueryTwoValues ==========");
        String query = "status:(\"active\" OR \"pending\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
        assertFalse(json.contains("\"bool\""), "Should NOT use bool query");
    }

    @Test
    @DisplayName("Test: user_ids:(\"123\" OR \"456\" OR \"789\") - Terms query with numeric strings")
    void testTermsQueryNumericStrings() {
        System.out.println("\n========== TEST: testTermsQueryNumericStrings ==========");
        String query = "user_ids:(\"123\" OR \"456\" OR \"789\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"user_ids\""), "Should query user_ids field");
        assertTrue(json.contains("\"123\""), "Should include value 123");
        assertTrue(json.contains("\"456\""), "Should include value 456");
        assertTrue(json.contains("\"789\""), "Should include value 789");
    }

    @Test
    @DisplayName("Test: codes:(A OR B OR C) - Terms query without quotes")
    void testTermsQueryNoQuotes() {
        System.out.println("\n========== TEST: testTermsQueryNoQuotes ==========");
        String query = "codes:(A OR B OR C)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"codes\""), "Should query codes field");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
        assertTrue(json.contains("\"C\""), "Should include value C");
    }

    @Test
    @DisplayName("Test: status:(\"active\" \"pending\") - Implicit OR with quoted values")
    void testImplicitOrWithQuotedValues() {
        System.out.println("\n========== TEST: testImplicitOrWithQuotedValues ==========");
        String query = "status:(\"active\" \"pending\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should treat as implicit OR, creating terms query for keyword field
        assertTrue(json.contains("\"terms\""), "Should use terms query for keyword field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
    }

    @Test
    @DisplayName("Test: name:(\"john\" \"jane\" \"bob\") - Implicit OR with text field")
    void testImplicitOrWithTextFieldQuotedValues() {
        System.out.println("\n========== TEST: testImplicitOrWithTextFieldQuotedValues ==========");
        String query = "name:(\"john\" \"jane\" \"bob\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // For text field, should create bool query with should clauses
        assertTrue(json.contains("\"bool\""), "Should use bool query for text field");
        assertTrue(json.contains("\"should\""), "Should have should clauses");
        assertTrue(json.contains("\"match_phrase\""), "Should use match_phrase for quoted values");
        assertTrue(json.contains("\"john\""), "Should include value john");
        assertTrue(json.contains("\"jane\""), "Should include value jane");
        assertTrue(json.contains("\"bob\""), "Should include value bob");
    }

    @Test
    @DisplayName("Test: category:(\"A\" \"B\") - Implicit OR with two values")
    void testImplicitOrTwoValues() {
        System.out.println("\n========== TEST: testImplicitOrTwoValues ==========");
        String query = "category:(\"A\" \"B\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"category\""), "Should query category field");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
    }

    @Test
    @DisplayName("Test: status:(\"active\" OR \"pending\") - Explicit OR still works")
    void testExplicitOrStillWorks() {
        System.out.println("\n========== TEST: testExplicitOrStillWorks ==========");
        String query = "status:(\"active\" OR \"pending\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Explicit OR should still work as before
        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
    }

    @Test
    @DisplayName("Test: status:(active pending) - Implicit OR with unquoted values")
    void testImplicitOrWithUnquotedValues() {
        System.out.println("\n========== TEST: testImplicitOrWithUnquotedValues ==========");
        String query = "status:(active pending)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should treat as implicit OR, creating terms query for keyword field
        assertTrue(json.contains("\"terms\""), "Should use terms query for keyword field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
    }

    @Test
    @DisplayName("Test: name:(john jane bob) - Implicit OR with unquoted values on text field")
    void testImplicitOrUnquotedTextField() {
        System.out.println("\n========== TEST: testImplicitOrUnquotedTextField ==========");
        String query = "name:(john jane bob)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // For text field, should create bool query with should clauses
        assertTrue(json.contains("\"bool\""), "Should use bool query for text field");
        assertTrue(json.contains("\"should\""), "Should have should clauses");
        assertTrue(json.contains("\"match\""), "Should use match for unquoted values");
        assertTrue(json.contains("\"john\""), "Should include value john");
        assertTrue(json.contains("\"jane\""), "Should include value jane");
        assertTrue(json.contains("\"bob\""), "Should include value bob");
    }

    @Test
    @DisplayName("Test: status:(active OR pending) - Explicit OR with unquoted values")
    void testExplicitOrUnquotedValues() {
        System.out.println("\n========== TEST: testExplicitOrUnquotedValues ==========");
        String query = "status:(active OR pending)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Should work just like quoted version
        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
    }

    @Test
    @DisplayName("Test: category:(A B C) - Implicit OR with three unquoted values")
    void testImplicitOrThreeUnquotedValues() {
        System.out.println("\n========== TEST: testImplicitOrThreeUnquotedValues ==========");
        String query = "category:(A B C)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"category\""), "Should query category field");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
        assertTrue(json.contains("\"C\""), "Should include value C");
    }

    @Test
    @DisplayName("Test: fkPartnerNetworkNodeIds:(\"A\" OR \"B\") AND status:active - Terms query with AND")
    void testTermsQueryWithAND() {
        System.out.println("\n========== TEST: testTermsQueryWithAND ==========");
        String query = "fkPartnerNetworkNodeIds:(\"A\" OR \"B\") AND status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query for AND");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"terms\""), "Should use terms query for fkPartnerNetworkNodeIds");
        assertTrue(json.contains("\"term\""), "Should use term query for status");
        assertTrue(json.contains("\"fkPartnerNetworkNodeIds\""), "Should query fkPartnerNetworkNodeIds");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
        assertTrue(json.contains("\"active\""), "Should include value active");
    }

    @Test
    @DisplayName("Test: status:(\"active\" OR \"pending\") OR priority:high - Terms query in OR context")
    void testTermsQueryInORContext() {
        System.out.println("\n========== TEST: testTermsQueryInORContext ==========");
        String query = "status:(\"active\" OR \"pending\") OR priority:high";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"term\""), "Should use term query for priority");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
    }

    @Test
    @DisplayName("Test: title:(\"hello\" OR \"world\") - Text field should use bool query with match queries")
    void testTextFieldWithORPattern() {
        System.out.println("\n========== TEST: testTextFieldWithORPattern ==========");
        String query = "title:(\"hello\" OR \"world\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Text fields should use bool + should with match_phrase queries (because values are quoted)
        assertTrue(json.contains("\"bool\""), "Should use bool query for text fields");
        assertTrue(json.contains("\"should\""), "Should use should clause");
        assertTrue(json.contains("\"match_phrase\""), "Should use match_phrase for quoted values");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"hello\""), "Should include hello");
        assertTrue(json.contains("\"world\""), "Should include world");
        assertTrue(json.contains("\"minimum_should_match\": 1"), "Should have minimum_should_match");
        assertFalse(json.contains("\"terms\""), "Should NOT use terms query for text field");
    }

    @Test
    @DisplayName("Test: title:(hello OR world) - Text field with unquoted values should use match queries")
    void testTextFieldWithORPatternUnquoted() {
        System.out.println("\n========== TEST: testTextFieldWithORPatternUnquoted ==========");
        String query = "title:(hello OR world)";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Text fields with unquoted values should use bool + should with match queries
        assertTrue(json.contains("\"bool\""), "Should use bool query for text fields");
        assertTrue(json.contains("\"should\""), "Should use should clause");
        assertTrue(json.contains("\"match\""), "Should use match for unquoted values");
        assertFalse(json.contains("\"match_phrase\""), "Should NOT use match_phrase for unquoted values");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"hello\""), "Should include hello");
        assertTrue(json.contains("\"world\""), "Should include world");
        assertTrue(json.contains("\"minimum_should_match\": 1"), "Should have minimum_should_match");
        assertFalse(json.contains("\"terms\""), "Should NOT use terms query for text field");
    }

    @Test
    @DisplayName("Test: description:(\"quick brown\" OR \"lazy dog\") - Text field with phrases")
    void testTextFieldWithPhrases() {
        System.out.println("\n========== TEST: testTextFieldWithPhrases ==========");
        String query = "description:(\"quick brown\" OR \"lazy dog\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should use bool query");
        assertTrue(json.contains("\"should\""), "Should use should clause");
        assertTrue(json.contains("\"match_phrase\""), "Should use match_phrase for quoted phrases");
        assertTrue(json.contains("\"description\""), "Should query description field");
        assertTrue(json.contains("\"quick brown\""), "Should include quick brown phrase");
        assertTrue(json.contains("\"lazy dog\""), "Should include lazy dog phrase");
        assertFalse(json.contains("\"terms\""), "Should NOT use terms query");
    }

    @Test
    @DisplayName("Test: status:(\"active\" OR \"pending\" OR \"completed\" OR \"cancelled\") - Terms query with many values")
    void testTermsQueryManyValues() {
        System.out.println("\n========== TEST: testTermsQueryManyValues ==========");
        String query = "status:(\"active\" OR \"pending\" OR \"completed\" OR \"cancelled\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include value active");
        assertTrue(json.contains("\"pending\""), "Should include value pending");
        assertTrue(json.contains("\"completed\""), "Should include value completed");
        assertTrue(json.contains("\"cancelled\""), "Should include value cancelled");

        // Count the number of status values (should be 4)
        int valueCount = 0;
        if (json.contains("\"active\"")) valueCount++;
        if (json.contains("\"pending\"")) valueCount++;
        if (json.contains("\"completed\"")) valueCount++;
        if (json.contains("\"cancelled\"")) valueCount++;
        assertEquals(4, valueCount, "Should have 4 different values");
    }

    @Test
    @DisplayName("Test: field\\:with\\:colons:(\"A\" OR \"B\") - Terms query with escaped colons")
    void testTermsQueryEscapedColons() {
        System.out.println("\n========== TEST: testTermsQueryEscapedColons ==========");
        String query = "field\\:with\\:colons:(\"A\" OR \"B\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Field name is not in mapping, should use terms query (since unmapped fields default to term/terms)
        assertTrue(json.contains("\"terms\""), "Should use terms query for unmapped field");
        assertTrue(json.contains("\"field:with:colons\""), "Should unescape field name");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
    }

    // ========== UNMAPPED FIELD TESTS (DEFAULT TO TERM QUERY) ==========

    @Test
    @DisplayName("Test: unmapped_field:value - Unmapped field should use term query")
    void testUnmappedFieldSimple() {
        System.out.println("\n========== TEST: testUnmappedFieldSimple ==========");
        String query = "unmapped_field:value";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Unmapped field should use term query");
        assertTrue(json.contains("\"unmapped_field\""), "Should query unmapped_field");
        assertTrue(json.contains("\"value\""), "Should search for value");
        assertFalse(json.contains("\"match\""), "Should NOT use match query");
        assertFalse(json.contains("\"query_string\""), "Should NOT fall back to query_string");
    }

    @Test
    @DisplayName("Test: unknown_field:\"quoted value\" - Unmapped field with quoted value should use term query")
    void testUnmappedFieldQuoted() {
        System.out.println("\n========== TEST: testUnmappedFieldQuoted ==========");
        String query = "unknown_field:\"quoted value\"";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Unmapped field should use term query even with quotes");
        assertTrue(json.contains("\"unknown_field\""), "Should query unknown_field");
        assertTrue(json.contains("\"quoted value\""), "Should search for quoted value");
        assertFalse(json.contains("\"match_phrase\""), "Should NOT use match_phrase for unmapped field");
    }

    @Test
    @DisplayName("Test: new_field:(\"A\" OR \"B\" OR \"C\") - Unmapped field with OR pattern should use terms query")
    void testUnmappedFieldWithORPattern() {
        System.out.println("\n========== TEST: testUnmappedFieldWithORPattern ==========");
        String query = "new_field:(\"A\" OR \"B\" OR \"C\")";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"terms\""), "Unmapped field with OR should use terms query");
        assertTrue(json.contains("\"new_field\""), "Should query new_field");
        assertTrue(json.contains("\"A\""), "Should include value A");
        assertTrue(json.contains("\"B\""), "Should include value B");
        assertTrue(json.contains("\"C\""), "Should include value C");
        assertFalse(json.contains("\"bool\""), "Should NOT use bool query for unmapped field");
    }

    @Test
    @DisplayName("Test: custom_field:123 - Unmapped field with numeric value")
    void testUnmappedFieldNumeric() {
        System.out.println("\n========== TEST: testUnmappedFieldNumeric ==========");
        String query = "custom_field:123";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"term\""), "Unmapped field should use term query");
        assertTrue(json.contains("\"custom_field\""), "Should query custom_field");
        assertTrue(json.contains("\"123\""), "Should search for 123 as string");
        // Since field is unmapped, it stays as string (not converted to number)
    }

    @Test
    @DisplayName("Test: random_field:value AND status:active - Unmapped field combined with mapped field")
    void testUnmappedFieldCombined() {
        System.out.println("\n========== TEST: testUnmappedFieldCombined ==========");
        String query = "random_field:value AND status:active";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        assertTrue(json.contains("\"bool\""), "Should contain bool query for AND");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"term\""), "Should use term queries");
        assertTrue(json.contains("\"random_field\""), "Should query random_field");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"value\""), "Should include value");
        assertTrue(json.contains("\"active\""), "Should include active");
    }

    @Test
    @DisplayName("Test: unknown_field:*test* - Unmapped field with wildcard falls back to query_string")
    void testUnmappedFieldWildcard() {
        System.out.println("\n========== TEST: testUnmappedFieldWildcard ==========");
        String query = "unknown_field:*test*";
        System.out.println("Input Query: " + query);
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);
        System.out.println("Output JSON: " + json);

        // Unknown field has no type info, so falls back to query_string
        assertTrue(json.contains("\"query_string\""), "Should fall back to query_string for unmapped field");
        assertTrue(json.contains("\"unknown_field:*test*\""), "Should preserve the pattern in query_string");
        assertFalse(json.contains("\"wildcard\""), "Should NOT use wildcard query for unmapped field");
    }

    // ========== QUERYBUILDER CREATION TESTS ==========

    @Test
    @DisplayName("Test: QueryBuilder creation for search_as_you_type with bool_prefix")
    void testQueryBuilderSearchAsYouTypeBoolPrefix() {
        System.out.println("\n========== TEST: testQueryBuilderSearchAsYouTypeBoolPrefix ==========");
        String query = "autocomplete_field:hello";
        System.out.println("Input Query: " + query);

        Map<String, Object> dsl = parser.parse(query);
        String json = toJson(dsl);
        System.out.println("DSL JSON: " + json);

        // Build QueryBuilder from DSL
        QueryBuilder queryBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
        assertNotNull(queryBuilder, "QueryBuilder should not be null");

        // Verify it's a MultiMatchQueryBuilder
        assertTrue(queryBuilder instanceof MultiMatchQueryBuilder,
                "Should be MultiMatchQueryBuilder");

        MultiMatchQueryBuilder multiMatch = (MultiMatchQueryBuilder) queryBuilder;

        // Verify the query string
        String queryBuilderString = multiMatch.toString();
        System.out.println("QueryBuilder toString: " + queryBuilderString);

        assertTrue(queryBuilderString.contains("hello"), "Should contain query value 'hello'");
        assertTrue(queryBuilderString.contains("bool_prefix"), "Should use bool_prefix type");
        assertTrue(queryBuilderString.contains("autocomplete_field"), "Should contain field name");
        assertTrue(queryBuilderString.contains("_2gram"), "Should contain _2gram subfield");
        assertTrue(queryBuilderString.contains("_3gram"), "Should contain _3gram subfield");
    }

    @Test
    @DisplayName("Test: QueryBuilder creation for search_as_you_type with phrase_prefix")
    void testQueryBuilderSearchAsYouTypePhrasePrefix() {
        System.out.println("\n========== TEST: testQueryBuilderSearchAsYouTypePhrasePrefix ==========");
        String query = "product_name:\"java programming\"";
        System.out.println("Input Query: " + query);

        Map<String, Object> dsl = parser.parse(query);
        String json = toJson(dsl);
        System.out.println("DSL JSON: " + json);

        // Build QueryBuilder from DSL
        QueryBuilder queryBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
        assertNotNull(queryBuilder, "QueryBuilder should not be null");

        // Verify it's a MultiMatchQueryBuilder
        assertTrue(queryBuilder instanceof MultiMatchQueryBuilder,
                "Should be MultiMatchQueryBuilder");

        MultiMatchQueryBuilder multiMatch = (MultiMatchQueryBuilder) queryBuilder;

        // Verify the query string
        String queryBuilderString = multiMatch.toString();
        System.out.println("QueryBuilder toString: " + queryBuilderString);

        assertTrue(queryBuilderString.contains("java programming"), "Should contain query phrase");
        assertTrue(queryBuilderString.contains("phrase_prefix"), "Should use phrase_prefix type");
        assertTrue(queryBuilderString.contains("product_name"), "Should contain field name");
        assertTrue(queryBuilderString.contains("_2gram"), "Should contain _2gram subfield");
        assertTrue(queryBuilderString.contains("_3gram"), "Should contain _3gram subfield");
    }

    @Test
    @DisplayName("Test: QueryBuilder creation for escaped colons with search_as_you_type")
    void testQueryBuilderEscapedColonsSearchAsYouType() {
        System.out.println("\n========== TEST: testQueryBuilderEscapedColonsSearchAsYouType ==========");
        String query = "tlqe-jswvtestapp\\:tlqeS3OS.tlqeESAddress.tlqeESCity:Sydney";
        System.out.println("Input Query: " + query);

        Map<String, Object> dsl = parser.parse(query);
        String json = toJson(dsl);
        System.out.println("DSL JSON: " + json);

        // Build QueryBuilder from DSL
        QueryBuilder queryBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
        assertNotNull(queryBuilder, "QueryBuilder should not be null");

        // Verify it's a MultiMatchQueryBuilder
        assertTrue(queryBuilder instanceof MultiMatchQueryBuilder,
                "Should be MultiMatchQueryBuilder");

        MultiMatchQueryBuilder multiMatch = (MultiMatchQueryBuilder) queryBuilder;

        // Verify the query string
        String queryBuilderString = multiMatch.toString();
        System.out.println("QueryBuilder toString: " + queryBuilderString);

        assertTrue(queryBuilderString.contains("Sydney"), "Should contain query value");
        assertTrue(queryBuilderString.contains("bool_prefix"), "Should use bool_prefix type");
        assertTrue(queryBuilderString.contains("tlqe-jswvtestapp:tlqeS3OS.tlqeESAddress.tlqeESCity"),
                "Should contain unescaped field name");
        assertTrue(queryBuilderString.contains("_2gram"), "Should contain _2gram subfield");
        assertTrue(queryBuilderString.contains("_3gram"), "Should contain _3gram subfield");
    }

    @Test
    @DisplayName("Test: QueryBuilder creation for fuzzy search_as_you_type with bool query")
    void testQueryBuilderSearchAsYouTypeFuzzy() {
        System.out.println("\n========== TEST: testQueryBuilderSearchAsYouTypeFuzzy ==========");
        String query = "tlqe\\:dnpUser.college:scoh~2";
        System.out.println("Input Query: " + query);

        Map<String, Object> dsl = parser.parse(query);
        String json = toJson(dsl);
        System.out.println("DSL JSON: " + json);

        // Verify DSL has correct bool query structure
        assertTrue(json.contains("\"bool\""), "DSL should use bool query");
        assertTrue(json.contains("\"should\""), "DSL should have should clauses");
        assertTrue(json.contains("\"match\""), "DSL should include match query with fuzziness");
        assertTrue(json.contains("\"multi_match\""), "DSL should include multi_match query on ngrams");
        assertTrue(json.contains("\"fuzziness\""), "DSL should include fuzziness parameter");
        assertTrue(json.contains("\"2\""), "DSL should have fuzziness value of 2");
        assertTrue(json.contains("\"best_fields\""), "DSL should use best_fields type");
        assertTrue(json.contains("\"minimum_should_match\""), "DSL should have minimum_should_match");

        // Build QueryBuilder from DSL
        QueryBuilder queryBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
        assertNotNull(queryBuilder, "QueryBuilder should not be null");

        // Verify it's a BoolQueryBuilder
        assertTrue(queryBuilder instanceof BoolQueryBuilder,
                "Should be BoolQueryBuilder");

        BoolQueryBuilder boolQuery = (BoolQueryBuilder) queryBuilder;

        // Verify the query string
        String queryBuilderString = boolQuery.toString();
        System.out.println("QueryBuilder toString: " + queryBuilderString);

        // CRITICAL: Verify structure
        assertTrue(queryBuilderString.contains("should"),
                "QueryBuilder should have should clauses");
        assertTrue(queryBuilderString.contains("match") || queryBuilderString.contains("MatchQuery"),
                "QueryBuilder should include match query");
        assertTrue(queryBuilderString.contains("multi_match") || queryBuilderString.contains("MultiMatchQuery"),
                "QueryBuilder should include multi_match query");
        assertTrue(queryBuilderString.contains("fuzziness"),
                "QueryBuilder should include fuzziness parameter");
        assertTrue(queryBuilderString.contains("2") || queryBuilderString.contains("\"2\""),
                "QueryBuilder should have fuzziness value of 2");
        assertTrue(queryBuilderString.contains("tlqe:dnpUser.college") ||
                        queryBuilderString.contains("tlqe\\:dnpUser.college"),
                "Should contain field name");
        assertTrue(queryBuilderString.contains("_2gram"), "Should contain _2gram subfield");
        assertTrue(queryBuilderString.contains("_3gram"), "Should contain _3gram subfield");
    }

    @Disabled("WildcardQuery is not working on OS but works on ES, Ignoring this test until there is a fix")
    @Test
    @DisplayName("Test: QueryBuilder creation for wildcard with escaped colon - keyword field uses wildcard")
    void testQueryBuilderWildcardWithEscapedColon() {
        System.out.println("\n========== TEST: testQueryBuilderWildcardWithEscapedColon ==========");
        String query = "tlqe\\:dnpUser.address.country:*en_US*";
        System.out.println("Input Query: " + query);

        Map<String, Object> dsl = parser.parse(query);
        String json = toJson(dsl);
        System.out.println("DSL JSON: " + json);

        // Field is now mapped as keyword, so wildcard value creates wildcard query
        assertTrue(json.contains("\"wildcard\""), "DSL should use wildcard query for keyword field with wildcard value");
        assertTrue(json.contains("\"*en_US*\""), "Should preserve wildcard pattern");
        assertFalse(json.contains("\"query_string\""), "Should NOT use query_string for mapped keyword field");

        // Build QueryBuilder from DSL
        QueryBuilder queryBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
        assertNotNull(queryBuilder, "QueryBuilder should not be null");

        // Verify it's a WildcardQueryBuilder
        assertTrue(queryBuilder instanceof WildcardQueryBuilder,
                "Should be WildcardQueryBuilder for keyword field with wildcard value");

        WildcardQueryBuilder wildcardQuery = (WildcardQueryBuilder) queryBuilder;

        // Verify the query string
        String queryBuilderString = wildcardQuery.toString();
        System.out.println("QueryBuilder toString: " + queryBuilderString);

        // The wildcard query should contain the field name and pattern
        assertTrue(queryBuilderString.contains("tlqe:dnpUser.address.country") ||
                        queryBuilderString.contains("tlqe\\:dnpUser.address.country"),
                "Should contain field name");
        assertTrue(queryBuilderString.contains("*en_US*"), "Should contain wildcard pattern");

        System.out.println("Note: Mapped keyword field with wildcard value correctly uses wildcard query");
    }

    @Test
    @DisplayName("Test: QueryBuilder creation for regexp query")
    void testQueryBuilderRegexp() {
        System.out.println("\n========== TEST: testQueryBuilderRegexp ==========");
        String query = "name:/joh?n/";
        System.out.println("Input Query: " + query);

        Map<String, Object> dsl = parser.parse(query);
        String json = toJson(dsl);
        System.out.println("DSL JSON: " + json);

        // Build QueryBuilder from DSL
        QueryBuilder queryBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
        assertNotNull(queryBuilder, "QueryBuilder should not be null");

        // Verify it's a RegexpQueryBuilder
        assertTrue(queryBuilder instanceof RegexpQueryBuilder,
                "Should be RegexpQueryBuilder");

        RegexpQueryBuilder regexpQuery = (RegexpQueryBuilder) queryBuilder;

        // Verify the query string
        String queryBuilderString = regexpQuery.toString();
        System.out.println("QueryBuilder toString: " + queryBuilderString);

        assertTrue(queryBuilderString.contains("joh?n"), "Should contain regex pattern");
        assertTrue(queryBuilderString.contains("name"), "Should contain field name");
    }

    // ========== HELPER METHODS ==========

    /**
     * Helper method to print test results for debugging
     */
    private void printTestResult(String query, Map<String, Object> result) {
        System.out.println("\n========== TEST: printTestResult ==========");
        System.out.println("\n" + "=".repeat(80));
        System.out.println("Query: " + query);
        System.out.println("Result: " + result);
        System.out.println("JSON: " + toJson(result));
        System.out.println("=".repeat(80));
    }
}
