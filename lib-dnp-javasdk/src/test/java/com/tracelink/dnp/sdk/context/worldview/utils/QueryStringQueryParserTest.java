package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Utils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.mockito.Mockito;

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
                + "  }"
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
        String query = "status:active AND age:[25 TO 35]";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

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
        String query = "(status:active)";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Test: (status:active AND age:[25 TO 35])")
    void testParenthesisWithAndOperator() {
        String query = "(status:active AND age:[25 TO 35])";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"range\""), "Should contain range query");
    }

    @Test
    @DisplayName("Test: ((status:active))")
    void testNestedParenthesis() {
        String query = "((status:active))";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Test: (metadata.source:api)")
    void testNestedFieldQuery() {
        String query = "(metadata.source:api)";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"term\""), "Should contain term query");
        assertTrue(json.contains("\"metadata.source\""), "Should query nested field");
        assertTrue(json.contains("\"api\""), "Should search for api");
    }

    @Test
    @DisplayName("Test: name:\"john\" OR (name:\"jane\" AND status:active)")
    void testComplexOrWithParenthesis() {
        String query = "name:\"john\" OR (name:\"jane\" AND status:active)";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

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
        String query = "((name:\"john\" AND status:active) OR (name:\"jane\" AND status:active))";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"must\""), "Should contain must clauses for AND");
    }

    @Test
    @DisplayName("Test: field\\:with\\:colons:value - Escaped colons in field name")
    void testEscapedColonsInFieldName() {
        String query = "field\\:with\\:colons:value";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"field:with:colons\""), "Should unescape field name to field:with:colons");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Test: my\\:special\\:field:\"test value\" - Escaped colons with phrase")
    void testEscapedColonsWithPhrase() {
        String query = "my\\:special\\:field:\"test value\"";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"my:special:field\""), "Should unescape field name");
        assertTrue(json.contains("\"test value\""), "Should preserve phrase");
        assertTrue(json.contains("\"match_phrase\"") || json.contains("\"term\""),
                "Should use appropriate query type");
    }

    @Test
    @DisplayName("Test: field-with-dashes:value")
    void testFieldWithDashes() {
        String query = "field-with-dashes:value";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"field-with-dashes\""), "Should preserve field name with dashes");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Test: my-custom-field:123")
    void testDashedFieldWithNumber() {
        String query = "my-custom-field:123";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"my-custom-field\""), "Should preserve field name");
        assertTrue(json.contains("123"), "Should preserve numeric value");
    }

    @Test
    @DisplayName("Test: field-name.sub-field:\"test\"")
    void testComplexFieldName() {
        String query = "field-name.sub-field:\"test\"";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"field-name.sub-field\""), "Should preserve complex field name");
        assertTrue(json.contains("\"test\""), "Should preserve value");
    }

    @Test
    @DisplayName("Test: field#with#hashtags:value")
    void testFieldWithHashtags() {
        String query = "field#with#hashtags:value";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"field#with#hashtags\""), "Should preserve hashtags in field name");
        assertTrue(json.contains("\"value\""), "Should search for value");
    }

    @Test
    @DisplayName("Test: my#special#field:\"test\"")
    void testHashtagFieldWithPhrase() {
        String query = "my#special#field:\"test\"";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"my#special#field\""), "Should preserve field name");
        assertTrue(json.contains("\"test\""), "Should preserve value");
    }

    @Test
    @DisplayName("Test: field#name.sub-field#nested:123")
    void testComplexFieldWithMultipleSpecialChars() {
        String query = "field#name.sub-field#nested:123";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"field#name.sub-field#nested\""), "Should preserve complex field name");
        assertTrue(json.contains("123"), "Should preserve numeric value");
    }

    @Test
    @DisplayName("Test: metadata.source:api AND metadata.version:2")
    void testMultipleNestedFields() {
        String query = "metadata.source:api AND metadata.version:2";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"metadata.source\""), "Should query source field");
        assertTrue(json.contains("\"metadata.version\""), "Should query version field");
    }

    @Test
    @DisplayName("Test: title:elasticsearch AND status:published")
    void testTextAndKeywordFields() {
        String query = "title:elasticsearch AND status:published";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"match\""), "Should use match for text field");
        assertTrue(json.contains("\"term\""), "Should use term for keyword field");
    }

    @Test
    @DisplayName("Test: description:search AND category:tech")
    void testMultipleTextQueries() {
        String query = "description:search AND category:tech";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
    }

    @Test
    @DisplayName("Test: comments.author:john AND comments.rating:[4 TO 5]")
    void testNestedFieldsWithRange() {
        String query = "comments.author:john AND comments.rating:[4 TO 5]";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"comments.author\""), "Should query nested author");
        assertTrue(json.contains("\"comments.rating\""), "Should query nested rating");
        assertTrue(json.contains("\"range\""), "Should contain range query");
    }

    @Test
    @DisplayName("Test: reviews.score:5 AND reviews.reviewer_name:alice")
    void testNestedReviewFields() {
        String query = "reviews.score:5 AND reviews.reviewer_name:alice";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"reviews.score\""), "Should query score field");
        assertTrue(json.contains("\"reviews.reviewer_name\""), "Should query reviewer_name field");
    }

    @Test
    @DisplayName("Test: +user_id:123 -archived:true")
    void testPrefixOperators() {
        String query = "+user_id:123 -archived:true";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for +");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause for -");
        assertTrue(json.contains("\"user_id\""), "Should query user_id");
        assertTrue(json.contains("\"archived\""), "Should query archived");
    }

    @Test
    @DisplayName("Test: priority:high AND price:[10.0 TO *]")
    void testUnboundedRange() {
        String query = "priority:high AND price:[10.0 TO *]";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"range\""), "Should contain range query");
        assertTrue(json.contains("\"gte\""), "Should have gte for lower bound");
        assertTrue(json.contains("10.0"), "Should have lower bound value");
    }

    @Test
    @DisplayName("Test: field:(\"singleValue\")")
    void testFieldWithParenthesizedQuotedValue() {
        String query = "field:(\"singleValue\")";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"singleValue\""), "Should extract value from parentheses and quotes");
    }

    @Test
    @DisplayName("Test: status:(\"active\") AND category:(\"tech\")")
    void testMultipleParenthesizedQuotedValues() {
        String query = "status:(\"active\") AND category:(\"tech\")";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"active\""), "Should contain active value");
        assertTrue(json.contains("\"tech\""), "Should contain tech value");
    }

    @Test
    @DisplayName("Test: name:('john') OR name:('jane')")
    void testSingleQuotedValues() {
        String query = "name:('john') OR name:('jane')";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"john\""), "Should contain john");
        assertTrue(json.contains("\"jane\""), "Should contain jane");
    }

    @Test
    @DisplayName("Test: (status:(\"active\") AND priority:(\"high\"))")
    void testNestedParenthesizedQuotedValues() {
        String query = "(status:(\"active\") AND priority:(\"high\"))";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"active\""), "Should contain active");
        assertTrue(json.contains("\"high\""), "Should contain high");
    }

    @Test
    @DisplayName("Test: subType:null - Special null handling for subType field")
    void testSubTypeNull() {
        String query = "subType:null";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"exists\""), "Should use exists query");
        assertTrue(json.contains("\"subType\""), "Should check subType field");
    }

    @Test
    @DisplayName("Test: otherField:null - Regular null value for non-subType field")
    void testOtherFieldNull() {
        String query = "otherField:null";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"otherField\""), "Should query otherField");
        assertTrue(json.contains("\"null\""), "Should treat null as regular value");
    }

    @Test
    @DisplayName("Test: status:active AND subType:null")
    void testCombinedWithSubTypeNull() {
        String query = "status:active AND subType:null";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"status\""), "Should query status");
        assertTrue(json.contains("\"exists\""), "Should have exists query for subType");
    }

    @Test
    @DisplayName("Test: subType:null OR subType:null")
    void testMultipleSubTypeNull() {
        String query = "subType:null OR subType:null";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"subType\""), "Should reference subType field");
    }

    // ========== ALL FEATURE QUERIES TESTS ==========

    @Test
    @DisplayName("Feature: search term - Simple text search")
    void testSimpleSearchTerm() {
        String query = "search term";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match for simple terms");
        assertTrue(json.contains("\"search term\""), "Should search for the term");
    }

    @Test
    @DisplayName("Feature: \"exact phrase\" - Phrase search")
    void testExactPhrase() {
        String query = "\"exact phrase\"";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"multi_match\""), "Should use multi_match");
        assertTrue(json.contains("\"exact phrase\""), "Should search for exact phrase");
    }

    @Test
    @DisplayName("Feature: title:elasticsearch - Field-specific search")
    void testFieldSpecificSearch() {
        String query = "title:elasticsearch";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"match\""), "Should use match for text field");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"elasticsearch\""), "Should search for elasticsearch");
    }

    @Test
    @DisplayName("Feature: status:active - Keyword field search")
    void testKeywordFieldSearch() {
        String query = "status:active";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"term\""), "Should use term for keyword field");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should search for active");
    }

    @Test
    @DisplayName("Feature: name:john~ - Fuzzy search with auto fuzziness")
    void testFuzzySearchAuto() {
        String query = "name:john~";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"john\""), "Should search for john");
    }

    @Test
    @DisplayName("Feature: title:test~1 - Fuzzy search with edit distance")
    void testFuzzySearchWithDistance() {
        String query = "title:test~1";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"test\""), "Should search for test");
        assertTrue(json.contains("\"fuzziness\""), "Should specify fuzziness");
    }

    @Test
    @DisplayName("Feature: name:john* - Wildcard search")
    void testWildcardSearch() {
        String query = "name:john*";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"name\""), "Should query name field");
        assertTrue(json.contains("\"john*\""), "Should include wildcard pattern");
    }

    @Test
    @DisplayName("Feature: email:*@example.com - Wildcard with email")
    void testWildcardEmail() {
        String query = "email:*@example.com";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"email\""), "Should query email field");
    }

    @Test
    @DisplayName("Feature: +title:required - Must be present")
    void testMustOperator() {
        String query = "+title:required";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"title\""), "Should query title field");
    }

    @Test
    @DisplayName("Feature: -status:archived - Must not be present")
    void testMustNotOperator() {
        String query = "-status:archived";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"archived\""), "Should exclude archived");
    }

    @Test
    @DisplayName("Feature: +title:important -status:draft - Combined prefix operators")
    void testCombinedPrefixOperators() {
        String query = "+title:important -status:draft";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"must_not\""), "Should contain must_not clause");
        assertTrue(json.contains("\"title\""), "Should query title");
        assertTrue(json.contains("\"status\""), "Should query status");
    }

    @Test
    @DisplayName("Feature: status IN (active, pending, draft) - IN clause")
    void testInClause() {
        String query = "status IN (active, pending, draft)";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"terms\""), "Should use terms query for IN");
        assertTrue(json.contains("\"status\""), "Should query status field");
        assertTrue(json.contains("\"active\""), "Should include active");
        assertTrue(json.contains("\"pending\""), "Should include pending");
        assertTrue(json.contains("\"draft\""), "Should include draft");
    }

    @Test
    @DisplayName("Feature: age:[25 TO 35] - Inclusive range")
    void testInclusiveRange() {
        String query = "age:[25 TO 35]";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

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
        String query = "age:{20 TO 30}";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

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
        String query = "age:[25 TO *]";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"range\""), "Should use range query");
        assertTrue(json.contains("\"age\""), "Should query age field");
        assertTrue(json.contains("\"gte\""), "Should have gte for lower bound");
        assertTrue(json.contains("25"), "Should have start value");
    }

    @Test
    @DisplayName("Feature: price:{10.0 TO *] - Mixed range brackets")
    void testMixedRangeBrackets() {
        String query = "price:{10.0 TO *]";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"range\""), "Should use range query");
        assertTrue(json.contains("\"price\""), "Should query price field");
        assertTrue(json.contains("\"gt\""), "Should have gt for exclusive lower bound");
        assertTrue(json.contains("10.0"), "Should have start value");
    }

    @Test
    @DisplayName("Feature: (title:foo OR title:bar) - OR in parentheses")
    void testOrInParentheses() {
        String query = "(title:foo OR title:bar)";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"title\""), "Should query title field");
        assertTrue(json.contains("\"foo\""), "Should include foo");
        assertTrue(json.contains("\"bar\""), "Should include bar");
    }

    @Test
    @DisplayName("Feature: (title:foo OR title:bar) AND status:active - Complex boolean")
    void testComplexBooleanQuery() {
        String query = "(title:foo OR title:bar) AND status:active";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"title\""), "Should query title");
        assertTrue(json.contains("\"status\""), "Should query status");
    }

    @Test
    @DisplayName("Feature: status IN (active, pending) AND priority:high - IN with AND")
    void testInClauseWithAnd() {
        String query = "status IN (active, pending) AND priority:high";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"terms\""), "Should use terms query");
        assertTrue(json.contains("\"term\""), "Should use term query");
    }

    @Test
    @DisplayName("Feature: title:elsticsearch~ AND category:tech - Fuzzy with AND")
    void testFuzzyWithAnd() {
        String query = "title:elsticsearch~ AND category:tech";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
    }

    @Test
    @DisplayName("Feature: field:(\"singleQuotedValue\") - Single quoted in parentheses")
    void testSingleQuotedInParentheses() {
        String query = "field:(\"singleQuotedValue\")";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"singleQuotedValue\""), "Should extract value");
    }

    @Test
    @DisplayName("Feature: status:(\"active\") AND priority:(\"high\") - Multiple quoted in parentheses")
    void testMultipleQuotedInParentheses() {
        String query = "status:(\"active\") AND priority:(\"high\")";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
        assertTrue(json.contains("\"active\""), "Should include active");
        assertTrue(json.contains("\"high\""), "Should include high");
    }

    @Test
    @DisplayName("Feature: Complex OR with nested AND - Deep nesting")
    void testDeepNestedBoolean() {
        String query = "(name:\"john\" OR (name:\"jane\" AND status:active))";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"must\""), "Should contain must clause");
    }

    @Test
    @DisplayName("Feature: Deeply nested parentheses with multiple conditions")
    void testVeryDeepNesting() {
        String query = "((name:\"john\" AND status:\"active\") OR (name:\"jane\" AND status:\"active\"))";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for top-level OR");
        assertTrue(json.contains("\"must\""), "Should contain must clauses for AND operations");
    }

    @Test
    @DisplayName("Feature: Complex ID with escaped backslash and colon")
    void testComplexIdWithEscapedBackslashAndColon() {
        String query = "id:27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp\\\\:tlqeOSSubtype_01724421-caf1-11f0-9aef-afe39fc1ecf2";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"id\""), "Should query id field");
        assertTrue(json.contains("\"term\""), "Should use term query for keyword field");
        // The value should contain the unescaped colon
        assertTrue(json.contains("tlqe-jswvtestapp\\:tlqeOSSubtype"), "Should preserve escaped backslash-colon sequence");
    }

    @Test
    @DisplayName("Feature: Complex ID with unescaped colon - should split at first colon")
    void testComplexIdWithUnescapedColon() {
        String query = "id:27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp:tlqeOSSubtype_01724421-caf1-11f0-9aef-afe39fc1ecf2";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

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
        String query = "metadata.*:api";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"minimum_should_match\""), "Should have minimum_should_match");
        assertTrue(json.contains("\"metadata.source\""), "Should include metadata.source field");
        assertTrue(json.contains("\"api\""), "Should search for api");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.*:\"search term\" - Phrase search across object")
    void testWildcardObjectPhrase() {
        String query = "metadata.*:\"search term\"";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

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
        String query = "metadata.*:api*";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"wildcard\""), "Should use wildcard query");
        assertTrue(json.contains("\"api*\""), "Should preserve wildcard pattern");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.*:term~ - Fuzzy search across object")
    void testWildcardObjectWithFuzzy() {
        String query = "metadata.*:api~";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause");
        assertTrue(json.contains("\"fuzzy\""), "Should use fuzzy query");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.* AND status:active - With boolean operator")
    void testWildcardObjectWithAndOperator() {
        String query = "metadata.*:api AND status:active";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"must\""), "Should contain must clause for AND");
        assertTrue(json.contains("\"should\""), "Should contain should clause from wildcard expansion");
        assertTrue(json.contains("\"metadata.source\""), "Should expand metadata fields");
        assertTrue(json.contains("\"status\""), "Should query status field");
    }

    @Test
    @DisplayName("Wildcard Object: metadata.* OR comments.author:john - Multiple wildcards with OR")
    void testMultipleWildcardObjectsWithOr() {
        String query = "metadata.*:api OR comments.author:john";
        Map<String, Object> result = parser.parse(query);
        String json = toJson(result);

        assertTrue(json.contains("\"bool\""), "Should contain bool query");
        assertTrue(json.contains("\"should\""), "Should contain should clause for OR");
        assertTrue(json.contains("\"metadata.source\""), "Should expand metadata fields");
        assertTrue(json.contains("\"comments.author\""), "Should query comments.author");
    }

    // ========== HELPER METHODS ==========

    /**
     * Helper method to print test results for debugging
     */
    private void printTestResult(String query, Map<String, Object> result) {
        System.out.println("\n" + "=".repeat(80));
        System.out.println("Query: " + query);
        System.out.println("Result: " + result);
        System.out.println("JSON: " + toJson(result));
        System.out.println("=".repeat(80));
    }
}
