package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Utils;
import org.mockito.Mockito;

import java.util.Map;

import static com.tracelink.dnp.sdk.context.worldview.utils.QueryStringQueryToDSLConverter.toJson;

class QueryStringQueryParserTest {

    private static ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
    private static ContextLogger contextLogger = Utils.createStartUpLogger(QueryStringQueryParserTest.class, moduleContext);
    // Demo main method
    public static void main(String[] args) {
        // Example 1: Manually building mapping provider
        System.out.println("=== Example 1: Manual Mapping Configuration ===\n");

        QueryStringQueryToDSLConverter.FieldDataTypeProvider
                manualProvider = new QueryStringQueryToDSLConverter.FieldDataTypeMapping()
                .addField("title", "text")
                .addField("author", "text")
                .addField("status", "keyword")
                .addField("category", "keyword")
                .addField("priority", "keyword")
                .addField("age", "integer")
                .addField("price", "float")
                .addField("created_date", "date")
                .addField("active", "boolean")
                .addField("tags", "keyword")
                .addField("user_id", "long");

        QueryStringQueryToDSLConverter parser1 = new QueryStringQueryToDSLConverter(manualProvider);
        String query1 = "status:active AND age:[25 TO 35]";
        System.out.println("Query: " + query1);
        System.out.println("DSL Output:");
        System.out.println(toJson(parser1.parse(query1)));

        // Example 2: Parsing mapping from JSON
        System.out.println("\n\n=== Example 2: Parsing Mapping from JSON (with Nested Objects) ===\n");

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
        var mappingProvider = new QueryStringQueryToDSLConverter.FieldDataTypeMapping(parsedMapping.getRight().getRight());

//        System.out.println("\n\nExtracted Field Types:");
//        mappingProvider.getAllFieldTypes().forEach((field, type) ->
//                System.out.println("  " + field + ": " + type)
//        );

        QueryStringQueryToDSLConverter parser2 = new QueryStringQueryToDSLConverter(mappingProvider);

        String[] testQueries = {
                "status:active AND age:[25 TO 35]",
                "(status:active)",
                "(status:active AND age:[25 TO 35])",
                "((status:active))",
                "(metadata.source:api)",
                "name:\"john\" OR (name:\"jane\" AND status:active)",
                "((name:\"john\" AND status:active) OR (name:\"jane\" AND status:active))",
                "field\\:with\\:colons:value",
                "my\\:special\\:field:\"test value\"",
                "field-with-dashes:value",
                "my-custom-field:123",
                "field-name.sub-field:\"test\"",
                "field#with#hashtags:value",
                "my#special#field:\"test\"",
                "field#name.sub-field#nested:123",
                "metadata.source:api AND metadata.version:2",
                "title:elasticsearch AND status:published",
                "description:search AND category:tech",
                "comments.author:john AND comments.rating:[4 TO 5]",
                "reviews.score:5 AND reviews.reviewer_name:alice",
                "+user_id:123 -archived:true",
                "priority:high AND price:[10.0 TO *]",
                "field:(\"singleValue\")",
                "status:(\"active\") AND category:(\"tech\")",
                "name:('john') OR name:('jane')",
                "(status:(\"active\") AND priority:(\"high\"))",
                "subType:null",
                "otherField:null",
                "status:active AND subType:null",
                "subType:null OR subType:null"
        };

        System.out.println("\n\nTest Queries with Parsed Mapping:");
        System.out.println("=".repeat(80));

        for (String query : testQueries) {
            System.out.println("\nQuery: " + query);
            System.out.println("DSL Output:");
            System.out.println(toJson(parser2.parse(query)));
            System.out.println("-".repeat(80));
        }

        // Example 3: Comprehensive demo with all features
        System.out.println("\n\n=== Example 3: Comprehensive Feature Demo ===\n");

        String[] allFeatureQueries = {
                "search term",
                "\"exact phrase\"",
                "title:elasticsearch",
                "status:active",
                "name:john~",
                "title:test~1",
                "name:john*",
                "email:*@example.com",
                "+title:required",
                "-status:archived",
                "+title:important -status:draft",
                "status IN (active, pending, draft)",
                "age:[25 TO 35]",
                "age:{20 TO 30}",
                "age:[25 TO *]",
                "price:{10.0 TO *]",
                "(title:foo OR title:bar)",
                "(title:foo OR title:bar) AND status:active",
                "status IN (active, pending) AND priority:high",
                "title:elsticsearch~ AND category:tech",
                "field:(\"singleQuotedValue\")",
                "status:(\"active\") AND priority:(\"high\")",
                "(name:\"john\" OR (name:\"jane\" AND status:active))",
                "((name:\"john\" AND status:\"active\") OR (name:\"jane\" AND status:\"active\"))",
                "id:27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp\\\\:tlqeOSSubtype_01724421-caf1-11f0-9aef-afe39fc1ecf2",
                "id:27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11_tlqe-jswvtestapp_default_tlqe-jswvtestapp:tlqeOSSubtype_01724421-caf1-11f0-9aef-afe39fc1ecf2"
        };

        System.out.println("OpenSearch Query String to DSL Parser Demo");
        System.out.println("(with Fuzzy, Wildcards, +/- Operators, Parenthesis, IN, Ranges, and Mapping)\n");
        System.out.println("=".repeat(80));

        System.out.println("\nConfigured Field Mappings:");
        System.out.println("  title: text, author: text, status: keyword, category: keyword");
        System.out.println("  priority: keyword, age: integer, price: float, created_date: date");
        System.out.println("  active: boolean, tags: keyword, user_id: long");
        System.out.println("=".repeat(70));

        for (String query : allFeatureQueries) {
            System.out.println("\nQuery String: " + query);
            System.out.println("DSL Output:");
            Map<String, Object> dsl = parser2.parse(query);
            System.out.println(dsl);
            System.out.println(toJson(dsl));
            System.out.println("-".repeat(80));
        }

        System.out.println("\nNote: Fuzzy matching: ~ for automatic fuzziness, ~N for edit distance N");
        System.out.println("      Wildcards: * = any characters, ? = single character");
        System.out.println("      Prefix operators: + = must be present, - = must not be present");
        System.out.println("      Parentheses control operator precedence");
        System.out.println("      IN clauses use 'terms' query");
        System.out.println("      Range queries: [] = inclusive (gte/lte), {} = exclusive (gt/lt)");
        System.out.println("      Unbounded ranges: use * for open-ended (e.g., age:[25 TO *])");
        System.out.println("      Non-text fields use 'term' query, text fields use 'match'");
    }
}