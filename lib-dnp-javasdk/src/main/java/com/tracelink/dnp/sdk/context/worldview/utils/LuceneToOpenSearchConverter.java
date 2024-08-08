package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.model.index.IndexMode;
import com.tracelink.wv.utils.common.model.index.IndexType;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.Map;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Arrays;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class LuceneToOpenSearchConverter {


    /**
     * Converts a Lucene query to an OpenSearch query.
     *
     * @param query                the Lucene query to convert
     * @param clientSchemaManager  the client schema manager
     * @param tlCustomizationCache the customization cache
     * @param solutionId           the solution ID
     * @param tlRedisClient        the Redis client
     * @param contextLogger        the context logger
     * @return a Single that emits the converted OpenSearch query object
     */
    public static Single<QueryObject> convertToOpenSearchQuery(Query query,
                                                               ClientSchemaManager clientSchemaManager,
                                                               TLCustomizationCache tlCustomizationCache,
                                                               String solutionId,
                                                               TLRedisClient tlRedisClient,
                                                               ContextLogger contextLogger) {
        return Single.create(emitter -> {
            try {
                // Validate input parameters
                validateInput(query, clientSchemaManager, tlCustomizationCache, solutionId, tlRedisClient,
                        contextLogger);

                // Extract and validate the term
                Term term = extractTerm(query);
                validateComparisonOperator(term.getComparisonOperator());

                String schemaId = Optional.ofNullable(term.getSchemaId())
                        .filter(id -> !id.isEmpty())
                        .orElseThrow(() -> new BadRequestException("Schema ID cannot be null or empty."));
                String queryStringQueryValue = Optional.ofNullable(term.getFtsInfo().getValue())
                        .filter(value -> !value.isEmpty())
                        .orElseThrow(() -> new BadRequestException("Query string value cannot be null or empty."));

                // Identify index sub-types and custom fields
                List<String> indexSubTypeValues = identifyIndexSubTypes(queryStringQueryValue);
                boolean isCustomFieldExists = containsExtField(queryStringQueryValue);

                // Get the appropriate schema
                Schema schema = getSchemaBasedOnIndexSubTypes(clientSchemaManager, tlCustomizationCache,
                        solutionId, tlRedisClient, contextLogger, schemaId, indexSubTypeValues, isCustomFieldExists);

                // Get the index-name vs index definition for base schema
                Map<String, IndexDef> indexMap = schema.getIndexMap();
                Set<String> fieldsWithMultipleIndexes = getFieldsWithMultipleIndexes(indexMap);

                // Modify query string and process sort query
                String finalQueryStringQueryValue = modifyQueryString(queryStringQueryValue,
                        indexMap, schemaId + ".*", fieldsWithMultipleIndexes);
                String finalSortedQuery = processSortQuery(term.getFtsInfo().getSortFieldMap(),
                        indexMap, schemaId, fieldsWithMultipleIndexes);

                // Build and emit the final query object
                QueryObject finalQueryObject = buildQueryObject(query, schemaId, finalQueryStringQueryValue,
                        finalSortedQuery);
                emitter.onSuccess(finalQueryObject);
            } catch (Exception e) {
                emitter.onError(new InternalServerErrorException("Unexpected error during query conversion.", e));
            }
        });
    }

    private static void validateInput(Query query, ClientSchemaManager clientSchemaManager,
                                      TLCustomizationCache tlCustomizationCache, String solutionId,
                                      TLRedisClient tlRedisClient, ContextLogger contextLogger) {
        Objects.requireNonNull(query, "Query must not be null.");
        Objects.requireNonNull(clientSchemaManager, "ClientSchemaManager must not be null.");
        Objects.requireNonNull(tlCustomizationCache, "TLCustomizationCache must not be null.");
        Objects.requireNonNull(solutionId, "Solution ID must not be null.");
        Objects.requireNonNull(tlRedisClient, "TLRedisClient must not be null.");
        Objects.requireNonNull(contextLogger, "ContextLogger must not be null.");
    }

    private static Term extractTerm(Query query) throws BadRequestException {
        try {
            return (Term) query.getPredicates().get(0).getClauses().get(0);
        } catch (Exception e) {
            throw new BadRequestException("Invalid query structure. Failed to extract term from query.", e);
        }
    }

    private static void validateComparisonOperator(ComparisonOperator comparisonOperator) throws BadRequestException {
        if (comparisonOperator != ComparisonOperator.LUCENE_FTS) {
            throw new BadRequestException("Only LUCENE_FTS type is supported for OpenSearch!");
        }
    }

    private static Schema getSchemaBasedOnIndexSubTypes(ClientSchemaManager clientSchemaManager,
                                                        TLCustomizationCache tlCustomizationCache,
                                                        String solutionId, TLRedisClient tlRedisClient,
                                                        ContextLogger contextLogger,
                                                        String schemaId, List<String> indexSubTypeValues,
                                                        boolean isCustomFieldExists) throws Exception {
        if (indexSubTypeValues.size() == 1 && isCustomFieldExists) {
            String subTypeName = handleSingleSubType(schemaId, indexSubTypeValues.get(0), tlCustomizationCache,
                    solutionId, tlRedisClient, contextLogger);
            return getCustomizedSchema(clientSchemaManager, schemaId, subTypeName);
        } else {
            return getSchema(clientSchemaManager, schemaId);
        }
    }

    private static boolean containsExtField(String queryString) {
        Pattern pattern = Pattern.compile("\\b[^\\s:()]*ext_[^\\s:()]*(?=:)");
        Matcher matcher = pattern.matcher(queryString);
        return matcher.find();
    }

    /**
     * Retrieves the set of fields that are present in multiple indexes.
     *
     * @param indexMap A map where keys are index names and values are {@code IndexDef} objects representing
     *                 index definitions.
     *                 Must not be null.
     * @return A set of field names that are associated with multiple indexes. Returns an empty set if no such
     *          fields are found.
     * @throws IllegalArgumentException if {@code indexMap} is null.
     */
    private static Set<String> getFieldsWithMultipleIndexes(Map<String, IndexDef> indexMap) {
        Objects.requireNonNull(indexMap, "The indexMap parameter must not be null.");

        Set<String> fieldsWithMultipleIndexes = new HashSet<>();
        Set<String> seenFields = new HashSet<>();

        for (IndexDef indexDef : indexMap.values()) {
            if (indexDef != null && indexDef.getIndexMode() != IndexMode.ELASTICSEARCH_STORED_FIELDS) {
                List<String> fields = indexDef.getFields();
                if (fields != null && !fields.isEmpty()) {
                    String field = fields.get(0);
                    if (!seenFields.add(field)) {
                        fieldsWithMultipleIndexes.add(field);
                    }
                }
            }
        }

        return fieldsWithMultipleIndexes;
    }

    /**
     * Builds a {@code QueryObject} using the provided query details.
     *
     * @param query                      The query object containing details like maximum results and paging info.
     *                                   Must not be null.
     * @param schemaId                   The schema ID to be used in the query. Must not be null or empty.
     * @param finalQueryStringQueryValue The final query string to be used. May be null.
     * @param finalSortedQuery           The final sorting query string. May be null.
     * @return A {@code QueryObject} built with the specified parameters.
     * @throws IllegalArgumentException if {@code query} or {@code schemaId} is null, or if {@code schemaId} is empty.
     */
    private static QueryObject buildQueryObject(Query query, String schemaId, String finalQueryStringQueryValue,
                                                String finalSortedQuery) {
        Objects.requireNonNull(query, "Query parameter must not be null.");
        if (schemaId.trim().isEmpty()) {
            throw new IllegalArgumentException("Schema ID must not be empty.");
        }

        QueryObject.Builder builder = QueryObject.builder(schemaId, finalQueryStringQueryValue);

        if (finalSortedQuery != null && !finalSortedQuery.trim().isEmpty()) {
            builder.withSortingQuery(finalSortedQuery);
        }

        builder.withResultSize(query.getMaximumResults());

        if (query.getPagingInfo() != null) {
            builder.withSearchAfter(convertJsonArrayToObjectArray(query.getPagingInfo()));
        }

        QueryObject queryObject = builder.build();

        System.out.println("Final Query Object: " + JsonObject.mapFrom(queryObject).toString());

        return queryObject;
    }

    private static String handleSingleSubType(String schemaId,
                                              String subType,
                                              TLCustomizationCache tlCustomizationCache,
                                              String solutionId,
                                              TLRedisClient tlRedisClient,
                                              ContextLogger contextLogger) {
        Objects.requireNonNull(schemaId, "Schema ID must not be null.");
        if (schemaId.trim().isEmpty()) {
            throw new IllegalArgumentException("Schema ID must not be empty.");
        }

        Objects.requireNonNull(subType, "SubType must not be null.");
        if (subType.trim().isEmpty()) {
            throw new IllegalArgumentException("SubType must not be empty.");
        }

        Objects.requireNonNull(tlCustomizationCache, "TLCustomizationCache must not be null.");
        Objects.requireNonNull(solutionId, "Solution ID must not be null.");
        if (solutionId.trim().isEmpty()) {
            throw new IllegalArgumentException("Solution ID must not be empty.");
        }

        Objects.requireNonNull(tlRedisClient, "TLRedisClient must not be null.");
        Objects.requireNonNull(contextLogger, "ContextLogger must not be null.");

        try {
            var customization = tlCustomizationCache.getCustomizationFromRedisWithSubType(
                    solutionId,
                    List.of(Pair.of(schemaId, subType)),
                    tlRedisClient,
                    contextLogger,
                    false
            ).blockingGet();

            // TODO: Add logic to handle Redis data and set schemaId as subtype name if needed.

            return subType;

        } catch (Exception e) {
            throw new IllegalStateException("Error occurred while handling the subtype: " + e.getMessage(), e);
        }
    }

    private static Object[] convertJsonArrayToObjectArray(String jsonArray) {
        Objects.requireNonNull(jsonArray, "JSON array must not be null.");

        ObjectMapper objectMapper = Json.IMPL.getMapper();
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
            throw new RuntimeException("Error parsing JSON array: " + e.getMessage(), e);
        }

        return list.toArray();
    }

    private static Schema getCustomizedSchema(ClientSchemaManager clientSchemaManager, String schemaId,
                                              String subType) throws Exception {
        Objects.requireNonNull(clientSchemaManager, "ClientSchemaManager must not be null.");
        Objects.requireNonNull(schemaId, "Schema ID must not be null.");

        String owningAppName = schemaId.split(":")[0];

        if (!StringUtils.isEmpty(subType)) {
            schemaId = owningAppName + ":" + subType;
        }

        return getSchema(clientSchemaManager, schemaId);
    }

    private static Schema getSchema(ClientSchemaManager clientSchemaManager, String schemaId) throws Exception {
        Objects.requireNonNull(clientSchemaManager, "ClientSchemaManager must not be null.");
        Objects.requireNonNull(schemaId, "Schema ID must not be null.");

        System.out.println("getSchema schemaId : " + schemaId);

        Schema schema = clientSchemaManager.getEsSchema(schemaId);
        if (schema == null) {
            String schemaIdWithJson = schemaId.endsWith(".json") ? schemaId : schemaId + ".json";
            schema = clientSchemaManager.getEsSchema(schemaIdWithJson);
        }

        if (schema == null) {
            throw new InternalServerErrorException("Schema is not found. Schema Id: " + schemaId);
        }

        return schema;
    }

    private static String modifyQueryString(String queryStringQueryValue, Map<String, IndexDef> indexMap,
                                            String freeTextSearchFieldName, Set<String> fieldsWithMultipleIndexes) {
        Objects.requireNonNull(queryStringQueryValue, "Query string query value must not be null.");
        Objects.requireNonNull(indexMap, "Index map must not be null.");
        Objects.requireNonNull(freeTextSearchFieldName, "Free text search field name must not be null.");
        Objects.requireNonNull(fieldsWithMultipleIndexes, "Fields with multiple indexes must not be null.");

        try {
            String modifiedQueryString = replaceIndexNameWithFieldPath(queryStringQueryValue, indexMap,
                    freeTextSearchFieldName, fieldsWithMultipleIndexes);
            System.out.println("Original Query String: " + queryStringQueryValue);
            System.out.println("Modified Query String: " + modifiedQueryString);
            return modifiedQueryString;
        } catch (Exception e) {
            throw new RuntimeException("Error modifying query string: " + e.getMessage(), e);
        }
    }

    private static String processSortQuery(LinkedHashMap<String, Boolean> sortQuery, Map<String, IndexDef> indexMap,
                                           String schemaId, Set<String>
                                                   fieldsWithMultipleIndexes) throws BadRequestException {
        Objects.requireNonNull(sortQuery, "Sort query must not be null.");
        Objects.requireNonNull(indexMap, "Index map must not be null.");
        Objects.requireNonNull(schemaId, "Schema ID must not be null.");
        Objects.requireNonNull(fieldsWithMultipleIndexes, "Fields with multiple indexes must not be null.");

        if (sortQuery.isEmpty()) {
            return null;
        }

        System.out.println("Original Sort: " + sortQuery);

        try {
            String sortedQuery = convertSortQuery(sortQuery, indexMap, schemaId, fieldsWithMultipleIndexes);
            System.out.println("Final Sort Query: " + sortedQuery);
            return sortedQuery;
        } catch (Exception e) {
            throw new BadRequestException("Error processing sort query: " + e.getMessage(), e);
        }
    }

    private static String convertSortQuery(
            Map<String, Boolean> sortQuery,
            Map<String, IndexDef> indexMap,
            String schemaId,
            Set<String> fieldsWithMultipleIndexes) throws Exception {

        Objects.requireNonNull(sortQuery, "Sort query must not be null.");
        Objects.requireNonNull(indexMap, "Index map must not be null.");
        Objects.requireNonNull(schemaId, "Schema ID must not be null.");
        Objects.requireNonNull(fieldsWithMultipleIndexes, "Fields with multiple indexes must not be null.");

        StringBuilder sb = new StringBuilder();
        sb.append("{\"sort\":[");

        for (Map.Entry<String, Boolean> entry : sortQuery.entrySet()) {
            String indexName = entry.getKey();

            IndexDef indexDef = indexMap.get(indexName);
            if (indexDef == null) {
                throw new BadRequestException("Index field is not found. Index field name: " + indexName);
            }

            String fieldPath = indexDef.getFields().get(0);
            IndexType fieldType = indexDef.getIndexType();
            IndexMode indexMode = indexDef.getIndexMode();
            String suffix = getFieldSuffix(fieldPath, fieldType, indexMode, fieldsWithMultipleIndexes, indexName);

            fieldPath = fieldPath.replaceAll("/\\*/", "/");
            String convertedFieldPath = fieldPath.replaceFirst("^/", "").replace("/", ".");
            convertedFieldPath = convertedFieldPath.replace(":", "\\:");
            String order = entry.getValue() ? "asc" : "desc";

            sb.append("{\"").append(convertedFieldPath).append(suffix).append("\":")
                    .append("{\"order\":\"").append(order).append("\"}},");
        }

        if (sb.length() > 8 && sb.charAt(sb.length() - 1) == ',') {
            sb.setLength(sb.length() - 1);
        }

        sb.append("]}");
        return sb.toString();
    }

    private static String getFieldSuffix(String fieldPath, IndexType fieldType, IndexMode indexMode,
                                         Set<String> fieldsWithMultipleIndexes,
                                         String indexName) throws BadRequestException {
        boolean isInMultipleIndexes = fieldsWithMultipleIndexes.contains(fieldPath);

        if (indexMode == IndexMode.ELASTICSEARCH_KEYWORD) {
            if (isInMultipleIndexes) {
                return (fieldType == IndexType.LEXICAL || fieldType == IndexType.TEXT) ? ".normalized" : ".keyword";
            } else {
                return (fieldType == IndexType.LEXICAL || fieldType == IndexType.TEXT) ? ".normalized" : "";
            }
        }

        if (indexMode == IndexMode.ELASTICSEARCH_NORMAL) {
            if (fieldType == IndexType.LEXICAL || fieldType == IndexType.TEXT) {
                throw new BadRequestException("Error in Sorting Query: ELASTICSEARCH_NORMAL index type is "
                        + "not supported for text data type. Index-field name: " + indexName);
            }
        }

        if (indexMode == IndexMode.ELASTICSEARCH_STORED_FIELDS) {
            throw new BadRequestException("Error in Sorting Query: ELASTICSEARCH_STORED_FIELDS index type "
                    + "is not supported in Sort Query. Index-field name: " + indexName);
        }

        return "";
    }

    private static List<String> identifyIndexSubTypes(String queryString) {
        Objects.requireNonNull(queryString, "Query string must not be null.");

        List<String> indexSubTypeValues = new ArrayList<>();
        Pattern pattern = Pattern.compile("index-subType:([^\\s:()]+)?");
        Matcher matcher = pattern.matcher(queryString);

        while (matcher.find()) {
            String fieldValue = matcher.group(1);
            if (fieldValue != null) {
                indexSubTypeValues.add(fieldValue);
            }
        }

        return indexSubTypeValues;
    }

    private static String replaceIndexNameWithFieldPath(String queryString, Map<String, IndexDef> indexMap,
                                                        String freeTextField,
                                                        Set<String> fieldsWithMultipleIndexes) throws Exception {
        Objects.requireNonNull(queryString, "Query string must not be null.");
        Objects.requireNonNull(indexMap, "Index map must not be null.");
        Objects.requireNonNull(freeTextField, "Free text field must not be null.");
        Objects.requireNonNull(fieldsWithMultipleIndexes, "Fields with multiple indexes must not be null.");

        Pattern pattern = Pattern.compile("([^\\s:()]+):([^\\s:()]+)?");
        Matcher matcher = pattern.matcher(queryString);

        StringBuilder sb = new StringBuilder();
        while (matcher.find()) {
            String fieldName = matcher.group(1);
            String fieldValue = matcher.group(2);

            if (!indexMap.containsKey(fieldName)) {
                throw new BadRequestException("Index field is not found. Index field name: " + fieldName);
            }

            IndexDef indexDef = indexMap.get(fieldName);

            if (indexDef != null && indexDef.getIndexMode() == IndexMode.ELASTICSEARCH_STORED_FIELDS) {
                throw new BadRequestException("Error in QueryStringQuery: ELASTICSEARCH_STORED_FIELDS index "
                        + "type is not supported. Index-field: " + fieldName);
            }

            if (indexDef != null && !indexDef.getFields().isEmpty()) {
                String fieldPath = indexDef.getFields().get(0);
                String fieldSuffix = fieldsWithMultipleIndexes.contains(fieldPath)
                        && indexDef.getIndexMode() == IndexMode.ELASTICSEARCH_KEYWORD ? ".keyword" : "";

                fieldPath = fieldPath.replaceAll("/\\*/", "/");
                String convertedFieldPath = fieldPath.replaceFirst("^/", "").replace("/", ".");
                convertedFieldPath = convertedFieldPath.replace(":", "\\\\\\:") + fieldSuffix;
                System.out.println("convertedFieldPath:" + convertedFieldPath);
                matcher.appendReplacement(sb, convertedFieldPath + ":"
                        + (fieldValue == null ? "" : fieldValue));
            }
        }
        matcher.appendTail(sb);

        String modifiedQueryString = sb.toString();
        String[] tokens = modifiedQueryString.split("\\s+");
        sb = new StringBuilder();

        freeTextField = freeTextField.replace(":", "\\\\:");
        for (String token : tokens) {
            if (!token.contains(":") && !Arrays.asList("and", "or", "not").contains(token.toLowerCase())) {
                sb.append(freeTextField).append(":").append(token).append(" ");
            } else {
                sb.append(token).append(" ");
            }
        }
        String finalQueryObject = sb.toString().trim();
        System.out.println("Final Query Object : " + finalQueryObject);
        return finalQueryObject;
    }
}
