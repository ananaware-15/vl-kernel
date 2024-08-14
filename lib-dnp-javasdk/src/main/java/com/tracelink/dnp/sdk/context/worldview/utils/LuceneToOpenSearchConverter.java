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
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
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

/**
 * This class is to convert the lucene query {@link Query} to opensearch query {@link QueryObject}
 */
public class LuceneToOpenSearchConverter {

    private static final ContextLogger LOGGER = DnpLoggerFactory
            .builder().createLogger(LuceneToOpenSearchConverter.class);

    /**
     * Converts a Lucene query to an OpenSearch query.
     *
     * @param query                the Lucene query to convert, must not be null
     * @param clientSchemaManager  the client schema manager, must not be null
     * @param tlCustomizationCache the customization cache, must not be null
     * @param solutionId           the solution ID, must not be null or empty
     * @param tlRedisClient        the Redis client, must not be null
     * @param contextLogger        the context logger, must not be null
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

                LOGGER.info("LuceneToOpenSearchConverter.convertToOpenSearchQuery query : {}", query);

                // Extract and validate the term
                Term term = extractTerm(query);
                validateComparisonOperator(term.getComparisonOperator());

                String schemaId = Optional.ofNullable(term.getSchemaId())
                        .filter(id -> !id.isEmpty())
                        .orElseThrow(() -> new BadRequestException("Schema ID cannot be null or empty."));

                String queryStringQueryValue = Optional.ofNullable(term.getFtsInfo().getValue())
                        .filter(value -> !value.isEmpty())
                        .orElseThrow(() -> new BadRequestException("Query string value cannot be null or empty."));

                // Identify index subTypes
                List<String> indexSubTypeValues = identifyIndexSubTypes(queryStringQueryValue);

                // Get the schema
                Schema schema = getSchema(clientSchemaManager, tlCustomizationCache,
                        solutionId, tlRedisClient, contextLogger, schemaId, indexSubTypeValues);

                // Get the index-name vs index definition for base / custom ES Schema
                Map<String, IndexDef> indexMap = schema.getIndexMap();
                Objects.requireNonNull(indexMap, "LuceneToOpenSearchConverter.convertToOpenSearchQuery "
                        + "The indexMap parameter must not be null.");

                // Get the set of fields that are present in multiple indexes
                Set<String> fieldsWithMultipleIndexes = getFieldsWithMultipleIndexes(indexMap);
                LOGGER.info("LuceneToOpenSearchConverter.convertToOpenSearchQuery fieldsWithMultipleIndexes : {}",
                        fieldsWithMultipleIndexes);

                // Construct ES Query String Query from Lucene Query
                String finalESQueryStringQuery = constructESQueryStringQuery(queryStringQueryValue,
                        indexMap, schemaId + ".\\*", fieldsWithMultipleIndexes);

                // Construct ES Sort Query from Lucene one
                String finalESSortedQuery = constructESSortQuery(term.getFtsInfo().getSortFieldMap(),
                        indexMap, fieldsWithMultipleIndexes);

                // Build and emit the final query object
                QueryObject finalQueryObject = buildQueryObject(query, schemaId, finalESQueryStringQuery,
                        finalESSortedQuery);
                emitter.onSuccess(finalQueryObject);
            } catch (BadRequestException e) {
                emitter.onError(new BadRequestException("Error during Lucene to OpenSearch query translation: "
                        + e.getMessage(), e));
            } catch (InternalServerErrorException e) {
                emitter.onError(e);
            } catch (Exception e) {
                emitter.onError(new InternalServerErrorException("Unexpected error during Lucene to OpenSearch "
                        + "query translation", e));
            }
        });
    }

    /**
     * Validates the input parameters.
     *
     * @param query                the Lucene query to convert, must not be null
     * @param clientSchemaManager  the client schema manager, must not be null
     * @param tlCustomizationCache the customization cache, must not be null
     * @param solutionId           the solution ID, must not be null or empty
     * @param tlRedisClient        the Redis client, must not be null
     * @param contextLogger        the context logger, must not be null
     * @throws NullPointerException if any of the required parameters are null
     */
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

    /**
     * Extracts the first term from the Lucene query.
     *
     * @param query the Lucene query to extract the term from
     * @return the extracted term
     * @throws BadRequestException if the query structure is invalid
     */
    private static Term extractTerm(Query query) throws BadRequestException {
        try {
            return (Term) query.getPredicates().get(0).getClauses().get(0);
        } catch (Exception e) {
            throw new BadRequestException("Invalid query structure. Failed to extract term from query.", e);
        }
    }

    /**
     * Validates the comparison operator to ensure it is supported.
     *
     * @param comparisonOperator the comparison operator to validate
     * @throws BadRequestException if the comparison operator is not LUCENE_FTS
     */
    private static void validateComparisonOperator(ComparisonOperator comparisonOperator) throws BadRequestException {
        if (comparisonOperator != ComparisonOperator.LUCENE_FTS) {
            throw new BadRequestException("Only LUCENE_FTS type query is supported for OpenSearch! "
                    + "comparisonOperator: " + comparisonOperator);
        }
    }

    /**
     * Retrieves the appropriate schema based on the provided parameters and index subType values.
     *
     * @param clientSchemaManager  the client schema manager, used to retrieve schema definitions, must not be null
     * @param tlCustomizationCache the customization cache, used to handle schema customizations, must not be null
     * @param solutionId           the solution ID, representing the current solution, must not be null or empty
     * @param tlRedisClient        the Redis client, used for caching operations, must not be null
     * @param contextLogger        the context logger, used for logging, must not be null
     * @param schemaId             the schema ID, identifying the schema to retrieve, must not be null or empty
     * @param indexSubTypeValues   the list of index sub-type values, used to determine schema variations, must not
     *                             be null
     * @return the retrieved schema based on the provided parameters
     * @throws BadRequestException if the schema cannot be found
     * @throws Exception           if an unexpected error occurs during schema retrieval
     */
    private static Schema getSchema(ClientSchemaManager clientSchemaManager,
                                    TLCustomizationCache tlCustomizationCache,
                                    String solutionId, TLRedisClient tlRedisClient,
                                    ContextLogger contextLogger,
                                    String schemaId, List<String> indexSubTypeValues) throws Exception {
        if (indexSubTypeValues.size() == 1
                && !indexSubTypeValues.get(0).equals("\"\"")
                && !indexSubTypeValues.get(0).equals("null")) {
            String subType = indexSubTypeValues.get(0);
            loadCustomizationFromRedis(schemaId, subType, tlCustomizationCache,
                    solutionId, tlRedisClient, contextLogger);
            return getCustomizedSchema(clientSchemaManager, schemaId, subType);
        } else {
            return getSchema(clientSchemaManager, schemaId);
        }
    }

    /**
     * Retrieves the schema based on the provided schema ID.
     *
     * @param clientSchemaManager the client schema manager
     * @param schemaId            the schema ID
     * @return the schema based on the provided schema ID
     * @throws Exception if an unexpected error occurs during schema retrieval
     */
    private static Schema getSchema(ClientSchemaManager clientSchemaManager, String schemaId) throws Exception {
        LOGGER.info("LuceneToOpenSearchConverter.getSchema schemaId : " + schemaId);

        Schema schema = clientSchemaManager.getESSchema(schemaId);
        if (schema == null) {
            String schemaIdWithJson = schemaId.endsWith(".json") ? schemaId : schemaId + ".json";
            schema = clientSchemaManager.getESSchema(schemaIdWithJson);
        }

        if (schema == null) {
            throw new BadRequestException("Schema is not found. Schema Id: " + schemaId);
        }

        return schema;
    }

    /**
     * Retrieves a customized es schema based on the schemaId and subType.
     *
     * @param clientSchemaManager the client schema manager
     * @param schemaId            the schema ID
     * @param subType             the subtype
     * @return the customized es schema based on the provided schema ID and sub-type
     * @throws Exception if an unexpected error occurs during schema retrieval
     */
    private static Schema getCustomizedSchema(ClientSchemaManager clientSchemaManager, String schemaId,
                                              String subType) throws Exception {
        String owningAppName = schemaId.split(":")[0];

        if (!StringUtils.isEmpty(subType)) {
            schemaId = owningAppName + ":" + subType;
        }

        return getSchema(clientSchemaManager, schemaId);
    }

    /**
     * To identify and retrieves the set of fields that are present in multiple indexes.
     *
     * @param indexMap A map where keys are index names and values are {@code IndexDef} objects representing
     *                 index definitions.
     * @return A set of field names that are associated with multiple indexes. Returns an empty set if no such
     *      fields are found.
     * @throws IllegalArgumentException if {@code indexMap} is null.
     */
    private static Set<String> getFieldsWithMultipleIndexes(Map<String, IndexDef> indexMap) {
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
                                                String finalSortedQuery) throws InternalServerErrorException {
        Objects.requireNonNull(query, "Query parameter must not be null.");
        if (schemaId.trim().isEmpty()) {
            throw new IllegalArgumentException("Schema ID must not be empty.");
        }

        QueryObject.Builder builder = QueryObject.builder(schemaId, finalQueryStringQueryValue);

        if (finalSortedQuery != null && !finalSortedQuery.trim().isEmpty()) {
            builder.withSortingQuery(finalSortedQuery);
        }

        builder.withResultSize(query.getMaximumResults());

        if (query.getPagingInfo() != null
                && !query.getPagingInfo().isEmpty()
                && !query.getPagingInfo().equals("\"\"")
                && !query.getPagingInfo().equals("null")) {
            builder.withSearchAfter(convertJsonArrayToObjectArray(query.getPagingInfo()));
        }

        QueryObject queryObject = builder.build();

        LOGGER.info("Final Query Object: " + JsonObject.mapFrom(queryObject).toString());

        return queryObject;
    }

    /**
     * Loads customization data for ES Schema from Redis for a given schema ID and subType.
     *
     * @param schemaId             the schema ID to load customization for.
     * @param subType              the subtype to load customization for.
     * @param tlCustomizationCache the customization cache, used to store and retrieve customizations
     * @param solutionId           the solution ID, representing the current solution.
     * @param tlRedisClient        the Redis client, used to interact with Redis.
     * @param contextLogger        the context logger, used for logging during the operation.
     */
    private static void loadCustomizationFromRedis(String schemaId,
                                                   String subType,
                                                   TLCustomizationCache tlCustomizationCache,
                                                   String solutionId,
                                                   TLRedisClient tlRedisClient,
                                                   ContextLogger contextLogger) {
        tlCustomizationCache.getCustomizationFromRedisWithSubType(solutionId, List.of(Pair.of(schemaId, subType)),
                tlRedisClient, contextLogger).blockingGet();
    }

    /**
     * Modifies the query string by replacing index names with field paths and adding necessary field suffixes.
     *
     * @param inputQueryStringQuery     the original query string to be modified
     * @param indexMap                  the map containing index definitions
     * @param multiFieldSearchFieldName the name of the field used to search across the field for a schema
     * @param fieldsWithMultipleIndexes a set of fields that have multiple indexes
     * @return the modified query string with replaced index names by field paths
     * @throws BadRequestException if an error occurs while modifying the query string
     */
    private static String constructESQueryStringQuery(String inputQueryStringQuery, Map<String, IndexDef> indexMap,
                                                      String multiFieldSearchFieldName,
                                                      Set<String> fieldsWithMultipleIndexes)
            throws BadRequestException {

        LOGGER.info("\"LuceneToOpenSearchConverter.constructESQueryStringQuery Query String Query (Original): "
                + inputQueryStringQuery);

        // handles case where only * is part of the query
        if (inputQueryStringQuery.equals("*")) {
            return null;
        }

        return buildESQueryStringQuery(inputQueryStringQuery, indexMap,
                multiFieldSearchFieldName, fieldsWithMultipleIndexes);

    }

    /**
     * Prepares the final query string query
     * 1. Replaces index names with field paths in the query string
     * 2. Adds suffixes for standalone search term. E.g. schema.*:search-term
     *
     * @param inputQueryStringQuery     the original query string
     * @param indexMap                  the map containing index definitions
     * @param multiFieldSearchFieldName the name of the field used to search across the field for a schema
     * @param fieldsWithMultipleIndexes a set of fields that have multiple indexes
     * @return the query string with index names replaced by field paths and suffixes
     * @throws BadRequestException if the query string contains unsupported index fields
     */
    private static String buildESQueryStringQuery(String inputQueryStringQuery, Map<String, IndexDef> indexMap,
                                                  String multiFieldSearchFieldName,
                                                  Set<String> fieldsWithMultipleIndexes)
            throws BadRequestException {
        Pattern pattern = Pattern.compile("([^\\s:()]+):([^\\s:()]+)?");
        Matcher matcher = pattern.matcher(inputQueryStringQuery);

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
                LOGGER.info("LuceneToOpenSearchConverter. prepareFinalQueryStringQuery convertedFieldPath:"
                        + convertedFieldPath);
                matcher.appendReplacement(sb, convertedFieldPath + ":"
                        + (fieldValue == null ? "" : fieldValue));
            }
        }
        matcher.appendTail(sb);

        String modifiedQueryStringQuery = sb.toString();
        LOGGER.info("LuceneToOpenSearchConverter.prepareFinalQueryStringQuery Query String Query Level 1:"
                + modifiedQueryStringQuery);
        String finalQueryStringQuery = handleMultiFieldSearchTerms(modifiedQueryStringQuery,
                multiFieldSearchFieldName);
        LOGGER.info("LuceneToOpenSearchConverter.prepareFinalQueryStringQuery Query String Query Level 2:"
                + finalQueryStringQuery);
        return finalQueryStringQuery;
    }

    private static String handleMultiFieldSearchTerms(String modifiedQueryString,
                                                      String multiFieldSearchFieldName) {
        String[] tokens = modifiedQueryString.split("\\s+(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
        StringBuilder sb = new StringBuilder();

        multiFieldSearchFieldName = multiFieldSearchFieldName.replace(":", "\\:");

        for (String token : tokens) {
            if (isStandaloneSearchTerm(token)) {
                sb.append(multiFieldSearchFieldName).append(":").append(token).append(" ");
            } else {
                sb.append(token).append(" ");
            }
        }

        return sb.toString().trim();
    }

    // To check if a token is a standalone search term
    private static boolean isStandaloneSearchTerm(String token) {
        // Check if the token is not a field-value pair (doesn't contain a colon followed by a non-quoted value)
        // and is not a logical operator
        return !isFieldWithColon(token)
                && !Arrays.asList("and", "or", "not").contains(token.toLowerCase());
    }

    // To check if the token is a field with a colon followed by a value or quoted value
    private static boolean isFieldWithColon(String token) {
        // Matches a pattern with a colon and either a value or a quoted value after the colon
        return token.matches(".+:.+");
    }

    /**
     * Prepares the Elasticsearch sort query by converting it into a format suitable for Elasticsearch.
     *
     * @param sortQuery                 a map representing the sort criteria, where the key is the field name and the
     *                                  value is the sort order (true for ascending, false for descending)
     * @param indexMap                  a map containing index definitions for each field
     * @param fieldsWithMultipleIndexes a set of fields that have multiple indexes
     * @return the converted sort query as a string, or null if the input sort query is empty
     * @throws BadRequestException  if an error occurs during processing or if the sort query is invalid
     * @throws NullPointerException if any of the required parameters are null
     */
    private static String constructESSortQuery(LinkedHashMap<String, Boolean> sortQuery, Map<String, IndexDef> indexMap,
                                               Set<String>
                                                       fieldsWithMultipleIndexes) throws BadRequestException {

        // Default sort on score
        if (sortQuery == null || sortQuery.isEmpty()) {
            return "{\"sort\":[{\"_score\":{\"order\":\"desc\"}}]}";
        }

        LOGGER.info("LuceneToOpenSearchConverter.constructESSortQuery Original Sort Query: " + sortQuery);
        try {
            String finalESSortQuery = buildESSortQuery(sortQuery, indexMap, fieldsWithMultipleIndexes);
            LOGGER.info("LuceneToOpenSearchConverter.constructESSortQuery Final Sort Query: " + finalESSortQuery);
            return finalESSortQuery;
        } catch (Exception e) {
            throw new BadRequestException("Error in constructing the sort query: " + e.getMessage(), e);
        }
    }

    /**
     * Converts the sort query into a format that Elasticsearch can interpret, replacing index names
     * with field paths and adding necessary suffixes.
     *
     * @param sortQuery                 a map representing the sort criteria
     * @param indexMap                  a map containing index definitions for each field
     * @param fieldsWithMultipleIndexes a set of fields that have multiple indexes, must not be null
     * @return the converted sort query as a string
     * @throws Exception if an error occurs during processing
     */
    private static String buildESSortQuery(
            Map<String, Boolean> sortQuery,
            Map<String, IndexDef> indexMap,
            Set<String> fieldsWithMultipleIndexes) throws Exception {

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
            String sortFieldSuffix = getSortFieldSuffix(fieldPath, fieldType, indexMode, fieldsWithMultipleIndexes,
                    indexName);

            fieldPath = fieldPath.replaceAll("/\\*/", "/");
            String convertedFieldPath = fieldPath.replaceFirst("^/", "").replace("/", ".");
            String order = entry.getValue() ? "asc" : "desc";

            sb.append("{\"").append(convertedFieldPath).append(sortFieldSuffix).append("\":")
                    .append("{\"order\":\"").append(order).append("\"}},");
        }

        if (sb.length() > 8 && sb.charAt(sb.length() - 1) == ',') {
            sb.setLength(sb.length() - 1);
        }

        sb.append("]}");
        return sb.toString();
    }

    /**
     * Determines the appropriate field suffix based on the index type, mode, and whether the field is in
     * multiple indexes.
     *
     * @param fieldPath                 the field path being processed, must not be null
     * @param fieldType                 the type of the field (e.g., LEXICAL, TEXT), must not be null
     * @param indexMode                 the mode of the index (e.g., ELASTICSEARCH_KEYWORD), must not be null
     * @param fieldsWithMultipleIndexes a set of fields that have multiple indexes, must not be null
     * @param indexName                 the name of the index field, must not be null
     * @return the appropriate field suffix as a string
     * @throws BadRequestException if the index mode or field type is unsupported in the current context
     */
    private static String getSortFieldSuffix(String fieldPath, IndexType fieldType, IndexMode indexMode,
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

    /**
     * Identifies the index subtypes present in the provided query string.
     * <p>
     * This method searches the query string for occurrences of the pattern "index-subType:value"
     * and extracts the subtype values.
     *
     * @param queryString the query string from which to extract index subtypes, must not be null
     * @return a list of identified index subtype values; if no subtypes are found, the list will be empty
     * @throws NullPointerException if the query string is null
     */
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

    /**
     * Converts a JSON array represented as a string into an array of objects.
     * <p>
     * This method parses the JSON array string and converts each element into the appropriate object type
     * (e.g., number or text) and returns an array containing these objects.
     *
     * @param jsonArray the JSON array string to be converted, must not be null
     * @return an array of objects representing the elements of the JSON array
     * @throws NullPointerException if the JSON array string is null
     * @throws RuntimeException     if there is an error parsing the JSON array string
     */
    private static Object[] convertJsonArrayToObjectArray(String jsonArray) throws InternalServerErrorException {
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
            throw new InternalServerErrorException("Error parsing JSON array: " + e.getMessage(), e);
        }

        return list.toArray();
    }


}
