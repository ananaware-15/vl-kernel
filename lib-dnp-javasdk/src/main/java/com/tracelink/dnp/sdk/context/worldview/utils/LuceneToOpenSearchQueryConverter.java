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
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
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
public class LuceneToOpenSearchQueryConverter {

    private static final ContextLogger LOGGER = DnpLoggerFactory
            .builder().createLogger(LuceneToOpenSearchQueryConverter.class);
    public static final String TO = "TO";

    /**
     * Converts a Lucene query to an OpenSearch query.
     *
     * @param query                the Lucene query to convert, must not be null
     * @param clientSchemaManager  the client schema manager, must not be null
     * @param tlCustomizationCache the customization cache, must not be null
     * @param solutionId           the solution ID, must not be null or empty
     * @param tlRedisClient        the Redis client, must not be null
     * @return a Single that emits the converted OpenSearch query object
     */
    public static Single<QueryObject> convertToOpenSearchQuery(Query query,
                                                               ClientSchemaManager clientSchemaManager,
                                                               TLCustomizationCache tlCustomizationCache,
                                                               String solutionId,
                                                               TLRedisClient tlRedisClient) {
        return Single.fromCallable(() -> {
            // Validate parameters
            validate(clientSchemaManager, tlCustomizationCache, solutionId, tlRedisClient);

            LOGGER.debug("LuceneToOpenSearchConverter.convertToOpenSearchQuery query : {}", query);

            // Extract and validate the term
            Term term = extractTerm(query);
            validateComparisonOperator(term.getComparisonOperator());

            String schemaId = Optional.ofNullable(term.getSchemaId())
                    .filter(id -> !id.isEmpty())
                    .orElseThrow(() -> new BadRequestException("Schema ID cannot be null or empty."));

            String queryStringQueryValue = Optional.ofNullable(term.getFtsInfo().getValue())
                    .filter(value -> !value.isEmpty())
                    .orElseThrow(() -> new BadRequestException("Query string value cannot be null or empty."));

            // Identify subType value from the Query
            List<String> indexSubTypeValues = identifySubTypeValuesFromQuery(queryStringQueryValue);

            // Get the schema
            Schema schema = getSchema(clientSchemaManager, tlCustomizationCache,
                    solutionId, tlRedisClient, schemaId, indexSubTypeValues);

            // Get the index-name vs index definition for base / customized ES Schema
            Map<String, IndexDef> indexMap = schema.getIndexMap();
            Objects.requireNonNull(indexMap, "LuceneToOpenSearchConverter.convertToOpenSearchQuery "
                    + "The indexMap parameter must not be null.");

            // Get the set of fields on which Normal & Keyword both type of index are applied
            Set<String> fieldsWithMultipleIndexes = getFieldsWithMultipleIndexes(indexMap);
            LOGGER.debug("LuceneToOpenSearchConverter.convertToOpenSearchQuery fieldsWithMultipleIndexes : {}",
                    fieldsWithMultipleIndexes);

            // Construct ES Query String Query from Lucene Query
            String finalESQueryStringQuery = constructESQueryStringQuery(queryStringQueryValue,
                    indexMap, schemaId + ".\\*", fieldsWithMultipleIndexes);

            // Construct ES Sort Query from Lucene one
            String finalESSortedQuery = constructESSortQuery(term.getFtsInfo().getSortFieldMap(),
                    indexMap, fieldsWithMultipleIndexes);

            // Construct ES IncludeFields from Lucene one
            String[] includeFields = constructESIncludeFields(query.getIncludeFields(), schemaId);

            // Build and return the final query object
            return buildQueryObject(query, schemaId, finalESQueryStringQuery, finalESSortedQuery, includeFields);
        }).onErrorResumeNext(e -> {
            if (e instanceof BadRequestException) {
                return Single.error(new BadRequestException("Error during Lucene to OpenSearch query translation: "
                        + e.getMessage(), e));
            } else {
                return Single.error(new InternalServerErrorException("Unexpected error during Lucene to OpenSearch "
                        + "query translation: " + e.getMessage(), e));
            }
        });
    }

    /**
     * Validates the parameters.
     *
     * @param clientSchemaManager  the client schema manager, must not be null
     * @param tlCustomizationCache the customization cache, must not be null
     * @param solutionId           the solution ID, must not be null or empty
     * @param tlRedisClient        the Redis client, must not be null
     * @throws NullPointerException if any of the required parameters are null
     */
    private static void validate(ClientSchemaManager clientSchemaManager,
                                 TLCustomizationCache tlCustomizationCache, String solutionId,
                                 TLRedisClient tlRedisClient) {
        Objects.requireNonNull(clientSchemaManager, "ClientSchemaManager must not be null.");
        Objects.requireNonNull(tlCustomizationCache, "TLCustomizationCache must not be null.");
        Objects.requireNonNull(solutionId, "Solution ID must not be null.");
        Objects.requireNonNull(tlRedisClient, "TLRedisClient must not be null.");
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
                                    String schemaId, List<String> indexSubTypeValues) throws Exception {
        if (indexSubTypeValues.size() == 1
                && !indexSubTypeValues.get(0).equals("\"\"")
                && !indexSubTypeValues.get(0).equals("null")) {
            String subType = indexSubTypeValues.get(0);
            loadCustomizationFromRedis(schemaId, subType, tlCustomizationCache,
                    solutionId, tlRedisClient, LOGGER);
            return getCustomizedSchema(clientSchemaManager, schemaId, subType, solutionId);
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
        LOGGER.debug("LuceneToOpenSearchConverter.getSchema schemaId : " + schemaId);

        Schema schema = clientSchemaManager.getSchema(schemaId);
        if (schema == null) {
            String schemaIdWithJson = schemaId.endsWith(".json") ? schemaId : schemaId + ".json";
            schema = clientSchemaManager.getSchema(schemaIdWithJson);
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
                                              String subType, String solutionId) throws Exception {
        String owningAppName = schemaId.split(":")[0];

        if (!StringUtils.isEmpty(subType)) {
            schemaId = solutionId + SchemaUtils.SUBTYPE_KEY_JOINER + owningAppName + ":" + subType;
        }

        return getSchema(clientSchemaManager, schemaId);
    }

    /**
     * To identify and retrieves the set of fields on which Normal & Keyword both type of index are applied.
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
                                                String finalSortedQuery, String[] includeFields)
            throws InternalServerErrorException {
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

        if (includeFields != null
                && includeFields.length != 0) {
            builder.withIncludeFields(includeFields);
        }

        QueryObject queryObject = builder.build();

        LOGGER.debug("Final Query Object: " + JsonObject.mapFrom(queryObject).toString());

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
                                                   ContextLogger contextLogger) throws BadRequestException {
        try {
            tlCustomizationCache.getCustomizationFromRedisWithSubType(solutionId, List.of(Pair.of(schemaId, subType)),
                    tlRedisClient, contextLogger).blockingGet();
        } catch (RuntimeException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof BadRequestException) {
                throw (BadRequestException) cause;
            } else {
                throw ex;
            }
        }
    }

    /**
     * Constructs an OpenSearch query string query from the given input query string and index map.
     *
     * @param inputQueryStringQuery       the original Lucene query string to be converted
     * @param indexMap                    a map of index definitions used to resolve field indexes
     * @param multiFieldSearchFieldName   the name of the field used for multi-field searches
     * @param fieldsWithMultipleIndexes   a set of field names that have multiple indexes
     * @return the constructed OpenSearch query string, or {@code null} if the input query is a wildcard
     * @throws BadRequestException if the input query is invalid or cannot be processed
     */
    private static String constructESQueryStringQuery(String inputQueryStringQuery, Map<String, IndexDef> indexMap,
                                                      String multiFieldSearchFieldName,
                                                      Set<String> fieldsWithMultipleIndexes)
            throws BadRequestException {

        LOGGER.debug("\"LuceneToOpenSearchConverter.constructESQueryStringQuery Query String Query (Original): "
                + inputQueryStringQuery);

        // handles case where only * is part of the query
        if (inputQueryStringQuery.equals("*")) {
            return null;
        }

        return buildESQueryStringQuery(inputQueryStringQuery, indexMap, multiFieldSearchFieldName,
                fieldsWithMultipleIndexes);

    }

    /**
     * Builds an OpenSearch query string query from the provided input query string and index map.
     *
     * @param inputQueryStringQuery       the original Lucene query string to be converted
     * @param indexMap                    a map of index definitions used to resolve field paths
     * @param multiFieldSearchFieldName   the name of the field used for multi-field searches
     * @param fieldsWithMultipleIndexes   a set of field names that have multiple indexes
     * @return the constructed OpenSearch query string, fully transformed and ready for execution
     * @throws BadRequestException if an unsupported index type is encountered or a field is not found in the index map
     */
    private static String buildESQueryStringQuery(String inputQueryStringQuery, Map<String, IndexDef> indexMap,
                                                  String multiFieldSearchFieldName,
                                                  Set<String> fieldsWithMultipleIndexes)
            throws BadRequestException {
        Pattern pattern = Pattern.compile("([^\\s:()]+):(\"(?:[^\"]|\\\\\")*\"|\\([^)]*\\)|[^()\\s]+(?::[^()\\s]+)*)");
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
                fieldPath = normalizeComplexRFTFieldPath(fieldPath);
                String convertedFieldPath = fieldPath.replaceFirst("^/", "").replace("/", ".");
                convertedFieldPath = convertedFieldPath.replace(":", "\\\\\\:") + fieldSuffix;
                fieldValue =  fieldValue == null ? "" : fieldValue.replace(":", "\\\\:");
                LOGGER.debug("LuceneToOpenSearchConverter. prepareFinalQueryStringQuery convertedFieldPath:"
                        + convertedFieldPath);
                matcher.appendReplacement(sb, convertedFieldPath + ":" + fieldValue);
            }
        }
        matcher.appendTail(sb);

        String modifiedQueryStringQuery = sb.toString();
        LOGGER.debug("LuceneToOpenSearchConverter.prepareFinalQueryStringQuery Query String Query Level 1:"
                + modifiedQueryStringQuery);
        String finalQueryStringQuery = handleMultiFieldSearchTerms(modifiedQueryStringQuery,
                multiFieldSearchFieldName);
        LOGGER.debug("LuceneToOpenSearchConverter.prepareFinalQueryStringQuery Query String Query Level 2:"
                + finalQueryStringQuery);
        return finalQueryStringQuery;
    }

    private static String handleMultiFieldSearchTerms(String modifiedQueryString, String multiFieldSearchFieldName)
            throws BadRequestException {
        String[] tokens = splitQueryString(modifiedQueryString);
        StringBuilder result = new StringBuilder();

        multiFieldSearchFieldName = escapeFieldName(multiFieldSearchFieldName);
        boolean insideRangeQuery = false;
        String prevTrimmedToken = null;

        for (String token : tokens) {
            String trimmedToken = token.trim();

            if (trimmedToken.isEmpty()) {
                continue;
            }

            insideRangeQuery = insideRangeQuery && isContinuationOfRangeQuery(trimmedToken, prevTrimmedToken);

            if (isStartOfRangeQuery(trimmedToken)) {
                insideRangeQuery = true;
                result.append(trimmedToken).append(" ");
            } else if (insideRangeQuery) {
                result.append(trimmedToken).append(" ");
                if (TO.equals(prevTrimmedToken) && !trimmedToken.endsWith("]")) {
                    throw new BadRequestException("incomplete range query");
                }

                if (TO.equals(prevTrimmedToken) && trimmedToken.endsWith("]")) {
                    insideRangeQuery = false;
                }
            } else if (isStandaloneSearchTerm(trimmedToken)) {
                result.append(multiFieldSearchFieldName).append(":").append(trimmedToken).append(" ");
            } else {
                result.append(trimmedToken).append(" ");
            }

            prevTrimmedToken = trimmedToken;
        }

        return result.toString().trim();
    }

    private static String[] splitQueryString(String queryString) {
        return queryString.split("\\s+(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
    }

    private static String escapeFieldName(String fieldName) {
        return fieldName.replace(":", "\\:");
    }

    private static boolean isContinuationOfRangeQuery(String currentToken, String previousToken) {
        return TO.equals(currentToken) || TO.equals(previousToken);
    }

    private static boolean isStartOfRangeQuery(String token) {
        String[] split = token.split(":");
        return token.contains("[") && isFieldWithColon(token)
                && token.split(":")[split.length - 1].startsWith("[");
    }

    private static boolean isStandaloneSearchTerm(String token) {
        return !isFieldWithColon(token) && !isLogicalOperator(token);
    }

    private static boolean isLogicalOperator(String token) {
        return Arrays.asList("and", "or", "not").contains(token.toLowerCase());
    }

    // To check if the token is a field with a colon followed by a value or quoted value
    private static boolean isFieldWithColon(String token) {
        // Matches a pattern with a colon and either a value or a quoted value after the colon
        return token.matches(".+:.+");
    }

    /**
     * Constructs an OpenSearch sort query from the provided Lucene sort query and index map.
     *
     * @param sortQuery                 a map containing the sort fields and their respective sort orders (true for
     *                                  ascending, false for descending)
     * @param indexMap                  a map of index definitions used to resolve field paths
     * @param fieldsWithMultipleIndexes a set of field names that have multiple indexes
     * @return the constructed OpenSearch sort query as a JSON string
     * @throws BadRequestException if an error occurs during the construction of the sort query
     */
    private static String constructESSortQuery(LinkedHashMap<String, Boolean> sortQuery, Map<String, IndexDef> indexMap,
                                               Set<String>
                                                       fieldsWithMultipleIndexes) throws BadRequestException {

        // Default sort on _score field if no sort from user
        if (sortQuery == null || sortQuery.isEmpty()) {
            return "{\"sort\":[{\"_score\":{\"order\":\"desc\"}}]}";
        }

        LOGGER.debug("LuceneToOpenSearchConverter.constructESSortQuery Original Sort Query: " + sortQuery);
        try {
            String finalESSortQuery = buildESSortQuery(sortQuery, indexMap, fieldsWithMultipleIndexes);
            LOGGER.debug("LuceneToOpenSearchConverter.constructESSortQuery Final Sort Query: " + finalESSortQuery);
            return finalESSortQuery;
        } catch (Exception e) {
            throw new BadRequestException("Error in constructing the sort query: " + e.getMessage(), e);
        }
    }

    /**
     * Builds the OpenSearch sort query from the provided Lucene sort query and index map.
     *
     * @param sortQuery              a map containing the sort fields and their respective sort orders
     *                               (true for ascending, false for descending)
     * @param indexMap               a map of index definitions used to resolve field paths
     * @param fieldsWithMultipleIndexes a set of field names that have multiple indexes
     * @return the constructed OpenSearch sort query as a JSON string
     * @throws Exception if an error occurs during the construction of the sort query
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
            fieldPath = normalizeComplexRFTFieldPath(fieldPath);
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
     * Converts the includeFields based on the specified transformation rules:
     * - If an entry starts with "data/", the first occurrence is replaced with "schemaId.".
     * - All remaining "/" are replaced with "." in the resulting string.
     *
     * @param includeFields the input containing includeFields as an array.
     * @return a String array of transformed includeFields or an empty array if input is null or empty.
     */
    private static String[] constructESIncludeFields(String[] includeFields, String schemaId) {
        if (includeFields == null || includeFields.length == 0) {
            return new String[0]; // Return an empty array if includeFields is null or empty
        }

        return Arrays.stream(includeFields)
                .map(field -> {
                    if (field.startsWith("data/")) {
                        // Replace the first "data" with "schemaId" and all "/" with "."
                        return field.replaceFirst("data", schemaId).replace("/", ".");
                    }
                    // Replace all "/" with "." for fields that do not start with "data/"
                    return field.replace("/", ".");
                })
                .toArray(String[]::new);
    }

    /**
     * Identifies the subtype values present in the provided query string.
     *
     * @param queryString the query string from which to extract index subtypes.
     * @return a list of identified index subtype values; if no subtypes are found, the list will be empty
     * @throws NullPointerException if the query string is null
     */
    private static List<String> identifySubTypeValuesFromQuery(String queryString) {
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
     * Converts a JSON array string to an array of objects.
     *
     * @param jsonArray the JSON array string to be converted to an object array.
     * @return an array of objects extracted from the JSON array.
     * @throws InternalServerErrorException if an error occurs during JSON parsing.
     * @throws NullPointerException         if the input JSON array string is null.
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

    /**
     * Transforms the given field path by appending a fixed suffix
     * "TracelinkComplexRFTDataProperties" to the last field name segment before '#',
     * and replacing the '#' with a '/'.
     *
     * Example:
     * Input:  /path/to/document#fileSize
     * Output: /path/to/documentTracelinkComplexRFTDataProperties/fileSize
     *
     * This transformation is applied only if the path contains at least two slashes
     * and the last segment contains exactly one '#' character.
     *
     * @param fieldPath the original field path
     * @return the transformed field path if it matches the criteria; otherwise, the original field path
     */
    public static String normalizeComplexRFTFieldPath(String fieldPath) {
        if (StringUtils.countMatches(fieldPath, "/") >= 2) {
            int lastSlashIdx = fieldPath.lastIndexOf('/');
            String fieldName = fieldPath.substring(lastSlashIdx + 1); // e.g., document#fileSize

            // Check if it's a complex RFT field (contains exactly one '#')
            if (StringUtils.countMatches(fieldName, "#") == 1) {
                String[] parts = fieldName.split("#", 2); // [document, fileSize]
                String transformedSegment = parts[0] + "TracelinkComplexRFTDataProperties/" + parts[1];
                return fieldPath.substring(0, lastSlashIdx + 1) + transformedSegment;
            }
        }
        return fieldPath;
    }

}
