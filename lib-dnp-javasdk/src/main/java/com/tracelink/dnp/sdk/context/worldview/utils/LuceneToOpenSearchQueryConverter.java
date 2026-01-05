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

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.Map;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;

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
            ESQueryConverterUtils.validate(clientSchemaManager, tlCustomizationCache, solutionId, tlRedisClient);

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
            List<String> indexSubTypeValues = ESQueryConverterUtils
                    .identifySubTypeValuesFromQuery(queryStringQueryValue);

            // Get the schema
            Schema schema = ESQueryConverterUtils.getSchema(clientSchemaManager, tlCustomizationCache,
                    solutionId, tlRedisClient, schemaId, indexSubTypeValues, LOGGER);

            // Get the index-name vs index definition for base / customized ES Schema
            Map<String, IndexDef> indexMap = schema.getIndexMap();
            Objects.requireNonNull(indexMap, "LuceneToOpenSearchConverter.convertToOpenSearchQuery "
                    + "The indexMap parameter must not be null.");

            // Get the set of fields on which Normal & Keyword both type of index are applied
            Set<String> fieldsWithMultipleIndexes = getFieldsWithMultipleIndexes(indexMap);
            LOGGER.debug("LuceneToOpenSearchConverter.convertToOpenSearchQuery fieldsWithMultipleIndexes : {}",
                    fieldsWithMultipleIndexes);

            // Construct ES Query String Query from Lucene Query
            String finalESQueryStringQuery = ESQueryConverterUtils.constructESQueryStringQuery(queryStringQueryValue,
                    indexMap, schemaId + ".\\*", fieldsWithMultipleIndexes, LOGGER);

            // Construct ES Sort Query from Lucene one
            String finalESSortedQuery = constructESSortQuery(term.getFtsInfo().getSortFieldMap(),
                    indexMap, fieldsWithMultipleIndexes);

            // Construct ES IncludeFields from Lucene one
            String[] includeFields = ESQueryConverterUtils.constructESIncludeFields(query.getIncludeFields(), schemaId);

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
            fieldPath = ESQueryConverterUtils.normalizeComplexRFTFieldPath(fieldPath);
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

}
