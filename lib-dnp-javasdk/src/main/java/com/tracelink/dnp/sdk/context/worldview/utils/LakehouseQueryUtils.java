package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.wv.utils.model.lakehouse.LakehouseField;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMeta;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public final class LakehouseQueryUtils {

    private static final Pattern FIELD_PATTERN = Pattern.compile("([A-Za-z0-9_$.]+)\\s*:");

    private LakehouseQueryUtils() {
    }

    public static Term extractSingleLuceneFtsTerm(Query query) {
        if (query == null || query.getPredicates() == null || query.getPredicates().size() != 1) {
            throw new IllegalArgumentException("Query must contain exactly one predicate");
        }

        Predicate predicate = query.getPredicates().get(0);
        if (predicate.getClauses() == null || predicate.getClauses().size() != 1) {
            throw new IllegalArgumentException("Query predicate must contain exactly one clause");
        }

        Clause clause = predicate.getClauses().get(0);
        if (!(clause instanceof Term)) {
            throw new IllegalArgumentException("Query clause must be a Term");
        }

        Term term = (Term) clause;
        if (term.getComparisonOperator() != ComparisonOperator.LUCENE_FTS) {
            throw new IllegalArgumentException("Query clause must use comparisonOperator LUCENE_FTS");
        }

        return term;
    }

    public static String extractLuceneFilter(Query query) {
        Term term = extractSingleLuceneFtsTerm(query);
        if (term.getFtsInfo() == null || term.getFtsInfo().getValue() == null
                || term.getFtsInfo().getValue().isBlank()) {
            throw new IllegalArgumentException("LUCENE_FTS query must include ftsInfo.value");
        }
        return term.getFtsInfo().getValue();
    }

    public static boolean containsSubtypeFilter(String luceneFilter) {
        return extractFieldNamesFromLuceneFilter(luceneFilter).contains(LuceneFilterConversion.INDEX_LUCENE_SUBTYPE);
    }

    public static Map<String, String> buildFieldTypeMapFromLuceneFilter(
            String luceneFilter,
            List<LakehouseField> lakehouseFields) {

        Set<String> fieldsInFilter = extractFieldNamesFromLuceneFilter(luceneFilter);
        Map<String, String> availableFields = flattenFieldMap(lakehouseFields);

        Map<String, String> result = new LinkedHashMap<>();
        for (String fieldName : fieldsInFilter) {
            if (LuceneFilterConversion.INDEX_LUCENE_SUBTYPE.equals(fieldName)) {
                continue;
            }

            String modelDataType = availableFields.get(fieldName);
            if (modelDataType == null) {
                throw new IllegalArgumentException("Field in lucene filter not found in lakehouse fields: "
                        + fieldName);
            }
            result.put(fieldName, modelDataType);
        }

        return result;
    }

    public static Map<String, String> flattenFieldMap(List<LakehouseField> fields) {
        LinkedHashMap<String, String> output = new LinkedHashMap<>();
        if (fields == null) {
            return output;
        }
        for (LakehouseField field : fields) {
            collectFieldTypes(field, output);
        }
        return output;
    }

    public static String buildSelectClause(Query query, Set<String> availableFields) {
        String[] includeFields = query == null ? null : query.getIncludeFields();
        if (includeFields == null || includeFields.length == 0) {
            return "*";
        }

        List<String> selected = new ArrayList<>();
        for (String includeField : includeFields) {
            String normalized = normalizeIncludeField(includeField);
            if (availableFields != null && !availableFields.isEmpty() && !availableFields.contains(normalized)) {
                throw new IllegalArgumentException("includeField is not available: " + includeField);
            }
            selected.add(normalized);
        }
        return selected.stream()
                .map(LakehouseQueryUtils::quoteIdentifier)
                .collect(Collectors.joining(", "));
    }

    public static String buildOrderByClause(Query query, Set<String> availableFields) {
        Term term = extractSingleLuceneFtsTerm(query);
        if (term.getFtsInfo() == null || term.getFtsInfo().getSortFieldMap() == null
                || term.getFtsInfo().getSortFieldMap().isEmpty()) {
            return "";
        }

        return term.getFtsInfo().getSortFieldMap().entrySet().stream()
                .map(entry -> {
                    String field = normalizeIncludeField(entry.getKey());
                    if (availableFields != null && !availableFields.isEmpty() && !availableFields.contains(field)) {
                        throw new IllegalArgumentException("sort field is not available: " + entry.getKey());
                    }
                    return quoteIdentifier(field) + " " + toSqlSortDirection(entry.getValue());
                })
                .collect(Collectors.joining(", "));
    }

    public static String quoteIdentifier(String identifier) {
        if (identifier == null || identifier.isBlank()) {
            throw new IllegalArgumentException("Identifier cannot be blank");
        }
        return "`" + identifier.replace("`", "``") + "`";
    }

    public static String buildSelectStatement(LakehouseModelMeta metadata, Query query) {
        String luceneFilter = extractLuceneFilter(query);
        Map<String, String> fieldTypes = buildFieldTypeMapFromLuceneFilter(
                luceneFilter,
                metadata.getLakehouseDefinition().getFields()
        );
        String whereClause = new LuceneFilterConversion(luceneFilter, fieldTypes).getSqlClause();
        Set<String> availableFields = new LinkedHashSet<>(
                flattenFieldMap(metadata.getLakehouseDefinition().getFields()).keySet());
        String selectClause = buildSelectClause(query, availableFields);
        String orderByClause = buildOrderByClause(query, availableFields);

        StringBuilder sql = new StringBuilder()
                .append("SELECT ")
                .append(selectClause)
                .append("\nFROM ")
                .append(metadata.getDbName())
                .append(".")
                .append(metadata.getDbName() + "." + metadata.getTableName());

        if (!whereClause.isBlank()) {
            sql.append("\nWHERE ").append(whereClause);
        }
        if (!orderByClause.isBlank()) {
            sql.append("\nORDER BY ").append(orderByClause);
        }
        return sql.toString();
    }

    private static Set<String> extractFieldNamesFromLuceneFilter(String luceneFilter) {
        Matcher matcher = FIELD_PATTERN.matcher(luceneFilter);
        Set<String> fieldNames = new LinkedHashSet<>();
        while (matcher.find()) {
            fieldNames.add(matcher.group(1));
        }
        return fieldNames;
    }

    private static void collectFieldTypes(LakehouseField field, Map<String, String> output) {
        if (field == null) {
            return;
        }
        if (field.getFieldName() != null && field.getModelDataType() != null) {
            output.put(field.getFieldName(), field.getModelDataType());
        }
        if (field.getSubFields() != null) {
            for (LakehouseField subField : field.getSubFields()) {
                collectFieldTypes(subField, output);
            }
        }
        if (field.getArrayElementField() != null) {
            collectFieldTypes(field.getArrayElementField(), output);
        }
    }

    private static String normalizeIncludeField(String includeField) {
        if (includeField == null || includeField.isBlank()) {
            throw new IllegalArgumentException("Field cannot be blank");
        }
        if (includeField.contains("/")) {
            return includeField.replace('/', '.');
        }
        return includeField;
    }

    private static String toSqlSortDirection(Object sortOrderValue) {
        if (sortOrderValue == null) {
            throw new IllegalArgumentException("sort order cannot be null");
        }

        String raw = sortOrderValue.toString().toUpperCase(Locale.ROOT);

        if ("ASCENDING".equals(raw) || "TRUE".equals(raw)) {
            return "ASC";
        }
        if ("DESCENDING".equals(raw) || "FALSE".equals(raw)) {
            return "DESC";
        }

        throw new IllegalArgumentException("Unsupported sort order: " + sortOrderValue);
    }
}
