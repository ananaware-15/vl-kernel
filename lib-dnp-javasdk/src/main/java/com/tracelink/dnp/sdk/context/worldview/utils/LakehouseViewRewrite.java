package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.wv.utils.model.lakehouse.LakehouseDefinition;
import com.tracelink.wv.utils.model.lakehouse.LakehouseField;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMeta;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class LakehouseViewRewrite {

    private static final Set<String> EXCLUDED_VALIDATION_FIELDS = Set.of(
            "data.fkPartnerNetworkNodeIds",
            "data.fkProcessNetworkId"
    );

    private static final Pattern PROJECTED_COLUMN_PATTERN =
            Pattern.compile("(?i)\\bas\\s+([a-zA-Z0-9_$.]+)");

    private final LakehouseModelMeta lakehouseViewModel;
    private final Map<String, String> fieldTypes;
    private final String viewDefinition;
    private final Set<String> projectedColumns;

    public LakehouseViewRewrite(LakehouseModelMeta lakehouseViewModel) {
        this.lakehouseViewModel = Objects.requireNonNull(lakehouseViewModel, "lakehouseViewModel cannot be null");

        LakehouseDefinition definition = Objects.requireNonNull(
                lakehouseViewModel.getLakehouseDefinition(),
                "Lakehouse definition cannot be null"
        );

        this.viewDefinition = requireNonBlank(
                "SELECT unix_timestamp(date_trunc('day', to_datetime(eventtime))) AS `data.eventTime`,\n"
                        + "       applicationname AS `data.applicationName`,\n"
                        + "       agentid AS `data.agentId`,\n"
                        + "       sum(metricvalue) AS `data.metricValue`\n"
                        + " FROM tlqeobservabilitycounter\n"
                        + " GROUP BY 1, 2, 3",
                "Lakehouse viewDefinition cannot be empty"
        );

        List<LakehouseField> fields = Objects.requireNonNull(
                definition.getFields(),
                "Lakehouse definition fields cannot be null"
        );

        LinkedHashMap<String, String> collectedFieldTypes = new LinkedHashMap<>();
        for (LakehouseField field : fields) {
            collectFieldTypes(field, collectedFieldTypes);
        }
        this.fieldTypes = Collections.unmodifiableMap(collectedFieldTypes);
        this.projectedColumns = Collections.unmodifiableSet(extractProjectedColumns(viewDefinition));

        //validateModelFieldsAgainstView();
    }

    public String getSelectStatement(Query query) {
        String luceneFilter = LakehouseQueryUtils.extractLuceneFilter(query);
        String whereClause = new LuceneFilterConversion(luceneFilter, fieldTypes).getSqlClause();
        String selectClause = LakehouseQueryUtils.buildSelectClause(query, projectedColumns);
        String orderByClause = LakehouseQueryUtils.buildOrderByClause(query, projectedColumns);

        StringBuilder sql = new StringBuilder()
                .append("SELECT ")
                .append(selectClause)
                .append("\nFROM (\n")
                .append(viewDefinition)
                .append("\n) lakehouse_view");

        if (!whereClause.isBlank()) {
            sql.append("\nWHERE ").append(whereClause);
        }

        if (!orderByClause.isBlank()) {
            sql.append("\nORDER BY ").append(orderByClause);
        }

        return sql.toString();
    }

    private void validateModelFieldsAgainstView() {
        List<String> missing = fieldTypes.keySet().stream()
                .filter(this::shouldValidateModelField)
                .filter(field -> !projectedColumns.contains(field))
                .collect(Collectors.toList());

        if (!missing.isEmpty()) {
            throw new IllegalArgumentException(
                    "Lakehouse viewDefinition is missing projected columns for model fields: " + missing
            );
        }
    }

    private boolean shouldValidateModelField(String fieldName) {
        if (fieldName == null || fieldName.isBlank()) {
            return false;
        }
        if (EXCLUDED_VALIDATION_FIELDS.contains(fieldName)) {
            return false;
        }
        if (!fieldName.startsWith("data.")) {
            return false;
        }
        return true;
    }

    private void collectFieldTypes(LakehouseField field, Map<String, String> output) {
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

    private Set<String> extractProjectedColumns(String sql) {
        LinkedHashSet<String> columns = new LinkedHashSet<>();
        Matcher matcher = PROJECTED_COLUMN_PATTERN.matcher(sql);
        while (matcher.find()) {
            columns.add(matcher.group(1));
        }
        return columns;
    }

    private String requireNonBlank(String value, String message) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(message);
        }
        return value;
    }
}
