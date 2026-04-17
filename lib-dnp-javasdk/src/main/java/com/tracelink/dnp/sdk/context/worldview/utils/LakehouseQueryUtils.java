package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.wv.utils.model.lakehouse.LakehouseField;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class LakehouseQueryUtils {

    public static Map<String, String> buildFieldTypeMapFromLuceneFilter(
            String luceneFilter,
            List<LakehouseField> lakehouseFields) {

        Set<String> fieldsInFilter = extractFieldNamesFromLuceneFilter(luceneFilter);

        Map<String, String> availableFields = flattenLakehouseFields(lakehouseFields).stream()
                .collect(Collectors.toMap(
                        LakehouseField::getFieldName,
                        LakehouseField::getModelDataType,
                        (left, right) -> left,
                        LinkedHashMap::new
                ));

        Map<String, String> result = new LinkedHashMap<>();

        for (String fieldName : fieldsInFilter) {
            if ("indexLuceneSubType".equals(fieldName)) {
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

    private static Set<String> extractFieldNamesFromLuceneFilter(String luceneFilter) {
        Pattern pattern = Pattern.compile("([A-Za-z0-9_$.]+)\\s*:");
        Matcher matcher = pattern.matcher(luceneFilter);

        Set<String> fieldNames = new LinkedHashSet<>();
        while (matcher.find()) {
            fieldNames.add(matcher.group(1));
        }
        return fieldNames;
    }

    private static List<LakehouseField> flattenLakehouseFields(List<LakehouseField> fields) {
        List<LakehouseField> flattened = new ArrayList<>();
        for (LakehouseField field : fields) {
            flattenLakehouseField(field, flattened);
        }
        return flattened;
    }

    private static void flattenLakehouseField(LakehouseField field, List<LakehouseField> output) {
        output.add(field);

        if (field.getSubFields() != null && !field.getSubFields().isEmpty()) {
            for (LakehouseField subField : field.getSubFields()) {
                flattenLakehouseField(subField, output);
            }
        }

        if (field.getArrayElementField() != null) {
            flattenLakehouseField(field.getArrayElementField(), output);
        }
    }
}
