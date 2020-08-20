package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.SortField;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import org.apache.commons.codec.binary.StringUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The TLDB Term.
 */
public class TLDBTerm implements Clause {
    private ComparisonOperator comparisonOperator;
    private String schemaId;
    private String attributeName;
    private Object[] constants;
    private TLDBFtsInfo ftsInfo;

    /**
     * Gets the comparison operator.
     * @return comparison operator
     */
    @HostAccess.Export
    public String getComparisonOperator() {
        return this.comparisonOperator.name();
    }

    /**
     * Sets the comparison operator
     * @param value the comparison operator
     */
    @HostAccess.Export
    public void setComparisonOperator(String value) {
        this.comparisonOperator = ComparisonOperator.valueOf(value);
    }

    /**
     * Builds TLDBTerm with comparison operator
     * @param value - the comparison operator value.
     * @return TLDBTerm
     */
    @HostAccess.Export
    public TLDBTerm withComparisonOperator(String value) {
        this.setComparisonOperator(value);
        return this;
    }

    /**
     * Gets the schemaId
     * @return schemaId
     */
    @HostAccess.Export
    public String getSchemaId() {
        return this.schemaId;
    }

    /**
     * Sets the schemaId
     * @param value - the schemaId
     */
    @HostAccess.Export
    public void setSchemaId(String value) {
        this.schemaId = value;
    }

    /**
     * Builds TLDBTerm with schemaId
     * @param value - the schemaId
     * @return TLDBTerm
     */
    @HostAccess.Export
    public TLDBTerm withSchemaId(String value) {
        this.setSchemaId(value);
        return this;
    }

    /**
     * Gets the attribute name.
     * @return attributeName
     */
    @HostAccess.Export
    public String getAttributeName() {
        return this.attributeName;
    }

    /**
     * Sets the attribute name.
     * @param value - the attribute name.
     */
    @HostAccess.Export
    public void setAttributeName(String value) {
        this.attributeName = value;
    }

    /**
     * Builds TLDBTerm with attribute name.
     * @param value - the attribute name.
     * @return TLDBTerm
     */
    @HostAccess.Export
    public TLDBTerm withAttributeName(String value) {
        this.setAttributeName(value);
        return this;
    }

    /**
     * Gets the constants.
     * @return constants
     */
    @HostAccess.Export
    public Object[] getConstants() {
        return this.constants;
    }

    /**
     * Sets the constants.
     * @param values - the constants.
     */
    @HostAccess.Export
    public void setConstants(Object[] values) {
        this.constants = values;
    }

    /**
     * Builds TLDBTerm with constants.
     * @param values - the constants.
     * @return TLDBTerm
     */
    @HostAccess.Export
    public TLDBTerm withConstants(Object[] values) {
        this.setConstants(values);
        return this;
    }

    @HostAccess.Export
    public Value createTLDBFtsInfo() {
        return Value.asValue(new TLDBFtsInfo());
    }

    /**
     * Gets TLDB ftsInfo.
     * @return ftsInfo
     */
    @HostAccess.Export
    public TLDBFtsInfo getFtsInfo() {
        return this.ftsInfo;
    }

    /**
     * Sets ftsInfo
     * @param value - the value.
     */
    @HostAccess.Export
    public void setFtsInfo(TLDBFtsInfo value) {
        this.ftsInfo = value;
    }

    /**
     * Builds TLDBTerm with ftsInfo
     * @param value - the value
     * @return TLDBTerm
     */
    @HostAccess.Export
    public TLDBTerm withFtsInfo(TLDBFtsInfo value) {
        this.setFtsInfo(value);
        return this;
    }

    /**
     * Converts external TLDB Term to internal.
     * @return Term
     */
    public Term toInternal() {
        return Term.builder()
                .setAttributeName(this.attributeName)
                .setComparisonOperator(this.comparisonOperator)
                .setConstants(this.constants)
                .setSchemaId(this.schemaId)
                .setFtsInfo(this.ftsInfo.toInternal())
                .build();
    }

    public class TLDBFtsInfo {
        private String value;
        private Map<String, String> sortFields;
        private int pageIndex;

        @HostAccess.Export
        public String getValue() {
            return this.value;
        }

        @HostAccess.Export
        public void setValue(String value) {
            this.value = value;
        }

        @HostAccess.Export
        public TLDBFtsInfo withValue(String value) {
            this.setValue(value);
            return this;
        }

        @HostAccess.Export
        public int getPageIndex() {
            return this.pageIndex;
        }

        @HostAccess.Export
        public void setPageIndex(int value) {
            this.pageIndex = value;
        }

        @HostAccess.Export
        public TLDBFtsInfo withPageIndex(int value) {
            this.setPageIndex(value);
            return this;
        }

        @HostAccess.Export
        public Map<String, String> getSortFields() {
            return this.sortFields;
        }

        /**
         * Sets the sortable fields.
         * @param fields - The fields.
         */
        @HostAccess.Export
        public void setSortFields(Map<String, String> fields) {
            var invalidFields = fields.entrySet().stream().filter(order ->
                    !StringUtils.equals(SortField.SortFieldOrder.ASCENDING.name(), order.getValue())
                            && !StringUtils.equals(SortField.SortFieldOrder.DESCENDING.name(), order.getValue()))
                    .collect(Collectors.toList());

            if (invalidFields.size() > 0) {
                throw new IllegalArgumentException("SortField direction must be ASCENDING or DESCENDING but found: "
                        + fields.keySet().stream()
                        .map(key -> key + "=" + fields.get(key))
                        .collect(Collectors.joining(", ", "{", "}")));
            }

            this.sortFields = fields;
        }

        @HostAccess.Export
        public TLDBFtsInfo withSortFields(Map<String, String> fields) {
            this.setSortFields(fields);
            return this;
        }

        /**
         * Converts FtsInfo to internal
         * @return Term.FtsInfo
         */
        public Term.FtsInfo toInternal() {
            if (this.sortFields == null) {
                return new Term.FtsInfo(this.value, null, this.pageIndex);
            }
            LinkedHashMap<String, SortField.SortFieldOrder> sortFieldMap = this.sortFields
                    .entrySet()
                    .stream()
                    .collect(Collectors.toMap(entry -> entry.getKey(),
                            value -> SortField.SortFieldOrder.valueOf(value.getValue()),
                            (e1, e2) -> e1,
                            LinkedHashMap::new));
            var sortField = new SortField(sortFieldMap);

            return new Term.FtsInfo(this.value, sortField, this.pageIndex);
        }
    }
}
