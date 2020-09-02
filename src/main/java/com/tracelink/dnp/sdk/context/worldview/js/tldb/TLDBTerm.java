package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.SortField;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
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
    @JsFunction(description = "Gets the comparison operator.",
            parameters = {},
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The comparison operator."))
    @HostAccess.Export
    public String getComparisonOperator() {
        return this.comparisonOperator.name();
    }

    /**
     * Sets the comparison operator
     * @param value the comparison operator
     */
    @JsFunction(description = "Sets the comparison operator.", parameters = {
            @JsParameter(
                    type = String.class,
                    name = "value",
                    description = "The comparison operator value to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setComparisonOperator(String value) {
        this.comparisonOperator = ComparisonOperator.valueOf(value);
    }

    /**
     * Builds TLDBTerm with comparison operator
     * @param value - the comparison operator value.
     * @return TLDBTerm
     */
    @JsFunction(description = "Builds TraceLink database term with the comparison operator.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The comparison operator value to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBTerm.class,
                    description = "Returns this instance of TraceLink DB term."))
    @HostAccess.Export
    public TLDBTerm withComparisonOperator(String value) {
        this.setComparisonOperator(value);
        return this;
    }

    /**
     * Gets the schemaId
     * @return schemaId
     */
    @JsFunction(description = "Gets the schema identifier.",
            parameters = {},
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The schema identifier."))
    @HostAccess.Export
    public String getSchemaId() {
        return this.schemaId;
    }

    /**
     * Sets the schemaId
     * @param value - the schemaId
     */
    @JsFunction(description = "Sets the schema identifier.", parameters = {
            @JsParameter(
                    type = String.class,
                    name = "value",
                    description = "The schema identifier value to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setSchemaId(String value) {
        this.schemaId = value;
    }

    /**
     * Builds TLDBTerm with schemaId
     * @param value - the schemaId
     * @return TLDBTerm
     */
    @JsFunction(description = "Builds TraceLink database term with the schema identifier.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The schema identifier value to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBTerm.class,
                    description = "Returns this instance of TraceLink DB term."))
    @HostAccess.Export
    public TLDBTerm withSchemaId(String value) {
        this.setSchemaId(value);
        return this;
    }

    /**
     * Gets the attribute name.
     * @return attributeName
     */
    @JsFunction(description = "Gets the attribute name.",
            parameters = {},
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The attribute name."))
    @HostAccess.Export
    public String getAttributeName() {
        return this.attributeName;
    }

    /**
     * Sets the attribute name.
     * @param value - the attribute name.
     */
    @JsFunction(description = "Sets the attribute name.", parameters = {
            @JsParameter(
                    type = String.class,
                    name = "value",
                    description = "The attribute name value to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setAttributeName(String value) {
        this.attributeName = value;
    }

    /**
     * Builds TLDBTerm with attribute name.
     * @param value - the attribute name.
     * @return TLDBTerm
     */
    @JsFunction(description = "Builds TraceLink database term with the attribute name.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The attribute name value to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBTerm.class,
                    description = "Returns this instance of TraceLink DB term."))
    @HostAccess.Export
    public TLDBTerm withAttributeName(String value) {
        this.setAttributeName(value);
        return this;
    }

    /**
     * Gets the constants.
     * @return constants
     */
    @JsFunction(description = "Gets the constants.",
            parameters = {},
            returnType = @JsReturnType(
                    type = Object[].class,
                    description = "The constants."))
    @HostAccess.Export
    public Object[] getConstants() {
        return this.constants;
    }

    /**
     * Sets the constants.
     * @param values - the constants.
     */
    @JsFunction(description = "Sets the constants.", parameters = {
            @JsParameter(
                    type = Object[].class,
                    name = "values",
                    description = "The constants to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setConstants(Object[] values) {
        this.constants = values;
    }

    /**
     * Builds TLDBTerm with constants.
     * @param values - the constants.
     * @return TLDBTerm
     */
    @JsFunction(description = "Builds TraceLink database term with the constants.",
            parameters = {
                    @JsParameter(
                            type = Object[].class,
                            name = "values",
                            description = "The constants value to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBTerm.class,
                    description = "Returns this instance of TraceLink DB term."))
    @HostAccess.Export
    public TLDBTerm withConstants(Object[] values) {
        this.setConstants(values);
        return this;
    }

    @JsFunction(description = "Creates the TraceLink FTS information.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBFtsInfo.class,
                    description = "The FTS information."))
    @HostAccess.Export
    public Value createTLDBFtsInfo() {
        return Value.asValue(new TLDBFtsInfo());
    }

    /**
     * Gets TLDB ftsInfo.
     * @return ftsInfo
     */
    @JsFunction(description = "Gets the TraceLink database fts information.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBFtsInfo.class,
                    description = "The fts information."))
    @HostAccess.Export
    public TLDBFtsInfo getFtsInfo() {
        return this.ftsInfo;
    }

    /**
     * Sets ftsInfo
     * @param value - the value.
     */
    @JsFunction(description = "Sets the FTS information.", parameters = {
            @JsParameter(
                    type = TLDBFtsInfo.class,
                    name = "value",
                    description = "The FTS information to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setFtsInfo(TLDBFtsInfo value) {
        this.ftsInfo = value;
    }

    /**
     * Builds TLDBTerm with ftsInfo
     * @param value - the value
     * @return TLDBTerm
     */
    @JsFunction(description = "Builds TraceLink database term with the FTS information.",
            parameters = {
                    @JsParameter(
                            type = TLDBFtsInfo.class,
                            name = "value",
                            description = "The FTS information value to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBTerm.class,
                    description = "Returns this instance of TraceLink DB term."))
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

        @JsFunction(description = "Gets the TraceLink database fts information value.",
                parameters = {},
                returnType = @JsReturnType(
                        type = String.class,
                        description = "The fts value."))
        @HostAccess.Export
        public String getValue() {
            return this.value;
        }

        @JsFunction(description = "Sets the FTS information value.", parameters = {
                @JsParameter(
                        type = String.class,
                        name = "value",
                        description = "The FTS information value to set."
                )
                }, returnType =
                @JsReturnType(type = void.class))
        @HostAccess.Export
        public void setValue(String value) {
            this.value = value;
        }

        @JsFunction(description = "Builds TraceLink database term with the FTS information value.",
                parameters = {
                        @JsParameter(
                                type = String.class,
                                name = "value",
                                description = "The FTS information value to set."
                        )
                },
                returnType = @JsReturnType(
                        type = TLDBFtsInfo.class,
                        description = "Returns this instance of TraceLink DB term FTS information."))
        @HostAccess.Export
        public TLDBFtsInfo withValue(String value) {
            this.setValue(value);
            return this;
        }

        @JsFunction(description = "Gets the TraceLink database fts information page index.",
                parameters = {},
                returnType = @JsReturnType(
                        type = int.class,
                        description = "The fts page index."))
        @HostAccess.Export
        public int getPageIndex() {
            return this.pageIndex;
        }

        @JsFunction(description = "Sets the FTS information page index.", parameters = {
                @JsParameter(
                        type = int.class,
                        name = "value",
                        description = "The FTS information page index to set."
                )
                }, returnType =
                @JsReturnType(type = void.class))
        @HostAccess.Export
        public void setPageIndex(int value) {
            this.pageIndex = value;
        }

        @JsFunction(description = "Builds TraceLink database term with the FTS information page index.",
                parameters = {
                        @JsParameter(
                                type = int.class,
                                name = "value",
                                description = "The FTS information page index to set."
                        )
                },
                returnType = @JsReturnType(
                        type = TLDBFtsInfo.class,
                        description = "Returns this instance of TraceLink DB term FTS information."))
        @HostAccess.Export
        public TLDBFtsInfo withPageIndex(int value) {
            this.setPageIndex(value);
            return this;
        }

        @JsFunction(description = "Gets the TraceLink database fts information sort fields.",
                parameters = {},
                returnType = @JsReturnType(
                        type = Map.class,
                        description = "The sort fields."))
        @HostAccess.Export
        public Map<String, String> getSortFields() {
            return this.sortFields;
        }

        /**
         * Sets the sortable fields.
         * @param fields - The fields.
         */
        @JsFunction(description = "Sets the FTS information sort fields.", parameters = {
                @JsParameter(
                        type = Map.class,
                        name = "fields",
                        description = "The FTS information sort fields to set."
                )
                }, returnType =
                @JsReturnType(type = void.class))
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

        @JsFunction(description = "Builds TraceLink database term with the FTS information sort fields.",
                parameters = {
                        @JsParameter(
                                type = Map.class,
                                name = "fields",
                                description = "The FTS information sort fields to set."
                        )
                },
                returnType = @JsReturnType(
                        type = TLDBFtsInfo.class,
                        description = "Returns this instance of TraceLink DB term FTS information."))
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
