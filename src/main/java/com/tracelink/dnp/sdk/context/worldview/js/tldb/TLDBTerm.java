package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import org.graalvm.polyglot.HostAccess;

/**
 * The TLDB Term.
 */
public class TLDBTerm implements Clause {
    private ComparisonOperator comparisonOperator;
    private String schemaId;
    private String attributeName;
    // TODO: verify if constants java object[] plays nice with js object[]
    // Need a TLDB use case
    private Object[] constants;
    // TODO: private Term.FtsInfo ftsInfo;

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

    // TODO:
//    @HostAccess.Export
//    public Term.FtsInfo getFtsInfo() {
//        return this.ftsInfo;
//    }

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
                // TODO: .setFtsInfo()
                .build();
    }
}
