package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.sdk.context.worldview.BaseClientBuilder;

/**
 * Builder used to create an {@link ExtensibleClientRx} instance.
 */
public class ExtensibleClientRxBuilder extends BaseClientBuilder<ExtensibleClientRxBuilder> {

    private DnpContextRx dnpContextRx;
    private String type;

    /**
     * Sets the parent DNP reactive context for the extensible client.
     *
     * @param dnpContextRx the reactive DNP context
     * @return this builder
     */
    public ExtensibleClientRxBuilder withDnpContextRx(DnpContextRx dnpContextRx) {
        this.dnpContextRx = dnpContextRx;
        return this;
    }

    /**
     * Sets the extensible client type to build.
     *
     * @param type the extensible client type
     * @return this builder
     */
    public ExtensibleClientRxBuilder withType(String type) {
        this.type = type;
        return this;
    }

    /**
     * Gets the configured reactive DNP context.
     *
     * @return the reactive DNP context
     */
    public DnpContextRx getDnpContextRx() {
        return dnpContextRx;
    }

    /**
     * Gets the configured extensible client type.
     *
     * @return the extensible client type
     */
    public String getType() {
        return type;
    }

    /**
     * Builds the extensible worldview reactive client.
     *
     * @return the constructed extensible client
     */
    public ExtensibleClientRx build() {
        return ExtensibleClientRxImpl.build(this);
    }

    @Override
    public String toString() {
        return "ExtensibleClientRxBuilder{"
                + "contextLogger=" + getContextLogger()
                + ", moduleContext=" + getModuleContext()
                + ", dnpHeaderData=" + getDnpHeaderData()
                + ", vertx=" + getVertx()
                + ", wvAccessControls=" + getWvAccessControls()
                + ", dnpContextRx=" + getDnpContextRx()
                + ", type=" + getType()
                + '}';
    }
}
