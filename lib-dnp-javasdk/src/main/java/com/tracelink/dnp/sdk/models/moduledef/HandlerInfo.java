package com.tracelink.dnp.sdk.models.moduledef;

import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public abstract class HandlerInfo<C extends HandlerInfo<C>> {
    protected HandlerStyle handlerStyle;
    protected String handler;
    protected String[] enforcementPoints = new String[0];

    public HandlerStyle getHandlerStyle() {
        return handlerStyle;
    }

    public void setHandlerStyle(HandlerStyle handlerStyle) {
        this.handlerStyle = handlerStyle;
    }

    /**
     * Set the handler style but only if it is not currently set.
     *
     * @param handlerStyle Handler style to set
     * @return The current object, for chaining
     */
    public C withHandlerStyleIfMissing(HandlerStyle handlerStyle) {
        if (this.handlerStyle == null) {
            this.handlerStyle = handlerStyle;
        }
        return self();
    }

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
    }

    public C withHandler(String handler) {
        this.handler = handler;
        return self();
    }

    public String[] getEnforcementPoints() {
        return enforcementPoints;
    }

    public void setEnforcementPoints(String[] enforcementPoints) {
        this.enforcementPoints = enforcementPoints;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (!(obj instanceof HandlerInfo)) {
            return false;
        }

        HandlerInfo<?> that = (HandlerInfo<?>) obj;
        return new EqualsBuilder()
                .append(handlerStyle, that.handlerStyle)
                .append(handler, that.handler)
                .append(enforcementPoints, that.enforcementPoints)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(handlerStyle)
                .append(handler)
                .append(enforcementPoints)
                .toHashCode();
    }

    @SuppressWarnings("unchecked")
    private C self() {
        return (C) this;
    }
}
