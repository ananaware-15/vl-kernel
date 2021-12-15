package com.tracelink.dnp.sdk.models.js;

import com.tracelink.dnp.sdk.appregister.HandlerStyle;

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

    public String[] getEnforcementPoints() {
        return enforcementPoints;
    }

    public void setEnforcementPoints(String[] enforcementPoints) {
        this.enforcementPoints = enforcementPoints;
    }

    @SuppressWarnings("unchecked")
    private C self() {
        return (C) this;
    }
}
