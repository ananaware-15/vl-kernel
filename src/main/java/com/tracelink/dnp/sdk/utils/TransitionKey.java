/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.moduledef.TransitionEventHandlerInfo;

import java.util.Objects;

/**
 * Identifies the unique combination that forms a condition to use in a map.
 */
public class TransitionKey {
    private String fromState;
    private String toState;
    private String objectType;

    /**
     * Create a TransitionKey from the given event handler info.
     *
     * @param info Handler info
     * @return New TransitionKey
     */
    public static TransitionKey fromHandlerInfo(ConditionEventHandlerInfo info) {
        return new TransitionKey(info.getFromState(), info.getToState(), info.getObjectType());
    }

    /**
     * Create a TransitionKey from the given event handler info.
     *
     * @param info Handler info
     * @return New TransitionKey
     */
    public static TransitionKey fromHandlerInfo(TransitionEventHandlerInfo info) {
        return new TransitionKey(info.getFromState(), info.getToState(), info.getObjectType());
    }

    /**
     * Create a TransitionKey from the given handler annotation.
     *
     * @param handler Handler annotation
     * @return New TransitionKey
     */
    public static TransitionKey fromAnnotation(TLConditionHandler handler) {
        return new TransitionKey(handler.fromState(), handler.toState(), handler.objectType());
    }

    /**
     * Create a TransitionKey from the given handler annotation.
     *
     * @param handler Handler annotation
     * @return New TransitionKey
     */
    public static TransitionKey fromAnnotation(TLTransitionEventHandler handler) {
        return new TransitionKey(handler.fromState(), handler.toState(), handler.objectType());
    }

    /**
     * Instantiates a new Condition key.
     */
    public TransitionKey() {
    }

    /**
     * Instantiates a new Condition key.
     *
     * @param fromState  the from state
     * @param toState    the to state
     * @param objectType the object type
     */
    public TransitionKey(String fromState, String toState, String objectType) {
        this.fromState = fromState;
        this.toState = toState;
        this.objectType = objectType;
    }

    /**
     * Gets from state.
     *
     * @return the from state
     */
    public String getFromState() {
        return fromState;
    }

    /**
     * Sets from state.
     *
     * @param fromState the from state
     */
    public void setFromState(String fromState) {
        this.fromState = fromState;
    }

    /**
     * Gets to state.
     *
     * @return the to state
     */
    public String getToState() {
        return toState;
    }

    /**
     * Sets to state.
     *
     * @param toState the to state
     */
    public void setToState(String toState) {
        this.toState = toState;
    }

    /**
     * Gets object type.
     *
     * @return the object type
     */
    public String getObjectType() {
        return objectType;
    }

    /**
     * Sets object type.
     *
     * @param objectType the object type
     */
    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    @Override
    public boolean equals(Object object) {
        if (this == object) {
            return true;
        }
        if (!(object instanceof TransitionKey)) {
            return false;
        }
        TransitionKey that = (TransitionKey) object;
        return Objects.equals(fromState, that.fromState)
                && Objects.equals(toState, that.toState)
                && Objects.equals(objectType, that.objectType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fromState, toState, objectType);
    }

    @Override
    public String toString() {
        return "TransitionKey{"
                + "fromState=" + fromState
                + ", toState=" + toState
                + ", objectType='" + objectType + '\''
                + '}';
    }
}
