/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

/**
 * Message flow state for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageFlowState {

    private String workflowObjectType;
    private String currentBaseState;
    private String currentSubState;
    private String messageSentForBstpa;
    private String executionCompleteForSstpa;
    private boolean isPaused;

    /**
     * Gets workflow object type.
     *
     * @return the workflow object type
     */
    public String getWorkflowObjectType() {
        return workflowObjectType;
    }

    /**
     * Sets workflow object type.
     *
     * @param workflowObjectType the workflow object type
     */
    public void setWorkflowObjectType(String workflowObjectType) {
        this.workflowObjectType = workflowObjectType;
    }

    /**
     * With workflow object type.
     *
     * @param workflowObjectType the workflow object type
     * @return the message flow state
     */
    public MessageFlowState withWorkflowObjectType(String workflowObjectType) {
        this.workflowObjectType = workflowObjectType;
        return this;
    }

    /**
     * Gets current base state.
     *
     * @return the current base state
     */
    public String getCurrentBaseState() {
        return currentBaseState;
    }

    /**
     * Sets current base state.
     *
     * @param currentBaseState the current base state
     */
    public void setCurrentBaseState(String currentBaseState) {
        this.currentBaseState = currentBaseState;
    }

    /**
     * With current base state message flow state.
     *
     * @param currentBaseState the current base state
     * @return the message flow state
     */
    public MessageFlowState withCurrentBaseState(String currentBaseState) {
        this.currentBaseState = currentBaseState;
        return this;
    }

    /**
     * Gets current sub state.
     *
     * @return the current sub state
     */
    public String getCurrentSubState() {
        return currentSubState;
    }

    /**
     * Sets current sub state.
     *
     * @param currentSubState the current sub state
     */
    public void setCurrentSubState(String currentSubState) {
        this.currentSubState = currentSubState;
    }

    /**
     * With current sub state message flow state.
     *
     * @param currentSubState the current sub state
     * @return the message flow state
     */
    public MessageFlowState withCurrentSubState(String currentSubState) {
        this.currentSubState = currentSubState;
        return this;
    }

    /**
     * Gets message sent for bstpa.
     *
     * @return the message sent for bstpa
     */
    public String getMessageSentForBstpa() {
        return messageSentForBstpa;
    }

    /**
     * Sets message sent for bstpa.
     *
     * @param messageSentForBstpa the message sent for bstpa
     */
    public void setMessageSentForBstpa(String messageSentForBstpa) {
        this.messageSentForBstpa = messageSentForBstpa;
    }

    /**
     * With message sent for bstpa message flow state.
     *
     * @param messageSentForBstpa the message sent for bstpa
     * @return the message flow state
     */
    public MessageFlowState withMessageSentForBstpa(String messageSentForBstpa) {
        this.messageSentForBstpa = messageSentForBstpa;
        return this;
    }

    /**
     * Gets execution complete for sstpa.
     *
     * @return the execution complete for sstpa
     */
    public String getExecutionCompleteForSstpa() {
        return executionCompleteForSstpa;
    }

    /**
     * Sets execution complete for sstpa.
     *
     * @param executionCompleteForSstpa the execution complete for sstpa
     */
    public void setExecutionCompleteForSstpa(String executionCompleteForSstpa) {
        this.executionCompleteForSstpa = executionCompleteForSstpa;
    }

    /**
     * With execution complete for sstpa message flow state.
     *
     * @param executionCompleteForSstpa the execution complete for sstpa
     * @return the message flow state
     */
    public MessageFlowState withExecutionCompleteForSstpa(String executionCompleteForSstpa) {
        this.executionCompleteForSstpa = executionCompleteForSstpa;
        return this;
    }

    /**
     * Is paused boolean.
     *
     * @return the boolean
     */
    public boolean isPaused() {
        return isPaused;
    }

    /**
     * Sets paused.
     *
     * @param paused the paused
     */
    public void setPaused(boolean paused) {
        isPaused = paused;
    }

    /**
     * With paused message flow state.
     *
     * @param isPaused the is paused
     * @return the message flow state
     */
    public MessageFlowState withPaused(boolean isPaused) {
        this.isPaused = isPaused;
        return this;
    }

    @Override
    public String toString() {
        return "MessageFlowState{"
                + "workflowObjectType='" + workflowObjectType + '\''
                + ", currentBaseState='" + currentBaseState + '\''
                + ", currentSubState='" + currentSubState + '\''
                + ", messageSentForBstpa='" + messageSentForBstpa + '\''
                + ", executionCompleteForSstpa='" + executionCompleteForSstpa + '\''
                + ", isPaused='" + isPaused + '\''
                + '}';
    }
}
