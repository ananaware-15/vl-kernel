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

    private String currentBaseState;
    private String currentSubState;
    private String messageSentForBSTPA;
    private String executionCompleteForSSTPA;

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
    public String getMessageSentForBSTPA() {
        return messageSentForBSTPA;
    }

    /**
     * Sets message sent for bstpa.
     *
     * @param messageSentForBSTPA the message sent for bstpa
     */
    public void setMessageSentForBSTPA(String messageSentForBSTPA) {
        this.messageSentForBSTPA = messageSentForBSTPA;
    }

    /**
     * With message sent for bstpa message flow state.
     *
     * @param messageSentForBSTPA the message sent for bstpa
     * @return the message flow state
     */
    public MessageFlowState withMessageSentForBSTPA(String messageSentForBSTPA) {
        this.messageSentForBSTPA = messageSentForBSTPA;
        return this;
    }

    /**
     * Gets execution complete for sstpa.
     *
     * @return the execution complete for sstpa
     */
    public String getExecutionCompleteForSSTPA() {
        return executionCompleteForSSTPA;
    }

    /**
     * Sets execution complete for sstpa.
     *
     * @param executionCompleteForSSTPA the execution complete for sstpa
     */
    public void setExecutionCompleteForSSTPA(String executionCompleteForSSTPA) {
        this.executionCompleteForSSTPA = executionCompleteForSSTPA;
    }

    /**
     * With execution complete for sstpa message flow state.
     *
     * @param executionCompleteForSSTPA the execution complete for sstpa
     * @return the message flow state
     */
    public MessageFlowState withExecutionCompleteForSSTPA(String executionCompleteForSSTPA) {
        this.executionCompleteForSSTPA = executionCompleteForSSTPA;
        return this;
    }
}
