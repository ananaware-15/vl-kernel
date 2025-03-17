/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications;

import java.util.ArrayList;
import java.util.List;

public class WorkClassification {
    private final String workClassification;
    private final int numberOfProcessors;
    private List<String> whiteListedClasses;
    private int lowerBoundInKb;
    private final boolean isDefaultProcessorClass;

    /**
     * Classification for a specific work classification and number of processors.
     *
     * @param className             Name of class of work
     * @param numberOfProcessors    Number of processors to create for this classification
     */
    public WorkClassification(String className, int numberOfProcessors) {
        this.workClassification = className;
        this.numberOfProcessors = numberOfProcessors;
        this.whiteListedClasses = new ArrayList<>();
        this.lowerBoundInKb = 0;
        this.isDefaultProcessorClass = false;
    }

    /**
     * Classification for a work based classification
     *
     * @param className                 classification name
     * @param numberOfProcessors        number of processors to create
     * @param whiteListedClasses        white listed classes to poll work from if this class is empty
     * @param lowerBoundInKb            lower bound in kb of records to assign to this classification
     * @param isDefaultProcessorClass   if the classification is default
     */
    public WorkClassification(String className, int numberOfProcessors, List<String> whiteListedClasses,
                              int lowerBoundInKb, boolean isDefaultProcessorClass) {
        this.workClassification = className;
        this.numberOfProcessors = numberOfProcessors;
        this.whiteListedClasses = whiteListedClasses;
        this.lowerBoundInKb = lowerBoundInKb;
        this.isDefaultProcessorClass = isDefaultProcessorClass;
    }

    public String getWorkClassification() {
        return workClassification;
    }

    public int getNumberOfProcessors() {
        return numberOfProcessors;
    }

    public List<String> getWhiteListedClasses() {
        return whiteListedClasses;
    }

    public void setWhiteListedClasses(List<String> whiteListedClasses) {
        this.whiteListedClasses = whiteListedClasses;
    }

    public int getLowerBoundInKb() {
        return lowerBoundInKb;
    }

    public void setLowerBoundInKb(int lowerBoundInKb) {
        this.lowerBoundInKb = lowerBoundInKb;
    }

    public boolean isDefaultProcessorClass() {
        return isDefaultProcessorClass;
    }

    @Override
    public boolean equals(Object object) {
        if (this == object) {
            return true;
        }
        if (!(object instanceof WorkClassification)) {
            return false;
        }
        WorkClassification that = (WorkClassification) object;
        return getWorkClassification().equals(that.getWorkClassification());
    }

    @Override
    public String toString() {
        return workClassification;
    }
}
