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
    private List<WorkClassification> whiteListedClasses;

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
    }

    public String getWorkClassification() {
        return workClassification;
    }

    public int getNumberOfProcessors() {
        return numberOfProcessors;
    }

    public List<WorkClassification> getWhiteListedClasses() {
        return whiteListedClasses;
    }

    public void setWhiteListedClasses(List<WorkClassification> whiteListedClasses) {
        this.whiteListedClasses = whiteListedClasses;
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
