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

    public List<String> getWhiteListedClasses() {
        return whiteListedClasses;
    }

    public void setWhiteListedClasses(List<String> whiteListedClasses) {
        this.whiteListedClasses = whiteListedClasses;
    }
}
