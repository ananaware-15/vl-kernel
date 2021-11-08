/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v1;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;

/**
 * Class for MPFKafkaMessage.
 * Contains reference to s3 object and version that holds the internal message.
 * If the payload is small (< 1MB) we can store it in the kafka message itself
 * this boosts consumer performance by avoiding reading S3 object for small messages
 * Used as a light weight vehicle for transporting messages through kafka.
 *
 * Created 05JUN2020
 *
 * @author jlaske
 */
public class MPFKafkaMessageInternal implements TLObject {
    private String s3ObjectId;
    private String s3ObjectVersion;
    private MPFHeaderInternal mpfHeaderInternal;
    private DNPMessageHeaderInternal dnpMessageHeaderInternal;
    // These are optional fields that are needed in MPFKafkaMessageInternal so that we avoid reading S3 object
    // - instead relying on kafka message ONLY for small payloads.
    private MPFContextInternal mpfContextInternal;
    private String payload; //Optional small payload < 1mb can be stored in


    /**
     * Get the s3ObjectId.
     *
     * @return the s3ObjectId.
     */
    public String getS3ObjectId() {
        return s3ObjectId;
    }

    /**
     * Sets s3ObjectId.
     *
     * @param s3ObjectId the s3ObjectId.
     */
    public void setS3ObjectId(String s3ObjectId) {
        this.s3ObjectId = s3ObjectId;
    }

    /**
     * Get the s3ObjectVersion.
     *
     * @return the s3ObjectVersion.
     */
    public String getS3ObjectVersion() {
        return s3ObjectVersion;
    }

    /**
     * Sets s3ObjectVersion.
     *
     * @param s3ObjectVersion the s3ObjectVersion.
     */
    public void setS3ObjectVersion(String s3ObjectVersion) {
        this.s3ObjectVersion = s3ObjectVersion;
    }

    /**
     * Get the mpfHeaderInternal.
     *
     * @return the mpfHeaderInternal.
     */
    public MPFHeaderInternal getMpfHeaderInternal() {
        return mpfHeaderInternal;
    }

    /**
     * Sets mpfHeaderInternal.
     *
     * @param mpfHeaderInternal the mpfHeaderInternal.
     */
    public void setMpfHeaderInternal(MPFHeaderInternal mpfHeaderInternal) {
        this.mpfHeaderInternal = mpfHeaderInternal;
    }

    /**
     * Get the dnpMessageHeaderInternal.
     *
     * @return the dnpMessageHeaderInternal.
     */
    public DNPMessageHeaderInternal getDnpMessageHeaderInternal() {
        return dnpMessageHeaderInternal;
    }

    /**
     * Sets dnpMessageHeaderInternal.
     *
     * @param dnpMessageHeaderInternal the dnpMessageHeaderInternal.
     */
    public void setDnpMessageHeaderInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        this.dnpMessageHeaderInternal = dnpMessageHeaderInternal;
    }

    /**
     * Get the mpfContextInternal.
     *
     * @return the mpfContextInternal.
     */
    public MPFContextInternal getMpfContextInternal() {
        return mpfContextInternal;
    }

    /**
     * Sets mpfContextInternal.
     *
     * @param mpfContextInternal the mpfContextInternal.
     */
    public void setMpfContextInternal(MPFContextInternal mpfContextInternal) {
        this.mpfContextInternal = mpfContextInternal;
    }

    /**
     * Get the payload.
     *
     * @return the payload.
     */
    public String getPayload() {
        return payload;
    }

    /**
     * Sets payload.
     *
     * @param payload the payload.
     */
    public void setPayload(String payload) {
        this.payload = payload;
    }



}
