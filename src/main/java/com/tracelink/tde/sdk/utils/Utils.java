package com.tracelink.tde.sdk.utils;

import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;

import java.io.File;
import java.util.UUID;

/**
 * @author bsingh
 * @Date 2019-02-13
 */
public class Utils {
    public static String uuid() {
        return UUID.randomUUID().toString();
    }

    /**
     * Detects the credentials in the file system.
     *
     * @return File the file for the credentials
     */
    public static Object findAwsCredentials() {
        return DefaultCredentialsProvider.builder()
                .build();
    }
}
