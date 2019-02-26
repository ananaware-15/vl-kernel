package com.tracelink.tde.sdk.utils;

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
     * @return File the file for the credentials
     */
    public static File findAwsCredentials() {
        File creds = new File("/home/root/.aws/credentials");
        if (!creds.exists()) {
            String userHome = System.getProperty("user.home");
            creds = new File(userHome + "/.aws/credentials");
        }
        return creds;
    }
}
