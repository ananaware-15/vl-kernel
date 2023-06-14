/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.utils;

import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Util calss for DNP Pojo and Schema
 */
public class PojoSchemaUtils {

    public static final String PACKAGE = "com.tracelink.dnp";
    public static final String POJOS_PACKAGE = PACKAGE + ".pojos";
    public static final String JSON_SUFFIX = ".json";

    /**
     * The method to get the full java class name for Pojo based on the schema name
     * @param schemaName    - schema name
     * @return              - the full java class name for Pojo
     */
    public static String getFullClassName(String schemaName) {
        if (schemaName.endsWith(JSON_SUFFIX)) {
            schemaName = schemaName.substring(0, schemaName.length() - JSON_SUFFIX.length());
        }
        String simpleClassName = getSimpleClassName(schemaName);
        String packageName = getPackageNameFromTopic(getLastSection(schemaName,'/'));
        return String.format("%s.%s", packageName, simpleClassName);
    }

    /**
     * The method to get the simple java class name for Pojo based on the schema name
     * @param schemaName    - schema name
     * @return  the simple java class name for Pojo
     */
    public static String getSimpleClassName(String schemaName) {
        String[] pieces = schemaName.split(":");
        return pascalCase(new String[] {pieces[0], pieces[1], pieces[2]}).trim();
    }

    /**
     * The method to generate the pascalCase java class name for Pojo based on the schema name
     * @param str           - an array of string that contains each part of schema that split by ":"
     * @return  the pascalCase java class name
     */
    public static String pascalCase(String[] str) {
        if (str.length == 0) {
            return "";
        } else if (str.length == 1) {
            return Character.toString(str[0].charAt(0)).toUpperCase() + str[0].substring(1);
        }
        return StringUtils.join(Stream.of(str).map(s -> pascalCase(s.split("[-_]"))).collect(Collectors.toList()), "");
    }

    /**
     * The method to get package name for the corresponding Pojo based on the schema name
     * @param schemaName    - the schema name
     * @return  package name
     */
    public static String getPackageNameFromTopic(String schemaName) {
        List<String> pieces = Stream.of(schemaName.toLowerCase().split(":"))
                .map(p -> p.replace("-", "").trim())
                .collect(Collectors.toList());
        String domain = pieces.get(0);
        String operation = pieces.size() > 2 ? pieces.get(1) : domain;
        String version = pieces.get(pieces.size() - 1);
        return String.format("%s.%s.%s%s", POJOS_PACKAGE, domain, operation, version);
    }

    public static String getLastSection(String schemaName, char sep) {
        final int idx = schemaName.lastIndexOf(sep);
        return schemaName.substring(idx + 1);
    }
}
