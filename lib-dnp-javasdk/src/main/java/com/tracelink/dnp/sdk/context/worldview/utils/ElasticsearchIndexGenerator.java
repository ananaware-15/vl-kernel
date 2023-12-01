package com.tracelink.dnp.sdk.context.worldview.utils;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.TimeZone;
import java.util.Date;


/**
 * Utility class for generating Elasticsearch indices based on date range.
 */
public class ElasticsearchIndexGenerator {
    public static final String WRITE_ONCE = "*write_once-";
    private static final SimpleDateFormat INDEX_DATE_FORMAT = new SimpleDateFormat("yyyy.MM.dd");

    /**
     * Generates a list of Elasticsearch indices based on the provided date range.
     *
     * @param fromTimestamp The start timestamp of the date range.
     * @param toTimestamp   The end timestamp of the date range.
     * @return A list of Elasticsearch indices.
     */
    public static List<String> generateIndices(long fromTimestamp, long toTimestamp) {
        INDEX_DATE_FORMAT.setTimeZone(TimeZone.getTimeZone("UTC"));

        fromTimestamp = truncateTime(fromTimestamp);
        toTimestamp = truncateTime(toTimestamp);

        fromTimestamp = fromTimestamp - 86400000L;

        List<String> indices = new ArrayList<>();

        Calendar calendar = Calendar.getInstance();
        calendar.setTimeInMillis(fromTimestamp);

        while (!calendar.getTime().after(new Date(toTimestamp))) {
            Date currentDate = calendar.getTime();

            boolean isFirstDayOfMonth = isFirstDayOfMonth(currentDate);
            boolean isFirstDayOfYear = isFirstDayOfYear(currentDate);

            if (isFirstDayOfYear && !calendar.getTime().before(new Date(fromTimestamp))) {
                handleYearlyIndex(indices, calendar, toTimestamp);
            } else if (isFirstDayOfMonth) {
                handleMonthlyIndex(indices, calendar, toTimestamp);
            } else {
                handleDailyIndex(indices, currentDate);
            }

            calendar.add(Calendar.DAY_OF_MONTH, 1);
        }

        return indices;
    }

    /**
     * Truncates the time part of a timestamp to midnight (00:00:00.000) in UTC.
     *
     * @param timestamp The timestamp to truncate.
     * @return The truncated timestamp at midnight in UTC.
     */
    private static long truncateTime(long timestamp) {
        Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        calendar.setTimeInMillis(timestamp);
        calendar.set(Calendar.HOUR_OF_DAY, 0);
        calendar.set(Calendar.MINUTE, 0);
        calendar.set(Calendar.SECOND, 0);
        calendar.set(Calendar.MILLISECOND, 0);
        return calendar.getTimeInMillis();
    }

    /**
     * Handles the generation of yearly indices.
     *
     * @param indices     The list to add indices to.
     * @param calendar    The calendar instance.
     * @param toTimestamp The end timestamp of the date range.
     */
    private static void handleYearlyIndex(List<String> indices, Calendar calendar, long toTimestamp) {
        Calendar lastDayOfYear = getLastDayOfYear(calendar);
        if (!lastDayOfYear.getTime().after(new Date(toTimestamp))) {
            indices.add(WRITE_ONCE + INDEX_DATE_FORMAT.format(calendar.getTime()).substring(0, 4) + ".*");
            calendar.setTimeInMillis(lastDayOfYear.getTimeInMillis());
        } else {
            handleMonthlyIndex(indices, calendar, toTimestamp);
        }
    }

    /**
     * Handles the generation of monthly indices.
     *
     * @param indices     The list to add indices to.
     * @param calendar    The calendar instance.
     * @param toTimestamp The end timestamp of the date range.
     */
    private static void handleMonthlyIndex(List<String> indices, Calendar calendar, long toTimestamp) {
        Calendar lastDayOfMonth = getLastDayOfMonth(calendar);
        if (!lastDayOfMonth.getTime().after(new Date(toTimestamp))) {
            indices.add(WRITE_ONCE + INDEX_DATE_FORMAT.format(calendar.getTime()).substring(0, 7) + ".*");
            calendar.setTimeInMillis(lastDayOfMonth.getTimeInMillis());
        } else {
            handleDailyIndex(indices, calendar.getTime());
        }
    }

    /**
     * Handles the generation of daily indices.
     *
     * @param indices     The list to add indices to.
     * @param currentDate The current date.
     */
    private static void handleDailyIndex(List<String> indices, Date currentDate) {
        indices.add(WRITE_ONCE + INDEX_DATE_FORMAT.format(currentDate) + "-*");
    }

    /**
     * Checks if a given date is the first day of a month.
     *
     * @param date The date to check.
     * @return True if the date is the first day of a month, false otherwise.
     */
    private static boolean isFirstDayOfMonth(Date date) {
        Calendar calendar = Calendar.getInstance();
        calendar.setTime(date);
        return calendar.get(Calendar.DAY_OF_MONTH) == 1;
    }

    /**
     * Checks if a given date is the first day of a year.
     *
     * @param date The date to check.
     * @return True if the date is the first day of a year, false otherwise.
     */
    private static boolean isFirstDayOfYear(Date date) {
        Calendar calendar = Calendar.getInstance();
        calendar.setTime(date);
        return calendar.get(Calendar.DAY_OF_YEAR) == 1;
    }

    /**
     * Gets the last day of a month for a given calendar instance.
     *
     * @param calendar The calendar instance.
     * @return A calendar instance representing the last day of the month.
     */
    private static Calendar getLastDayOfMonth(Calendar calendar) {
        int lastDay = calendar.getActualMaximum(Calendar.DAY_OF_MONTH);
        Calendar lastDayOfMonth = (Calendar) calendar.clone();
        lastDayOfMonth.set(Calendar.DAY_OF_MONTH, lastDay);
        return lastDayOfMonth;
    }

    /**
     * Gets the last day of a year for a given calendar instance.
     *
     * @param calendar The calendar instance.
     * @return A calendar instance representing the last day of the year.
     */
    private static Calendar getLastDayOfYear(Calendar calendar) {
        int lastDay = calendar.getActualMaximum(Calendar.DAY_OF_YEAR);
        Calendar lastDayOfYear = (Calendar) calendar.clone();
        lastDayOfYear.set(Calendar.DAY_OF_YEAR, lastDay);
        return lastDayOfYear;
    }
}
