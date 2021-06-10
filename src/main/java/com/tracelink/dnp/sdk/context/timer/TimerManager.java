package com.tracelink.dnp.sdk.context.timer;

import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.RandomUtils;

import java.util.Map;

public class TimerManager {

    private static final TimerManager INSTANCE = new TimerManager();
    private final Map<Long, Long> timerMap = Maps.newHashMap();

    private TimerManager() {
    }

    /**
     * Add a new timer to the map.
     *
     * @param timerId - Timer ID to insert
     * @return ID
     */
    public static synchronized long addTimer(long timerId) {
        long id;
        do {
            id = RandomUtils.nextLong();
        } while (INSTANCE.timerMap.containsKey(id));

        INSTANCE.timerMap.put(id, timerId);
        return id;
    }

    /**
     * Update an existing ID with a new timer.
     *
     * @param id         - Existing ID
     * @param newTimerId - Updated timer ID
     */
    public static void updateTimer(long id, long newTimerId) {
        INSTANCE.timerMap.put(id, newTimerId);
    }

    /**
     * Get the timer for the ID.
     *
     * @param id - ID
     * @return Timer ID
     */
    public static Try<Long> getTimer(long id) {
        return Try.ofNullable(INSTANCE.timerMap.get(id));
    }

    /**
     * Remove the timer for the ID.
     *
     * @param id - ID
     */
    public static void removeTimer(long id) {
        INSTANCE.timerMap.remove(id);
    }
}
