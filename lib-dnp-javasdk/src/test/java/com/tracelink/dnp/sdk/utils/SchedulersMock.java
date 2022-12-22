package com.tracelink.dnp.sdk.utils;

import io.reactivex.Scheduler;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import org.mockito.BDDMockito;

import java.util.concurrent.ScheduledExecutorService;

import static org.mockito.ArgumentMatchers.any;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

public class SchedulersMock {
    private final Scheduler trampoline;
    private final Scheduler io;
    private final Scheduler computation;
    private final Scheduler newThread;

    public SchedulersMock() {
        trampoline = Schedulers.trampoline();
        io = Schedulers.io();
        computation = Schedulers.computation();
        newThread = Schedulers.newThread();
    }

    public void setup() {
        mockStatic(Schedulers.class);
        BDDMockito.given(Schedulers.from(any())).willCallRealMethod();
        BDDMockito.given(Schedulers.trampoline()).willCallRealMethod();
        BDDMockito.given(Schedulers.io()).willReturn(trampoline);
        BDDMockito.given(Schedulers.computation()).willReturn(trampoline);
        BDDMockito.given(Schedulers.newThread()).willReturn(trampoline);

        RxJavaPlugins.setIoSchedulerHandler(s -> trampoline);
    }

    public void setup(ScheduledExecutorService executorService) {
        mockStatic(Schedulers.class);

        BDDMockito.given(Schedulers.from(any())).willCallRealMethod();
        BDDMockito.given(Schedulers.trampoline()).willCallRealMethod();

        Scheduler scheduler = Schedulers.from(executorService);
        BDDMockito.given(Schedulers.io()).willReturn(scheduler);
        BDDMockito.given(Schedulers.computation()).willReturn(scheduler);
        BDDMockito.given(Schedulers.newThread()).willReturn(scheduler);

        RxJavaPlugins.setIoSchedulerHandler(s -> scheduler);
    }

    public void restore() {
        BDDMockito.given(Schedulers.trampoline()).willCallRealMethod();
        BDDMockito.given(Schedulers.io()).willReturn(io);
        BDDMockito.given(Schedulers.computation()).willReturn(computation);
        BDDMockito.given(Schedulers.newThread()).willReturn(newThread);

        RxJavaPlugins.setIoSchedulerHandler(s -> io);
    }
}
