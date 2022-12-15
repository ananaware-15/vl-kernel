package com.tracelink.dnp.sdk.graal;

import io.vertx.core.Handler;
import io.vertx.reactivex.core.Vertx;
import org.graalvm.polyglot.HostAccess;

@SuppressWarnings("unused")
public class GraalVertx {

    private final Vertx delegate;

    public GraalVertx(Vertx delegate) {
        this.delegate = delegate;
    }

    /**
     * Puts the handler on the event queue for the current context so it will be run asynchronously ASAP after all
     * preceeding events have been handled.
     *
     * @param action - a handler representing the action to execute
     */
    @HostAccess.Export
    public void runOnContext(Handler<Void> action) {
        delegate.runOnContext(action);
    }

    /**
     * Set a one-shot timer to fire after <code>delay</code> milliseconds, at which point <code>handler</code> will
     * be called with the id of the timer.
     *
     * @param delay   the delay in milliseconds, after which the timer will fire
     * @param handler the handler that will be called with the timer ID when the timer fires
     * @return the unique ID of the timer
     */
    @HostAccess.Export
    public long setTimer(long delay, Handler<Long> handler) {
        return delegate.setTimer(delay, handler);
    }

    /**
     * Set a periodic timer to fire every <code>delay</code> milliseconds, at which point <code>handler</code> will
     * be called with the id of the timer.
     *
     * @param delay   the delay in milliseconds, after which the timer will fire
     * @param handler the handler that will be called with the timer ID when the timer fires
     * @return the unique ID of the timer
     */
    @HostAccess.Export
    public long setPeriodic(long delay, Handler<Long> handler) {
        return delegate.setPeriodic(delay, handler);
    }

    /**
     * Cancels the timer with the specified <code>id</code>.
     *
     * @param id The id of the timer to cancel
     * @return true if the timer was successfully cancelled, or false if the timer does not exist.
     */
    @HostAccess.Export
    public boolean cancelTimer(long id) {
        return delegate.cancelTimer(id);
    }

    public Vertx getDelegate() {
        return delegate;
    }
}
