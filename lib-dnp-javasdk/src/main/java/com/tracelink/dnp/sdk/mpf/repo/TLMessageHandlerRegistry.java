package com.tracelink.dnp.sdk.mpf.repo;

/**
 * Holder class to make passing around the message repositories easier
 *
 * @author itopping
 */
public class TLMessageHandlerRegistry {
    private TLDeciderHandlersRepo deciderHandlers;
    private TLNotificationHandlersRepo notificationHandlers;
    private TLActivityHandlersRepo activityHandlers;
    private TLErrorHandlersRepo errorHandlers;
    private TLMessageFlowHandlersRepo messageFlowHandlers;


    /**
     * Default constructor. Instantiates all three message handler repositories.
     */
    public TLMessageHandlerRegistry() {
        deciderHandlers = new TLDeciderHandlersRepo();
        notificationHandlers = new TLNotificationHandlersRepo();
        activityHandlers = new TLActivityHandlersRepo();
        errorHandlers = new TLErrorHandlersRepo();
        messageFlowHandlers = new TLMessageFlowHandlersRepo();
    }

    /**
     * Getter for deciderHandlers.
     *
     * @return Value of deciderHandlers
     */
    public TLDeciderHandlersRepo getDeciderHandlers() {
        return deciderHandlers;
    }

    /**
     * Getter for notificationHandlers.
     *
     * @return Value of notificationHandlers
     */
    public TLNotificationHandlersRepo getNotificationHandlers() {
        return notificationHandlers;
    }

    /**
     * Getter for activityHandlers.
     *
     * @return Value of activityHandlers
     */
    public TLActivityHandlersRepo getActivityHandlers() {
        return activityHandlers;
    }

    /**
     * Getter for errorHandlers
     *
     * @return Value of errorHandlers
     */
    public TLErrorHandlersRepo getErrorHandlers() {
        return errorHandlers;
    }

    public TLMessageFlowHandlersRepo getMessageFlowHandlers() {
        return messageFlowHandlers;
    }
}
