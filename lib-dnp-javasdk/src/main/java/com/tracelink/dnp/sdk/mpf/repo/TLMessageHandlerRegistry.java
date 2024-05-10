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
    private TLTransactionWorkflowHandlersRepo transactionWorkflowHandlers;


    /**
     * Default constructor. Instantiates all three message handler repositories.
     */
    public TLMessageHandlerRegistry() {
        deciderHandlers = new TLDeciderHandlersRepo();
        notificationHandlers = new TLNotificationHandlersRepo();
        activityHandlers = new TLActivityHandlersRepo();
        errorHandlers = new TLErrorHandlersRepo();
        transactionWorkflowHandlers = new TLTransactionWorkflowHandlersRepo();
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

    /**
     * Gets transaction workflow handlers.
     *
     * @return the transaction workflow handlers
     */
    public TLTransactionWorkflowHandlersRepo getTransactionWorkflowHandlers() {
        return transactionWorkflowHandlers;
    }
}
