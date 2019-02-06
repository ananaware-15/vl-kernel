package com.tracelink.sdk;

public interface HttpServerResponse {

    /**
     * Set the status message
     * @param statusMessage
     * @return a reference to this, so the API can be used fluently
     */
    public HttpServerResponse setStatusMessage(String statusMessage);

    /**
     * Set the status code. If the status message hasn't been explicitly set, a default status message corresponding
     * to the code will be looked-up and used.
     * @param statusCode
     * @return a reference to this, so the API can be used fluently
     */
    public HttpServerResponse setStatusCode(int statusCode);

    /**
     * Put an HTTP header
     * @param name the header name
     * @param value the header value.
     * @return a reference to this, so the API can be used fluently
     */
    public HttpServerResponse putHeader(String name, String value);

    /**
     * Write a {@link java.lang.String} to the response body, encoded using the encoding <code>enc</code>.
     * @param chunk the string to write
     * @param enc the encoding to use
     * @return a reference to this, so the API can be used fluently
     */
    public HttpServerResponse write(String chunk, String enc);

    /**
     * Write a {@link java.lang.String} to the response body, encoded in UTF-8.
     * @param chunk the string to write
     * @return a reference to this, so the API can be used fluently
     */
    public HttpServerResponse write(String chunk);

    /**
     * @param chunk the string to write before ending the response
     */
    public void end(String chunk);

    /**
     * @param chunk the string to write before ending the response
     * @param enc the encoding to use
     */
    public void end(String chunk, String enc);

    /**
     * Ends the response. If no data has been written to the response body,
     * the actual response won't get written until this method gets called.
     * <p>
     * Once the response has ended, it cannot be used any more.
     */
    public void end();



}
