/**
 * @typedef {Object} Value - Represents a polyglot value that can be accessed using a set of language agnostic operations.  Defined by GraalVM.
 */

/**
 * @typedef {Object} JsPromise - A "thenable" interface, used to expose Java methods to JavaScript Promise objects.
 * @property {function(Value, Value): void} then - Executor to be used by JavaScript Promise to either resolve or reject the promise
 */

/**
 * Await on the given executor as if it were a JavaScript Promise.
 *
 * @param {JsPromise} executor - The executor function of the JavaScript Promise
 * @returns Promise
 */
async function _tlAwaitExecutor(executor) {
    return await executor;
}
