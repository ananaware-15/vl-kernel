import { BadRequestError, NotFoundError } from '@tracelink/lib-commons/errors';

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {

    var resp = {};

    try {
        resp.data = await context.transport().events().send('foo:foo-bar:v1', {});
    } catch (err) {
        resp.name = err.name,
        resp.message = err.message,
        resp.stack = err.stack,
        resp.isError = (err instanceof Error),
        resp.isBadRequest = (err instanceof BadRequestError),
        resp.isNotFound = (err instanceof NotFoundError)
    }

    return resp;
}
