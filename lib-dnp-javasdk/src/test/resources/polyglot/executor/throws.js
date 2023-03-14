import { BadRequestError, NotFoundError } from '@tracelink/lib-commons/errors';

function handleEvent(ctx, event) {
    ctx.log().debug(`*** Enter handleEvent: ${JSON.stringify(event)}`);

    switch (event.test) {
        case 'inline':
            throw 'Inline error';
        case 'error':
            throw new Error('Error object');
        case 'bad-request':
            throw new BadRequestError('BadRequestError object');
        case 'not-found':
            throw new NotFoundError('NotFoundError object');
    }

    return { };
}

module.exports = {
    handleEvent
};
