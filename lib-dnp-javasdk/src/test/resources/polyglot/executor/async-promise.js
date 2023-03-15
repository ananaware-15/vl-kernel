import { BadRequestError, NotFoundError } from '@tracelink/lib-commons/errors';

function handleEvent(ctx) {
    ctx.log().debug(`*** Enter handleEvent`);

    return ctx.doWork()
        .then((resp) => {
            ctx.log().debug(`*** doWork THEN`);
            return {
                id: resp.id,
                idx: resp.idx,
                name: resp.name
            };
        })
        .catch((err) => {
            ctx.log().debug(`*** doWork CATCH name='${err.name}' message='${err.message}' stack='${err.stack}'`);
            ctx.log().debug('*** err instanceof Error? ' + (err instanceof Error));
            ctx.log().debug('*** err instanceof BadRequestError? ' + (err instanceof BadRequestError));
            ctx.log().debug('*** err instanceof NotFoundError? ' + (err instanceof NotFoundError));
            throw err;
        });
}

module.exports = {
    handleEvent
};
