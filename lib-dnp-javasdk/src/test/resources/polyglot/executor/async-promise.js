import { BadRequestError, NotFoundError } from '@tracelink/lib-commons/errors';

function handleEvent(ctx) {
    ctx.log(`*** Enter handleEvent`);

    return ctx.doWork()
        .then((resp) => {
            ctx.log(`*** doWork THEN`);
            return {
                id: resp.id,
                idx: resp.idx,
                name: resp.name
            };
        })
        .catch((err) => {
            ctx.log(`*** doWork CATCH name='${err.name}' message='${err.message}' stack='${err.stack}'`);
            ctx.log('*** err instanceof Error? ' + (err instanceof Error));
            ctx.log('*** err instanceof BadRequestError? ' + (err instanceof BadRequestError));
            ctx.log('*** err instanceof NotFoundError? ' + (err instanceof NotFoundError));
            throw err;
        });
}

module.exports = {
    handleEvent
};
