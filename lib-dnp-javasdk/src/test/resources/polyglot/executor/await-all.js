async function handleEvent(ctx) {
    ctx.log().debug(`*** Enter handleEvent`);

    try {
        var start = Date.now();
        var work1 = ctx.doWork1().then((r) => processWork(ctx, r));
        var work2 = ctx.doWork2().then((r) => processWork(ctx, r));
        var work3 = ctx.doWork3().then((r) => processWork(ctx, r));
        const resp = await Promise.all([work1, work2, work3]);
        ctx.log().debug(`*** doWork THEN took:${Date.now() - start}`);
        ctx.log().debug(`*** resp=${JSON.stringify(resp)}`);
        return {
            resp: resp
        };
    } catch (err) {
        ctx.log().debug(`*** doWork CATCH name='${err.name}' message='${err.message}' stack='${err.stack}'`);
        throw err;
    }
}

function processWork(ctx, resp) {
    ctx.log().debug(`*** ${resp.name} complete`)
    return resp;
}

module.exports = {
    handleEvent
};
