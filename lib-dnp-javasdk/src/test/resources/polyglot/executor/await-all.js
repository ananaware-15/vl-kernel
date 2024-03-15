async function handleEvent(ctx) {
    ctx.log(`*** Enter handleEvent`);

    try {
        var start = Date.now();
        var work1 = ctx.doWork1().then((r) => processWork(ctx, r));
        var work2 = ctx.doWork2().then((r) => processWork(ctx, r));
        var work3 = ctx.doWork3().then((r) => processWork(ctx, r));
        const resp = await Promise.all([work1, work2, work3]);
        ctx.log(`*** doWork THEN took:${Date.now() - start}`);
        ctx.log(`*** resp=${JSON.stringify(resp)}`);
        return {
            resp: resp
        };
    } catch (err) {
        ctx.log(`*** doWork CATCH name='${err.name}' message='${err.message}' stack='${err.stack}'`);
        throw err;
    }
}

function processWork(ctx, resp) {
    ctx.log(`*** ${resp.name} complete`)
    return resp;
}

module.exports = {
    handleEvent
};
