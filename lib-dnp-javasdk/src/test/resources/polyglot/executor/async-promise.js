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
            ctx.log().debug(`*** doWork CATCH`);
            throw err;
        });
}

module.exports = {
    handleEvent
};
