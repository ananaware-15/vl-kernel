function testMapAccess(ctx) {
    const map = ctx.getMap();
    map.forEach((val, key) => ctx.log(`${key} = ${val}`));

    return {
        mapJson: JSON.stringify(map)
    };
}

function testJavaScriptNative(ctx, event) {
    const data = event.data;
    const arrayMap = data.values.filter((num) => num % 2 == 0).map((num) => num + 100);
    data.documents.forEach(doc => ctx.log(`doc = ${doc.idx} | ${doc.name} | ${doc.id}`));

    const docMap = data.documentMap;
    const iterator = docMap.entries();
    for (const item of iterator) {
        ctx.log(`itr = ${JSON.stringify(item)}`);
    }

    docMap.forEach((val, key) => ctx.log(`map = ${key} > ${JSON.stringify(val)}`));

    return {
        arrayMap: arrayMap,
        arrayStr: arrayMap.join('-'),
        objKeys: Object.keys(data),
        hasOwnId: data.hasOwnProperty('id') ? data.id : '--'
    };
}

module.exports = {
    testMapAccess,
    testJavaScriptNative
};
