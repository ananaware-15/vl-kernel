
function testMapForEach(context, event) {
    var array = event.array;
    console.log('Performing: testMapForEach : ' + array);

    array = array.map(x => x * 2);
    array.forEach((data, idx) => context.log().info('Array forEach: {}={}', idx, data));

    return {
        data: array
    };
}

function testShiftUnshift(context, event) {
    var array = event.array;
    console.log('Performing: testShiftUnshift : ' + array);

    // Pop the tail off and add 999 to the back
    let last = array.pop();
    let newLength1 = array.push(999);

    // Shift the head off and push 99 to the front
    let first = array.shift();
    let newLength2 = array.unshift(99);

    return {
        data: array,
        last: last,
        newLength1: newLength1,
        first: first,
        newLength2: newLength2
    };
}

function testEveryFindSome(context, event) {
    var array = event.array;
    console.log('Performing: testEveryFindSome : ' + array);

    // checks whether an element is even
    const even = (element) => element % 2 === 0;

    let every = array.every(even);
    let some = array.some(even);
    let found = array.find(even);
    let filter = array.filter(even);

    return {
        data: array,
        every: every,
        some: some,
        found: found,
        filter: filter
    };
}

function testTLCollection(context, event) {
    var array = context.headers().event().stack().toArray();
    array.forEach((entry, idx) => context.log().info(`${idx}: topic=${entry.eventTopic()} entry=${entry}`));

    return {
        data: array.map(entry => entry.toString())
    };
}