/**
 * Handle incoming event.
 *
 * @param {OpusContext} context - Opus context
 * @param {*} event - Event data
 */
function handleEvent (context, event) {
    context.log().debug(`Running test ${event.testName}`);
    switch (event.testName) {
        case 'testToArray':
            return testToArray(context);
        case 'testIterate':
            return testIterate(context);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

function testToArray (context) {
    const applicationMemberships = context.headers().event().applicationMemberships();
    const appMembershipPermissionsFromArray = applicationMemberships.toArray()
        .flatMap(mem => mem.roles().toArray())
        .flatMap(role => getPermissions(role));

    const processNetworkMemberships = context.headers().event().processNetworkMemberships();
    const pnMembershipPermissionsFromArray = processNetworkMemberships.toArray()
        .flatMap(mem => mem.roles().toArray())
        .flatMap(role => getPermissions(role));

    const permissionsFromArray = appMembershipPermissionsFromArray.concat(pnMembershipPermissionsFromArray);
    return {
        permissions: permissionsFromArray
    };
}

function testIterate (context) {
    const applicationMemberships = context.headers().event().applicationMemberships();
    const appMembershipPermissionsFromIterate = [];
    for (let member of applicationMemberships) {
        for (let role of member.roles()) {
            for (let permission of role.permissions()) {
                appMembershipPermissionsFromIterate.push(permission.displayName());
            }
        }
    }

    const processNetworkMemberships = context.headers().event().processNetworkMemberships();
    const pnMembershipPermissionsFromIterate = [];
    for (let member of processNetworkMemberships) {
        for (let role of member.roles()) {
            for (let permission of role.permissions()) {
                pnMembershipPermissionsFromIterate.push(permission.displayName());
            }
        }
    }

    const permissionsFromIterate = appMembershipPermissionsFromIterate.concat(pnMembershipPermissionsFromIterate);
    return {
        permissions: permissionsFromIterate
    };
}

function getPermissions (role) {
  return role.permissions().toArray().map(perm => perm.displayName());
}
