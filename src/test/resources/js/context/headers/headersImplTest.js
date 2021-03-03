async function getCompanyMemberships(context, event) {
    const eventHeaders = context.headers().event();

    const companyMemberships = eventHeaders.companyMemberships();
    const size = companyMemberships.size();
    console.log('Company Memberships Length: ' + size);

    const membership1 = companyMemberships.get(0);
    const networkNodeId1 = membership1.networkNodeId();
    console.log('Company Membership 1 Network Node ID: ' + networkNodeId1);

    const membership2 = companyMemberships.get(1);
    const networkNodeId2 = membership2.networkNodeId();
    console.log('Company Membership 2 Network Node ID: ' + networkNodeId2);

    return {
        'size': size,
        'networkNodeId1': networkNodeId1,
        'networkNodeId2': networkNodeId2
    };
}

async function getApplicationMemberships(context, event) {
    const eventHeaders = context.headers().event();

    const appMemberships = eventHeaders.applicationMemberships();
    console.log('App Memberships: ' + appMemberships);
    console.log('App Memberships Length: ' + appMemberships.size());

    const membership1 = appMemberships.get(0);
    console.log('App Membership 1: ' + membership1);
    console.log('App Membership 1 Name: ' + membership1.applicationName());

    const roles = membership1.roles();
    const role1 = roles.get(0);
    const role2 = roles.get(1);
    console.log('App Membership 1 Role 1 Node ID: ' + role1.networkNodeId());
    console.log('App Membership 1 Role 2 Node ID: ' + role2.networkNodeId());

    const permissions = role1.permissions();
    const permission1 = permissions.get(0);
    console.log('App Membership 1 Role 1 Permission Name: ' + permission1.permissionName());
    return "done";
}

async function getProcessNetworkMemberships(context, event) {
    const eventHeaders = context.headers().event();

    const processNetworkMemberships = eventHeaders.processNetworkMemberships();
    console.log('PN Memberships: ' + processNetworkMemberships);
    console.log('PN Memberships Length: ' + processNetworkMemberships.size());

    const membership1 = processNetworkMemberships.get(0);
    console.log('PN Membership 1: ' + membership1);
    console.log('PN Membership 1 Name: ' + membership1.processNetworkName());

    const roles = membership1.roles();
    const role1 = roles.get(0);
    const role2 = roles.get(1);
    console.log('PN Membership 1 Role 1 Node ID: ' + role1.networkNodeId());
    console.log('PN Membership 1 Role 2 Node ID: ' + role2.networkNodeId());

    const permissions = role1.permissions();
    const permission1 = permissions.get(0);
    console.log('PN Membership 1 Role 1 Permission Name: ' + permission1.permissionName());
    return "done";
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    switch (event.message) {
        case 'getCompanyMemberships':
            return await getCompanyMemberships(context, event);
        case 'getApplicationMemberships':
            return await getApplicationMemberships(context, event);
        case 'getProcessNetworkMemberships':
            return await getProcessNetworkMemberships(context, event);
        default:
            throw new Error('Invalid message: ' + event.message);
    }
}