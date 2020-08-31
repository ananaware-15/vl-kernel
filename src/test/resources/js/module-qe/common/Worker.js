
class Worker {

    constructor() {
        this.dateString = '';
    }

    beginWork() {
        console.log('Starting Work')
        const now = new Date();
        this.dateString = now.toUTCString();
    }

    endWork() {
        console.log('Ending Work: ' + `Work Started ${this.dateString}`);
        return `Work Started ${this.dateString}`
    }

}

module.exports = {
    Worker
}

