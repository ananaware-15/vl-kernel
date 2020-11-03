import { DateUtils } from '/common/DateUtils'

class Worker {

    constructor(id) {
        this.dateString = '';
        this.dateUtils = new DateUtils(id);
    }

    beginWork() {
        console.log('Starting Work')
        this.dateString = this.dateUtils.nowAsUTCString();
    }

    endWork() {
        const id = this.dateUtils.getId();
        console.log(`Ending Work: Work Started ${this.dateString} for ${id}`);
        return `Work Started ${this.dateString}`
    }

}

module.exports = {
    Worker
}
