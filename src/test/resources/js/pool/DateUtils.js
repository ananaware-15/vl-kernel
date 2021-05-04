
class DateUtils {

    constructor(id) {
        this.id = id;
    }

    nowAsUTCString() {
        const now = new Date();
        return now.toUTCString();
    }

    getId() {
        return this.id;
    }
}

module.exports = {
    DateUtils
}
