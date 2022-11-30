
class DateUtils {

    constructor(id) {
        this.id = id;
    }

    nowAsISOString() {
        const now = new Date();
        return now.toISOString();
    }

    getId() {
        return this.id;
    }
}

module.exports = {
    DateUtils
}
