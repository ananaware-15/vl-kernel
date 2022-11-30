class BadRequestError extends Error {
  constructor(message) {
    super(message);
    this.name = 'BadRequestException';
    this.message = message;
  }
}