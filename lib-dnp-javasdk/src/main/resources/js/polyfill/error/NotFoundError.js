class NotFoundError extends Error {
  constructor(message) {
    super(message);
    this.name = 'NotFoundException';
    this.message = message;
  }
}