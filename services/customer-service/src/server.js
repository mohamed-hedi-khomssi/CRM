import { createCustomerService } from './app.js';

const PORT = Number(process.env.PORT || 3002);

const { app, logger, close } = await createCustomerService();

const server = app.listen(PORT, () => {
  logger.info(`Customer Service listening on port ${PORT}`);
});

async function shutdown(signal) {
  logger.info(`Received ${signal}, shutting down Customer Service`);
  server.close(async () => {
    await close();
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
