import { createDealService } from './app.js';

const PORT = Number(process.env.PORT || 3004);

const { app, logger, close } = await createDealService();

const server = app.listen(PORT, () => {
  logger.info(`Deal Service listening on port ${PORT}`);
});

async function shutdown(signal) {
  logger.info(`Received ${signal}, shutting down Deal Service`);
  server.close(async () => {
    await close();
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
