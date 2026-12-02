import { createLeadService } from './app.js';

const PORT = Number(process.env.PORT || 3003);

const { app, logger, close } = await createLeadService();

const server = app.listen(PORT, () => {
  logger.info(`Lead Service listening on port ${PORT}`);
});

async function shutdown(signal) {
  logger.info(`Received ${signal}, shutting down Lead Service`);
  server.close(async () => {
    await close();
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
