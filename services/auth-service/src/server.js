import { createAuthService } from './app.js';

const PORT = Number(process.env.PORT || 3001);

const { app, logger, close } = await createAuthService();

const server = app.listen(PORT, () => {
  logger.info(`Auth Service listening on port ${PORT}`);
});

async function shutdown(signal) {
  logger.info(`Received ${signal}, shutting down Auth Service`);
  server.close(async () => {
    await close();
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
