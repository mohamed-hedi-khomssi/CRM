import { createNotificationAnalyticsService } from './app.js';

const PORT = Number(process.env.PORT || 3005);

const { app, logger, close } = await createNotificationAnalyticsService();

const server = app.listen(PORT, () => {
  logger.info(`Notification & Analytics Service listening on port ${PORT}`);
});

async function shutdown(signal) {
  logger.info(`Received ${signal}, shutting down Notification & Analytics Service`);
  server.close(async () => {
    await close();
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
