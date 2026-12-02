import { createApiGateway } from './app.js';

const PORT = Number(process.env.PORT || 3000);

const { app, logger, close } = createApiGateway();

const server = app.listen(PORT, () => {
  logger.info(`API Gateway listening on port ${PORT}`);
});

async function shutdown(signal) {
  logger.info(`Received ${signal}, shutting down API Gateway`);
  server.close(async () => {
    await close();
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
