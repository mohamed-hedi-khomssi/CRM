import { Kafka, logLevel } from 'kafkajs';
import { EventEmitter } from 'node:events';
import crypto from 'node:crypto';

export const CRM_TOPICS = {
  AUTH: 'crm.auth.events',
  CUSTOMER: 'crm.customer.events',
  LEAD: 'crm.lead.events',
  DEAL: 'crm.deal.events'
};

// Shared in-process bus for KAFKA_MODE=memory (local unit/integration tests)
const memoryBus = new EventEmitter();
memoryBus.setMaxListeners(50);

export class KafkaEventBus {
  constructor({ serviceName, brokers, logger, metrics }) {
    this.serviceName = serviceName;
    this.logger = logger;
    this.metrics = metrics;
    this.mode = (process.env.KAFKA_MODE || 'kafka').toLowerCase();
    this.brokers = (brokers || process.env.KAFKA_BROKERS || 'kafka:9092')
      .split(',')
      .map((b) => b.trim())
      .filter(Boolean);
    this.connected = false;
    this.producer = null;
    this.consumer = null;
    this.memoryListeners = [];

    if (this.mode === 'kafka') {
      this.kafka = new Kafka({
        clientId: serviceName,
        brokers: this.brokers,
        logLevel: logLevel.WARN,
        retry: {
          initialRetryTime: 300,
          retries: 10
        }
      });
    }
  }

  async connectProducer() {
    if (this.mode === 'memory') {
      this.connected = true;
      this.logger.info('KafkaEventBus running in in-memory mode');
      return;
    }

    this.producer = this.kafka.producer({
      allowAutoTopicCreation: true,
      idempotent: false
    });

    await this.connectWithRetry(() => this.producer.connect(), 'producer');
    this.connected = true;
    this.logger.info('Connected to Kafka producer', { brokers: this.brokers });
  }

  async publish(topic, eventType, payload, { key, correlationId } = {}) {
    const envelope = {
      eventId: crypto.randomUUID(),
      eventType,
      source: this.serviceName,
      timestamp: new Date().toISOString(),
      correlationId: correlationId || crypto.randomUUID(),
      payload
    };

    try {
      if (this.mode === 'memory') {
        setImmediate(() => memoryBus.emit(topic, envelope));
        this.metrics?.kafkaEventsProduced.inc({
          topic,
          event_type: eventType,
          status: 'success'
        });
        return envelope;
      }

      if (!this.producer || !this.connected) {
        this.logger.warn('Kafka producer not connected, skipping publish', { topic, eventType });
        this.metrics?.kafkaEventsProduced.inc({
          topic,
          event_type: eventType,
          status: 'skipped'
        });
        return envelope;
      }

      await this.producer.send({
        topic,
        messages: [
          {
            key: key ? String(key) : envelope.eventId,
            value: JSON.stringify(envelope),
            headers: {
              'event-type': eventType,
              'source-service': this.serviceName,
              'correlation-id': envelope.correlationId
            }
          }
        ]
      });

      this.metrics?.kafkaEventsProduced.inc({
        topic,
        event_type: eventType,
        status: 'success'
      });
      this.logger.debug('Published Kafka event', { topic, eventType, eventId: envelope.eventId });
      return envelope;
    } catch (err) {
      this.metrics?.kafkaEventsProduced.inc({
        topic,
        event_type: eventType,
        status: 'error'
      });
      this.logger.error('Failed to publish Kafka event', {
        topic,
        eventType,
        error: err.message
      });
      return envelope;
    }
  }

  async subscribe({ groupId, topics, onEvent }) {
    if (this.mode === 'memory') {
      for (const topic of topics) {
        const listener = async (envelope) => {
          const start = process.hrtime.bigint();
          try {
            await onEvent(topic, envelope);
            this.metrics?.kafkaEventsConsumed.inc({
              topic,
              event_type: envelope.eventType,
              status: 'success'
            });
          } catch (err) {
            this.metrics?.kafkaEventsConsumed.inc({
              topic,
              event_type: envelope.eventType,
              status: 'error'
            });
            this.logger.error('Error handling in-memory event', {
              topic,
              eventType: envelope.eventType,
              error: err.message
            });
          } finally {
            const dur = Number(process.hrtime.bigint() - start) / 1e9;
            this.metrics?.kafkaEventProcessingDuration.observe(
              { topic, event_type: envelope.eventType },
              dur
            );
          }
        };
        memoryBus.on(topic, listener);
        this.memoryListeners.push({ topic, listener });
      }
      this.logger.info('Subscribed to in-memory event topics', { groupId, topics });
      return;
    }

    this.consumer = this.kafka.consumer({
      groupId,
      sessionTimeout: 30000,
      heartbeatInterval: 3000
    });

    await this.connectWithRetry(() => this.consumer.connect(), 'consumer');

    for (const topic of topics) {
      await this.consumer.subscribe({ topic, fromBeginning: false });
    }

    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        if (!message.value) return;
        let envelope;
        try {
          envelope = JSON.parse(message.value.toString('utf8'));
        } catch (err) {
          this.logger.error('Malformed Kafka message JSON', { topic, error: err.message });
          return;
        }

        const start = process.hrtime.bigint();
        try {
          await onEvent(topic, envelope);
          this.metrics?.kafkaEventsConsumed.inc({
            topic,
            event_type: envelope.eventType || 'unknown',
            status: 'success'
          });
        } catch (err) {
          this.metrics?.kafkaEventsConsumed.inc({
            topic,
            event_type: envelope.eventType || 'unknown',
            status: 'error'
          });
          this.logger.error('Failed processing Kafka event', {
            topic,
            eventType: envelope.eventType,
            eventId: envelope.eventId,
            error: err.message
          });
        } finally {
          const dur = Number(process.hrtime.bigint() - start) / 1e9;
          this.metrics?.kafkaEventProcessingDuration.observe(
            { topic, event_type: envelope.eventType || 'unknown' },
            dur
          );
        }
      }
    });

    this.logger.info('Subscribed to Kafka topics', { groupId, topics });
  }

  async connectWithRetry(fn, label, maxAttempts = 15) {
    let attempt = 0;
    while (attempt < maxAttempts) {
      attempt += 1;
      try {
        await fn();
        return;
      } catch (err) {
        const delayMs = Math.min(1000 * attempt, 5000);
        this.logger.warn(`Kafka ${label} connection attempt ${attempt} failed, retrying...`, {
          error: err.message,
          delayMs
        });
        await new Promise((r) => setTimeout(r, delayMs));
      }
    }
    throw new Error(`Could not connect Kafka ${label} after ${maxAttempts} attempts`);
  }

  isHealthy() {
    return this.connected || this.mode === 'memory';
  }

  async disconnect() {
    for (const { topic, listener } of this.memoryListeners) {
      memoryBus.off(topic, listener);
    }
    this.memoryListeners = [];

    if (this.consumer) {
      await this.consumer.disconnect().catch(() => {});
    }
    if (this.producer) {
      await this.producer.disconnect().catch(() => {});
    }
    this.connected = false;
  }
}
