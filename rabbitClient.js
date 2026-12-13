const amqp = require('amqplib');

const RESERVATIONS_QUEUE = 'catarman_moto.reservations';
const DLQ_QUEUE = 'catarman_moto.dlq';

let connection = null;
let publishChannel = null;
let workerChannel = null;
let isConnected = false;

function buildEventPayload(eventType, data) {
  return {
    eventType,
    eventId: `evt-${Date.now()}-${Math.floor(100 + Math.random() * 900)}`,
    timestamp: new Date().toISOString(),
    source: 'catarman-motorcycle-rental-system',
    data,
  };
}

async function setupQueues(channel) {
  await channel.assertQueue(DLQ_QUEUE, { durable: true });
  await channel.assertQueue(RESERVATIONS_QUEUE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': DLQ_QUEUE,
    },
  });
}

async function startReservationWorker(channel) {
  await channel.prefetch(1);

  channel.consume(
    RESERVATIONS_QUEUE,
    async (msg) => {
      if (!msg) return;

      try {
        const payload = JSON.parse(msg.content.toString());

        // Simulate failure if payload explicitly requests a DLQ test
        if (payload?.data?.simulateFailure === true) {
          throw new Error('Simulated consumer failure for DLQ verification');
        }

        console.log(
          `[RabbitMQ Worker] Processed ${payload.eventType} (${payload.eventId}) for reservation ${payload?.data?.reservationId || 'N/A'}`
        );
        channel.ack(msg);
      } catch (err) {
        console.error('[RabbitMQ Worker] Routing failed message to DLQ:', err.message);
        // requeue = false sends the message to the configured Dead Letter Queue
        channel.nack(msg, false, false);
      }
    },
    { noAck: false }
  );
}

async function initRabbitMQ() {
  const url = process.env.RABBITMQ_URL;
  if (!url) {
    console.warn('RABBITMQ_URL not set; skipping RabbitMQ broker.');
    return null;
  }

  try {
    connection = await amqp.connect(url);

    connection.on('error', (err) => {
      isConnected = false;
      console.error('RabbitMQ connection error:', err.message);
    });

    connection.on('close', () => {
      isConnected = false;
      console.warn('RabbitMQ connection closed.');
    });

    publishChannel = await connection.createChannel();
    workerChannel = await connection.createChannel();

    await setupQueues(publishChannel);
    await startReservationWorker(workerChannel);

    isConnected = true;
    console.log('RabbitMQ connected; queues and worker ready.');
    return connection;
  } catch (err) {
    isConnected = false;
    console.error('Initial RabbitMQ connection failed:', err.message);
    return null;
  }
}

async function publishReservationEvent(eventType, data) {
  if (!publishChannel || !isConnected) {
    return false;
  }

  try {
    const event = buildEventPayload(eventType, data);
    const buffer = Buffer.from(JSON.stringify(event));

    const sent = publishChannel.sendToQueue(RESERVATIONS_QUEUE, buffer, {
      persistent: true,
      contentType: 'application/json',
    });

    return sent;
  } catch (err) {
    console.error('RabbitMQ publish error:', err.message);
    return false;
  }
}

module.exports = {
  initRabbitMQ,
  publishReservationEvent,
  RESERVATIONS_QUEUE,
  DLQ_QUEUE,
};