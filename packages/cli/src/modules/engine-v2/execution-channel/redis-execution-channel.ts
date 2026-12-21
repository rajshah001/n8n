import type { Logger } from '@n8n/backend-common';
import { GlobalConfig } from '@n8n/config';
import { Container } from '@n8n/di';
import type { ExecutionChannelTopic } from '@n8n/engine';
import { z } from 'zod/v3';

import type { FinishedExecution } from '../engine-finish-events';
import type {
	RedisChannelPublisher,
	RedisExecutionChannelPublisher,
} from './redis-execution-channel-publisher';

export type RedisExecutionChannelNameGenerator = (
	topic: ExecutionChannelTopic,
	executionId: string,
) => string;

async function getChannelPrefix(): Promise<string> {
	const { RedisClientService } = await import('@n8n/backend-services');
	return Container.get(RedisClientService).toValidPrefix(Container.get(GlobalConfig).redis.prefix);
}

/** Both planes must derive the same channel name, so they share this helper. */
async function createChannelNameGenerator(): Promise<RedisExecutionChannelNameGenerator> {
	const prefix = await getChannelPrefix();

	return (topic, executionId) => `${prefix}:engine-v2-${topic}:${executionId}`;
}

/**
 * One channel for the whole instance: the control plane does not know in
 * advance which executions finish, so it cannot use the channel of an execution.
 * Pub/Sub ignores the Redis database, so the name includes it. Instances that
 * share a Redis server and a prefix on different databases then stay apart.
 */
async function getFinishedExecutionChannelName(): Promise<string> {
	const { db } = Container.get(GlobalConfig).queue.bull.redis;
	return `${await getChannelPrefix()}:engine-v2-execution-finished:${db}`;
}

const finishedExecutionSchema = z.object({
	workflowId: z.string(),
	mode: z.enum(['production', 'manual']),
	status: z.enum(['completed', 'failed', 'cancelled']),
});

/**
 * Creates the data plane end of the finished execution channel. Publishing
 * does not wait, so a failed publish loses one count and not the execution.
 */
export async function createFinishedExecutionPublisher(
	publisher: RedisExecutionChannelPublisher,
): Promise<(finished: FinishedExecution) => void> {
	const channel = await getFinishedExecutionChannelName();

	return (finished) => publisher.publishToChannel(channel, JSON.stringify(finished));
}

/**
 * Starts the control plane end of the finished execution channel, on a
 * connection of its own. Redis does not keep messages, so an execution that
 * finishes while no main listens is not counted.
 */
export async function startFinishedExecutionSubscriber(
	logger: Logger,
	onFinished: (finished: FinishedExecution) => void,
): Promise<{ stop(): Promise<void> }> {
	const { RedisClientService } = await import('@n8n/backend-services');
	const channel = await getFinishedExecutionChannelName();
	// Telemetry is best effort: if Redis stays unreachable, this connection must not stop the main.
	const client = Container.get(RedisClientService).createClient({
		type: 'subscriber(n8n)',
		exitOnUnreachable: false,
	});

	client.on('message', (messageChannel: string, message: string) => {
		if (messageChannel !== channel) return;
		try {
			const parsed = finishedExecutionSchema.safeParse(JSON.parse(message));
			if (parsed.success) onFinished(parsed.data);
		} catch (error) {
			logger.debug('Discarding an unreadable finished execution message', { error });
		}
	});
	// Not awaited: a telemetry channel must not hold the boot while Redis connects.
	void (async () => {
		try {
			await client.subscribe(channel);
		} catch (error) {
			logger.warn('Failed to subscribe to the finished execution channel', { error });
		}
	})();

	return {
		stop: async () => client.disconnect(),
	};
}

/**
 * Creates the data plane end of the Redis execution channel. It disconnects
 * `client` when it stops.
 */
export async function createRedisExecutionChannelPublisher(
	client: RedisChannelPublisher,
	logger: Logger,
) {
	const { RedisExecutionChannelPublisher } = await import('./redis-execution-channel-publisher.js');

	return new RedisExecutionChannelPublisher(client, await createChannelNameGenerator(), logger);
}

/** Creates and starts the control plane end of the Redis execution channel. */
export async function startRedisExecutionChannelSubscriber(logger: Logger) {
	const { RedisClientService } = await import('@n8n/backend-services');
	const { RedisExecutionChannelSubscriber } = await import(
		'./redis-execution-channel-subscriber.js'
	);

	const subscriber = new RedisExecutionChannelSubscriber(
		Container.get(RedisClientService).createClient({ type: 'subscriber(n8n)' }),
		await createChannelNameGenerator(),
		logger,
	);
	try {
		await subscriber.start();
	} catch (error) {
		await subscriber.stop();
		throw error;
	}

	return subscriber;
}
