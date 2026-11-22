#!/usr/bin/env python3
"""
Drains unread messages from a Kafka topic for a consumer group.

This advances offsets for the selected group by consuming until no new
messages are returned for a configurable number of consecutive polls.
"""

import argparse
import sys
import time
from typing import Optional

from beartype import beartype
from confluent_kafka import Consumer, KafkaException
from rupert_prosumer import RupertProsumer
from rupert_prosumer.rupert_prosumer import _check_committed_offsets  # pylint: disable=no-name-in-module


class RupertTopicDrainer(RupertProsumer):
	"""Consumes unread messages and commits offsets for a topic."""

	@beartype
	def __init__(self, config_file: str, group_id: Optional[str] = None) -> None:
		super().__init__(config_file)
		try:
			self.consumer_cfg = self.config['kafka']['connection'] | self.config['kafka']['consumer']
			if group_id:
				self.consumer_cfg['group.id'] = group_id
			self.consumer_cfg['enable.auto.commit'] = False
			self.consumer_cfg['enable.auto.offset.store'] = True
			self.consumer_cfg.setdefault('auto.offset.reset', 'earliest')
		except (AttributeError, KeyError, TypeError, ValueError) as e:
			raise RuntimeError(f"Kafka config error: {e}") from e

	@beartype
	def _resolve_topic_name(self, topic: str) -> str:
		try:
			return self.config['kafka']['topics'].get(topic, topic)
		except (AttributeError, KeyError, TypeError) as e:
			raise RuntimeError(f"Topic config error: {e}") from e

	# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
	# pylint: disable=too-many-branches,too-many-statements
	@beartype
	def drain_topic(
		self,
		topic: str,
		poll_timeout: float = 1.0,
		idle_polls: int = 3,
		commit_every: int = 100,
		assignment_timeout: float = 30.0,
		max_errors: int = 5,
	) -> int:
		"""Drain the topic and return the number of consumed records."""
		if (poll_timeout <= 0 or assignment_timeout <= 0 or idle_polls < 1
				or commit_every < 1 or max_errors < 1):
			raise ValueError("Poll and assignment timeouts and all counts must be positive")
		topic_name = self._resolve_topic_name(topic)
		drained_count = 0
		empty_polls = 0
		errors = 0
		assignment_deadline = time.monotonic() + assignment_timeout
		assigned = False
		revoked = False
		consumer = None

		try:
			consumer = Consumer(self.consumer_cfg)
			expected = self._topic_partitions(consumer, topic_name, assignment_timeout)

			def on_assignment_change(_consumer, _partitions):
				nonlocal revoked
				if assigned:
					revoked = True

			consumer.subscribe([topic_name],
							   on_revoke=on_assignment_change,
							   on_lost=on_assignment_change)

			print(
				f"Draining topic '{topic_name}' for consumer group '{self.consumer_cfg.get('group.id')}'."
			)

			while empty_polls < idle_polls:
				was_assigned = assigned
				if not assigned and time.monotonic() >= assignment_deadline:
					raise RuntimeError("Timed out waiting for Kafka partition assignment")
				timeout = poll_timeout if assigned else min(
					poll_timeout, max(0.0, assignment_deadline - time.monotonic())
				)
				msg = consumer.poll(timeout)
				current = {(part.topic, part.partition) for part in consumer.assignment()}
				if revoked or (assigned and current != expected):
					raise RuntimeError("Kafka partition ownership changed during draining")
				if current and current != expected:
					raise RuntimeError("Drainer must own every partition of the topic")
				assigned = bool(current)
				if msg is not None and msg.error():
					error = msg.error()
					errors += 1
					if error.fatal() or errors >= max_errors:
						raise RuntimeError(f"Kafka message error while draining: {error}")
					print(f"Kafka message error while draining: {error}", file=sys.stderr)
					continue
				if not assigned:
					if msg is not None:
						raise RuntimeError("Received a record without a partition assignment")
					continue
				errors = 0
				if msg is None:
					if was_assigned:
						empty_polls += 1
					continue

				empty_polls = 0
				drained_count += 1

				if drained_count % commit_every == 0:
					self._commit(consumer)

			if self._topic_partitions(consumer, topic_name, assignment_timeout) != expected:
				raise RuntimeError("Kafka topic partitions changed during draining")
			if drained_count > 0:
				self._commit(consumer)

			return drained_count
		except (KafkaException, RuntimeError, TypeError, ValueError) as e:
			raise RuntimeError(f"Kafka drain error: {e}") from e
		finally:
			if consumer is not None:
				consumer.close()

	@staticmethod
	def _topic_partitions(consumer, topic: str, timeout: float) -> set[tuple[str, int]]:
		"""Read the topic partition set without requesting automatic topic creation."""
		metadata = consumer.list_topics(timeout=timeout)
		topic_metadata = metadata.topics.get(topic)
		if topic_metadata is None:
			raise RuntimeError(f"Kafka topic does not exist: {topic}")
		if topic_metadata.error is not None:
			raise RuntimeError(f"Kafka topic metadata error: {topic_metadata.error}")
		partitions = {(topic, partition) for partition in topic_metadata.partitions}
		if not partitions:
			raise RuntimeError(f"Kafka topic has no partitions: {topic}")
		return partitions

	@staticmethod
	def _commit(consumer) -> None:
		"""Ensure all returned partition commits succeeded."""
		_check_committed_offsets(consumer.commit(asynchronous=False))

	# pylint: enable=too-many-arguments,too-many-positional-arguments,too-many-locals
	# pylint: enable=too-many-branches,too-many-statements


def _build_parser() -> argparse.ArgumentParser:
	parser = argparse.ArgumentParser(
		description='Consume and clear unread Kafka messages for a topic and consumer group.'
	)
	parser.add_argument(
		'--config-file',
		required=True,
		help='Path to the Rupert Prosumer JSON config file.',
	)
	parser.add_argument(
		'--topic',
		required=True,
		help='Topic key from kafka.topics or a raw Kafka topic name.',
	)
	parser.add_argument(
		'--group-id',
		default=None,
		help='Optional override for kafka.consumer.group.id.',
	)
	parser.add_argument(
		'--poll-timeout',
		type=float,
		default=1.0,
		help='Consumer poll timeout in seconds. Default: 1.0',
	)
	parser.add_argument(
		'--idle-polls',
		type=int,
		default=3,
		help='Number of consecutive empty polls before exiting. Default: 3',
	)
	parser.add_argument(
		'--commit-every',
		type=int,
		default=100,
		help='Commit offsets after this many drained messages. Default: 100',
	)
	parser.add_argument(
		'--assignment-timeout',
		type=float,
		default=30.0,
		help='Maximum seconds to wait for partition assignment. Default: 30',
	)
	parser.add_argument(
		'--max-errors',
		type=int,
		default=5,
		help='Maximum consecutive Kafka message errors. Default: 5',
	)
	return parser


def main() -> int:
	"""Run the drain command and report its result."""
	parser = _build_parser()
	args = parser.parse_args()

	if args.poll_timeout <= 0:
		parser.error('--poll-timeout must be greater than 0')
	if args.idle_polls < 1:
		parser.error('--idle-polls must be at least 1')
	if args.commit_every < 1:
		parser.error('--commit-every must be at least 1')
	if args.assignment_timeout <= 0:
		parser.error('--assignment-timeout must be greater than 0')
	if args.max_errors < 1:
		parser.error('--max-errors must be at least 1')

	try:
		drainer = RupertTopicDrainer(args.config_file, args.group_id)
		drained_count = drainer.drain_topic(
			topic=args.topic,
			poll_timeout=args.poll_timeout,
			idle_polls=args.idle_polls,
			commit_every=args.commit_every,
			assignment_timeout=args.assignment_timeout,
			max_errors=args.max_errors,
		)
	except (OSError, KafkaException, RuntimeError, TypeError, ValueError) as error:
		print(f"Kafka drain error: {error}", file=sys.stderr)
		return 1

	summary = f"Drained {drained_count} unread message(s) from topic '{args.topic}'."
	print(summary)
	return 0


if __name__ == '__main__':
	sys.exit(main())
