# pylint: disable=missing-module-docstring,missing-function-docstring,not-callable
# pylint: disable=consider-using-with,protected-access
# pylint: disable=cell-var-from-loop,too-many-locals,too-many-statements
import asyncio
import io
import json
import os
import tempfile
import threading
import time
import traceback
import uuid
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from behave import then
from confluent_kafka import Consumer, TopicPartition
from rupert_prosumer import ConfirmedDeliveryError, RupertProsumer, RupertProsumerAdminClient
from rupert_prosumer.rupert_prosumer import _producer_config  # pylint: disable=no-name-in-module

import drain_kafka_topic
import init_topics


MODULE = 'rupert_prosumer.rupert_prosumer'


def _config(directory):
	return {
		'kafka': {
			'connection': {'bootstrap.servers': 'localhost:9092'},
			'consumer': {'group.id': 'test'},
			'topics': {'source': 'source-topic'},
			'dead_letter_topic': 'dead.letter.queue',
		},
		'logging': {'log_directory': directory, 'rotation': None, 'retention': None},
	}


def _prosumer(context):
	directory = tempfile.TemporaryDirectory()
	context.add_cleanup(directory.cleanup)
	path = Path(directory.name) / 'config.json'
	path.write_text(json.dumps(_config(directory.name)), encoding='utf-8')
	return RupertProsumer(str(path)), path


def _message(offset=0):
	message = MagicMock()
	message.error.return_value = None
	message.value.return_value = b'payload'
	message.key.return_value = b'key'
	message.headers.return_value = [('existing', b'header')]
	message.topic.return_value = 'source-topic'
	message.partition.return_value = 0
	message.offset.return_value = offset
	return message


def _drain_consumer(partitions=(0,)):
	consumer = MagicMock()
	topic = 'source-topic'
	metadata = MagicMock()
	metadata.error = None
	metadata.partitions = {partition: MagicMock() for partition in partitions}
	consumer.list_topics.return_value.topics = {topic: metadata}
	consumer.assignment.return_value = [TopicPartition(topic, part) for part in partitions]
	return consumer


@then("the production consumer safely handles processing and delivery failures")
def consumer_dead_letter(context):
	client, _ = _prosumer(context)
	message = _message()
	consumer = MagicMock()
	order = []
	consumer.poll.return_value = message
	def commit(**_kwargs):
		order.append('commit')
		if order.count('commit') == 1:
			return [MagicMock(error='commit unavailable')]
		return [MagicMock(error=None)]
	consumer.commit.side_effect = commit
	producer = MagicMock()
	attempts = []

	def produce(topic, **kwargs):
		attempts.append((topic, kwargs))
		order.append('produce')
		kwargs['on_delivery'](RuntimeError('delivery failed') if len(attempts) == 1 else None, None)

	producer.produce.side_effect = produce
	def flush(_timeout):
		order.append('flush')
		return 0
	producer.flush.side_effect = flush
	client.process_event = MagicMock(side_effect=ValueError('bad event'))
	client.consecutive_errors['max'] = 3
	with ExitStack() as stack:
		stack.enter_context(patch(f'{MODULE}.Consumer', return_value=consumer))
		producer_factory = stack.enter_context(patch(f'{MODULE}.Producer', return_value=producer))
		stack.enter_context(patch(f'{MODULE}.RupertLogger'))
		stack.enter_context(patch(f'{MODULE}.time.sleep'))
		try:
			client.listen('source')
		except RuntimeError as error:
			assert 'Consecutive error count' in str(error)
		else:
			raise AssertionError('Expected the consecutive failure limit')
	assert len(attempts) == 2
	assert producer_factory.call_args.args[0]['acks'] == 'all'
	assert order == ['produce', 'flush', 'produce', 'flush', 'commit', 'commit']
	assert attempts[1][0] == 'dead.letter.queue'
	assert attempts[1][1]['value'] == b'payload'
	assert attempts[1][1]['key'] == b'key'
	assert ('rupert.error.type', b'ValueError') in attempts[1][1]['headers']
	assert ('rupert.source.offset', b'0') in attempts[1][1]['headers']
	assert consumer.commit.call_count == 2
	consumer.commit.assert_called_with(message=message, asynchronous=False)
	assert consumer.poll.call_count == 1
	consumer.close.assert_called_once()


@then("the production consumer counts consecutive failures correctly")
def consumer_error_count(context):
	client, _ = _prosumer(context)
	failed = MagicMock()
	failed.error.return_value = MagicMock(fatal=lambda: False)
	consumer = MagicMock()
	consumer.poll.side_effect = [RuntimeError('poll error'), failed, None, failed]
	client.consecutive_errors['max'] = 3
	with patch(f'{MODULE}.Consumer', return_value=consumer) as factory, \
		 patch(f'{MODULE}.RupertLogger'), patch(f'{MODULE}.time.sleep'):
		try:
			client.listen('source')
		except RuntimeError as error:
			assert 'count has reached 3' in str(error)
		else:
			raise AssertionError('Expected the consecutive failure limit')
	assert consumer.poll.call_count == 4
	consumer.commit.assert_not_called()
	assert factory.call_args.args[0]['enable.auto.commit'] is False
	assert factory.call_args.args[0]['enable.auto.offset.store'] is False


@then("exhausted dead-letter retries leave the event uncommitted")
def consumer_dlq_exhausted(context):
	client, _ = _prosumer(context)
	consumer = MagicMock()
	consumer.poll.return_value = _message()
	client.process_event = MagicMock(side_effect=TypeError('bad event'))
	client.consecutive_errors['max'] = 2
	producer = MagicMock()
	producer.produce.side_effect = BufferError('unavailable')
	with patch(f'{MODULE}.Consumer', return_value=consumer), \
		 patch(f'{MODULE}.Producer', return_value=producer), \
		 patch(f'{MODULE}.RupertLogger'), patch(f'{MODULE}.time.sleep'):
		try:
			client.listen('source')
		except RuntimeError as error:
			assert 'count has reached 2' in str(error)
		else:
			raise AssertionError('Expected retry exhaustion')
	assert producer.produce.call_count == 2
	consumer.commit.assert_not_called()
	assert consumer.poll.call_count == 1


@then("exhausted commit retries stop without polling another event")
def consumer_commit_exhausted(context):
	client, _ = _prosumer(context)
	consumer = MagicMock()
	consumer.poll.return_value = _message()
	consumer.commit.return_value = [MagicMock(error='commit unavailable')]
	client.process_event = MagicMock()
	client.consecutive_errors['max'] = 2
	with patch(f'{MODULE}.Consumer', return_value=consumer), \
		 patch(f'{MODULE}.RupertLogger'), patch(f'{MODULE}.time.sleep'):
		try:
			client.listen('source')
		except RuntimeError as error:
			assert 'commit unavailable' in str(error)
		else:
			raise AssertionError('Expected retry exhaustion')
	assert consumer.poll.call_count == 1
	assert consumer.commit.call_count == 2
	consumer.close.assert_called_once()


@then("the production consumer rejects unsafe delivery configuration")
def consumer_configuration(context):
	for setting, value in [('dead_letter_topic', None), ('enable.auto.commit', True),
						   ('enable.auto.offset.store', True)]:
		client, _ = _prosumer(context)
		if setting == 'dead_letter_topic':
			del client.config['kafka'][setting]
		else:
			client.config['kafka']['consumer'][setting] = value
		with patch(f'{MODULE}.Consumer') as consumer, patch(f'{MODULE}.RupertLogger'):
			try:
				client.listen('source')
			except RuntimeError as error:
				assert setting in str(error)
			else:
				raise AssertionError('Expected invalid consumer configuration to fail')
			consumer.assert_not_called()


@then("successful production processing commits and resets the failure count")
def consumer_success(context):
	client, _ = _prosumer(context)
	consumer = MagicMock()
	message = _message()
	consumer.poll.side_effect = [RuntimeError('temporary poll failure'), message]
	consumer.commit.return_value = [MagicMock(error=None)]
	client.process_event = MagicMock(side_effect=lambda _: client.stop())
	with patch(f'{MODULE}.Consumer', return_value=consumer), patch(f'{MODULE}.RupertLogger'):
		client.listen('source')
	consumer.commit.assert_called_once_with(message=message, asynchronous=False)
	assert client.consecutive_errors['count'] == 0


@then("the production consumer counts repeated processing failures")
def consumer_processing_failures(context):
	client, _ = _prosumer(context)
	consumer = MagicMock()
	messages = [_message(0), _message(1)]
	consumer.poll.side_effect = messages
	consumer.commit.return_value = [MagicMock(error=None)]
	client.process_event = MagicMock(side_effect=TypeError('bad event'))
	client.consecutive_errors['max'] = 2
	producer = MagicMock()
	producer.produce.side_effect = lambda _topic, **kwargs: kwargs['on_delivery'](None, None)
	producer.flush.return_value = 0
	with patch(f'{MODULE}.Consumer', return_value=consumer), \
		 patch(f'{MODULE}.Producer', return_value=producer), patch(f'{MODULE}.RupertLogger'):
		try:
			client.listen('source')
		except RuntimeError as error:
			assert 'count has reached 2' in str(error)
		else:
			raise AssertionError('Expected the consecutive failure limit')
	assert producer.produce.call_count == 2
	assert consumer.commit.call_count == 2
	assert consumer.poll.call_count == 2


@then("the producer success log includes the server and topic")
def producer_success_log(context):
	client, _ = _prosumer(context)
	logger = MagicMock()
	producer = MagicMock()
	producer.produce = AsyncMock()
	producer.poll = AsyncMock()
	producer.flush = AsyncMock()
	producer.close = AsyncMock()

	async def run():
		future = asyncio.get_running_loop().create_future()
		future.set_result(None)
		producer.produce.return_value = future
		with patch(f'{MODULE}.AIOProducer', return_value=producer), \
			 patch(f'{MODULE}.RupertLogger', return_value=logger):
			await client.send('source', b'payload')

	asyncio.run(run())
	producer.produce.assert_awaited_once_with('source-topic', b'payload')
	logger.success.assert_called_once_with(
		'Successfully sent event: bootstrap.servers=localhost:9092, topic=source-topic'
	)
	client.close()


@then("the production producer distinguishes confirmed delivery from failure")
def producer_confirmed(context):
	client, _ = _prosumer(context)
	logger = MagicMock()
	logger.success.side_effect = RuntimeError('log failed')
	producer = MagicMock()
	producer.produce = AsyncMock()
	producer.poll = AsyncMock()
	producer.flush = AsyncMock()
	producer.close = AsyncMock(side_effect=RuntimeError('close failed'))

	async def run():
		future = asyncio.get_running_loop().create_future()
		future.set_result(None)
		producer.produce.return_value = future
		with patch(f'{MODULE}.AIOProducer', return_value=producer) as factory, \
			 patch(f'{MODULE}.RupertLogger', return_value=logger):
			try:
				await client.send('source', b'payload')
			except ConfirmedDeliveryError as error:
				assert error.delivery_confirmed
				assert [str(item) for item in error.errors] == ['log failed', 'close failed']
			else:
				raise AssertionError('Expected confirmed-delivery error')
		producer.produce.assert_awaited_once_with('source-topic', b'payload')
		assert factory.call_args.args[0]['acks'] == 'all'
		producer.close.assert_awaited_once()

	asyncio.run(run())
	client.close()

	client, _ = _prosumer(context)
	producer = MagicMock()
	producer.produce = AsyncMock(side_effect=RuntimeError('delivery failed'))
	producer.close = AsyncMock()
	with patch(f'{MODULE}.AIOProducer', return_value=producer), patch(f'{MODULE}.RupertLogger'):
		try:
			asyncio.run(client.send('source', b'payload'))
		except RuntimeError as error:
			assert not isinstance(error, ConfirmedDeliveryError)
			assert 'delivery failed' in str(error)
		else:
			raise AssertionError('Expected delivery failure')
		producer.close.assert_awaited_once()
	client.close()


@then("invalid reload leaves the production prosumer configuration unchanged")
def reload_invalid(context):
	client, path = _prosumer(context)
	previous = client.config
	for setting in ('allow_sensitive_trace_payloads', 'allow_sensitive_processing_errors'):
		invalid = _config(str(path.parent))
		invalid['logging'][setting] = 'false'
		path.write_text(json.dumps(invalid), encoding='utf-8')
		try:
			client.reload()
		except TypeError:
			pass
		else:
			raise AssertionError('Expected invalid configuration to be rejected')
		assert client.config is previous
	client.config['logging']['allow_sensitive_trace_payloads'] = 'false'
	assert client._RupertProsumer__allow_sensitive_trace_payloads() is False


@then("the drain CLI drains and closes a mocked consumer")
def drain_cli(context):
	_, path = _prosumer(context)
	message = _message()
	consumer = _drain_consumer()
	consumer.poll.side_effect = [message, None]
	consumer.commit.return_value = [MagicMock(error=None)]
	stdout = io.StringIO()
	with patch('sys.argv', ['drain_kafka_topic.py', '--config-file', str(path),
							'--topic', 'source', '--idle-polls', '1']), \
		 patch.object(drain_kafka_topic, 'Consumer', return_value=consumer), redirect_stdout(stdout):
		assert drain_kafka_topic.main() == 0
	assert 'Drained 1 unread message' in stdout.getvalue()
	consumer.commit.assert_called_once_with(asynchronous=False)
	consumer.close.assert_called_once()
	consumer.reset_mock()
	consumer.poll.side_effect = [message, None]
	consumer.commit.return_value = [MagicMock(error='commit failed')]
	output = io.StringIO()
	with patch('sys.argv', ['drain_kafka_topic.py', '--config-file', str(path),
							'--topic', 'source', '--idle-polls', '1']), \
		 patch.object(drain_kafka_topic, 'Consumer', return_value=consumer), \
		 redirect_stdout(output), redirect_stderr(output):
		assert drain_kafka_topic.main() == 1
	assert 'commit failed' in output.getvalue()
	assert 'Drained 1 unread' not in output.getvalue()
	consumer.close.assert_called_once()


@then("the topic initializer does not print the configuration")
def init_does_not_print(context):
	_, path = _prosumer(context)
	config = _config(str(path.parent))
	config['kafka']['connection']['sasl.password'] = 'sensitive-test-value'
	path.write_text(json.dumps(config), encoding='utf-8')
	output = io.StringIO()
	with patch('sys.argv', ['init_topics.py', '--config-file', str(path),
							'--skip-topic-initialize']), redirect_stdout(output), redirect_stderr(output):
		assert init_topics.main() == 0
	assert 'sensitive-test-value' not in output.getvalue()
	assert output.getvalue() == ''


@then("the production admin APIs use the Kafka clients")
def admin_apis(context):
	_, path = _prosumer(context)
	admin = MagicMock()
	admin.create_topics.return_value = {'source-topic': MagicMock()}
	admin.delete_topics.return_value = {'source-topic': MagicMock()}
	consumer = MagicMock()
	consumer.list_topics.return_value.topics = {'source-topic': MagicMock()}
	with patch(f'{MODULE}.AdminClient', return_value=admin), \
		 patch(f'{MODULE}.Consumer', return_value=consumer), patch(f'{MODULE}.RupertLogger'):
		client = RupertProsumerAdminClient(str(path))
		try:
			client.initialize()
			assert 'source-topic' in client.get_topics()
			client.reset()
			consumer.list_topics.side_effect = RuntimeError('listing failed')
			try:
				client.get_topics()
			except RuntimeError as error:
				assert 'listing failed' in str(error)
			else:
				raise AssertionError('Expected listing failure')
		finally:
			client.close()
	admin.create_topics.assert_called_once()
	admin.create_topics.return_value['source-topic'].result.assert_called_once()
	admin.delete_topics.assert_called_once_with(['source-topic'])
	admin.delete_topics.return_value['source-topic'].result.assert_called_once()
	assert consumer.close.call_count == 2


@then("unsafe producer acknowledgements are rejected before sending or consuming")
def producer_acks(context):
	assert _producer_config({})['acks'] == 'all'
	for value in ('all', '-1', -1):
		assert _producer_config({'acks': value})['acks'] == value
		assert _producer_config({'default.topic.config': {'request.required.acks': value}})
	for settings in ({'acks': 0}, {'request.required.acks': 1}, {'acks': -1.0},
					 {'default.topic.config': {'acks': '0'}},
					 {'acks': 'all', 'default.topic.config': {'request.required.acks': 1}}):
		client, _ = _prosumer(context)
		client.config['kafka']['connection'].update(settings)
		with patch(f'{MODULE}.Consumer') as consumer, patch(f'{MODULE}.RupertLogger'):
			try:
				client.listen('source')
			except RuntimeError as error:
				assert 'must be' in str(error)
			else:
				raise AssertionError('Expected acknowledgement rejection')
			consumer.assert_not_called()
		with patch(f'{MODULE}.AIOProducer') as producer, patch(f'{MODULE}.RupertLogger'):
			try:
				asyncio.run(client.send('source', b'payload'))
			except ValueError:
				pass
			else:
				raise AssertionError('Expected acknowledgement rejection')
			producer.assert_not_called()
		client.close()


@then("cancellation at post-delivery awaits is reported as confirmed delivery")
def producer_cancellation(context):
	for operation in ('poll', 'flush', 'close'):
		client, _ = _prosumer(context)
		producer = MagicMock()
		producer.produce = AsyncMock()
		producer.poll = AsyncMock()
		producer.flush = AsyncMock()
		producer.close = AsyncMock()

		async def run():
			future = asyncio.get_running_loop().create_future()
			future.set_result(None)
			producer.produce.return_value = future
			entered = asyncio.Event()
			release = asyncio.Event()
			async def block(*_args):
				entered.set()
				await release.wait()
			getattr(producer, operation).side_effect = block
			with patch(f'{MODULE}.AIOProducer', return_value=producer), patch(f'{MODULE}.RupertLogger'):
				task = asyncio.create_task(client.send('source', b'payload'))
				await asyncio.wait_for(entered.wait(), 2)
				task.cancel()
				if operation == 'close':
					await asyncio.sleep(0)
					assert not task.done()
					release.set()
				try:
					await task
				except ConfirmedDeliveryError as error:
					assert error.delivery_confirmed
					assert any(isinstance(item, asyncio.CancelledError) for item in error.errors)
				else:
					raise AssertionError(f'Expected confirmed cancellation at {operation}')
			producer.close.assert_awaited_once()
		asyncio.run(run())
		client.close()

	client, _ = _prosumer(context)
	producer = MagicMock()
	producer.produce = AsyncMock(side_effect=asyncio.CancelledError())
	producer.close = AsyncMock()
	with patch(f'{MODULE}.AIOProducer', return_value=producer), patch(f'{MODULE}.RupertLogger'):
		try:
			asyncio.run(client.send('source', b'payload'))
		except asyncio.CancelledError:
			pass
		else:
			raise AssertionError('Expected cancellation before confirmation')
		producer.close.assert_awaited_once()
	client.close()


@then("processing error logs honor the explicit sensitive-error opt-in")
def sensitive_error_logging(context):
	for opt_in in (False, True):
		client, _ = _prosumer(context)
		client.config['logging']['allow_sensitive_processing_errors'] = opt_in
		client.consecutive_errors['max'] = 1
		client.process_event = MagicMock(side_effect=ValueError('payload-secret-value'))
		consumer = MagicMock()
		consumer.poll.return_value = _message()
		consumer.commit.return_value = [MagicMock(error=None)]
		producer = MagicMock()
		producer.produce.side_effect = lambda _topic, **kwargs: kwargs['on_delivery'](None, None)
		producer.flush.return_value = 0
		logger = MagicMock()
		with patch(f'{MODULE}.Consumer', return_value=consumer), \
			 patch(f'{MODULE}.Producer', return_value=producer), \
			 patch(f'{MODULE}.RupertLogger', return_value=logger):
			try:
				client.listen('source')
			except RuntimeError as error:
				assert ('payload-secret-value' in str(error)) == opt_in
			else:
				raise AssertionError('Expected processing failure limit')
		logged = str(logger.mock_calls)
		assert ('payload-secret-value' in logged) == opt_in
		assert 'type=ValueError' in logged
		assert logger.warning.called == opt_in


@then("formatted failure tracebacks honor sensitive-error logging settings")
def processing_error_traceback(context):
	for failure in ('processing', 'dlq', 'commit'):
		for opt_in in (False, True):
			client, _ = _prosumer(context)
			client.config['logging']['allow_sensitive_processing_errors'] = opt_in
			client.consecutive_errors['max'] = 1
			client.process_event = MagicMock(side_effect=ValueError('payload-secret-value'))
			consumer = MagicMock()
			consumer.poll.return_value = _message()
			consumer.commit.return_value = [MagicMock(error=None)]
			producer = MagicMock()
			producer.produce.side_effect = lambda _topic, **kwargs: kwargs['on_delivery'](None, None)
			producer.flush.return_value = 0
			if failure == 'dlq':
				producer.produce.side_effect = BufferError('dlq unavailable')
			if failure == 'commit':
				consumer.commit.side_effect = RuntimeError('commit unavailable')
			formatted = ''
			with patch(f'{MODULE}.Consumer', return_value=consumer), \
				 patch(f'{MODULE}.Producer', return_value=producer), patch(f'{MODULE}.RupertLogger'):
				try:
					client.listen('source')
				except RuntimeError as error:
					formatted = ''.join(traceback.format_exception(error))
				else:
					raise AssertionError('Expected failure')
			assert ('payload-secret-value' in formatted) == (opt_in and failure == 'processing')
			assert 'Consecutive error count' in formatted


@then("unsafe topic arguments are rejected before creating loggers or Kafka clients")
def reject_unsafe_topics(context):
	for topic in ('../../outside', 'foo/bar', 'foo\\bar', '.', '..', '{time}', ''):
		client, _ = _prosumer(context)
		with patch(f'{MODULE}.Consumer') as consumer, \
			 patch(f'{MODULE}.AIOProducer') as producer, patch(f'{MODULE}.RupertLogger') as logger:
			for operation in (lambda: client.listen(topic),
							  lambda: asyncio.run(client.send(topic, b'payload'))):
				try:
					operation()
				except ValueError:
					pass
				else:
					raise AssertionError(f'Unsafe topic accepted: {topic!r}')
			consumer.assert_not_called()
			producer.assert_not_called()
			logger.assert_not_called()
		client.stop()
		with patch(f'{MODULE}.Consumer') as consumer, patch(f'{MODULE}.RupertLogger'):
			client.listen('valid.topic_key-1')
			consumer.return_value.poll.assert_not_called()
			consumer.return_value.subscribe.assert_called_once_with(['valid.topic_key-1'])


@then("the consumer subscription success log includes the server and topic")
def consumer_subscription_log(context):
	client, _ = _prosumer(context)
	client.logger = MagicMock()
	consumer = MagicMock()
	with patch(f'{MODULE}.Consumer', return_value=consumer):
		dlq = client._RupertProsumer__create_consumer('source')
	assert dlq == 'dead.letter.queue'
	consumer.subscribe.assert_called_once_with(['source-topic'])
	client.logger.success.assert_called_once_with(
		'Kafka consumer subscribed: bootstrap.servers=localhost:9092, topic=source-topic'
	)


@then("sequential listener runs work and overlapping runs are rejected")
def listener_restart(context):
	client, _ = _prosumer(context)
	consumer = MagicMock()
	consumer.poll.return_value = _message()
	consumer.commit.return_value = [MagicMock(error=None)]
	client.process_event = MagicMock(side_effect=lambda _: client.stop())
	with patch(f'{MODULE}.Consumer', return_value=consumer), patch(f'{MODULE}.RupertLogger'):
		client.listen('source')
		client.listen('source')
		assert consumer.commit.call_count == 2
		assert consumer.poll.call_count == 2
		started = threading.Event()
		release = threading.Event()
		def poll(_timeout):
			started.set()
			assert release.wait(5)
			return _message()
		consumer.poll.side_effect = poll
		thread = threading.Thread(target=client.listen, args=('source',))
		thread.start()
		try:
			assert started.wait(5)
			try:
				client.listen('source')
			except RuntimeError as error:
				assert 'already listening' in str(error)
			else:
				raise AssertionError('Expected concurrent listener rejection')
		finally:
			release.set()
			thread.join(5)
		assert not thread.is_alive()


@then("the drainer handles assignment delays timeouts and Kafka errors")
def drainer_assignments(context):
	_, path = _prosumer(context)
	drainer = drain_kafka_topic.RupertTopicDrainer(str(path))
	consumer = _drain_consumer()
	partition = TopicPartition('source-topic', 0)
	consumer.assignment.side_effect = [[], [], [partition], [partition], [partition]]
	consumer.poll.side_effect = [None, None, None, _message(), None]
	consumer.commit.return_value = [MagicMock(error=None)]
	with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer):
		assert drainer.drain_topic('source', idle_polls=1) == 1
	assert consumer.poll.call_count == 5
	consumer.close.assert_called_once()

	consumer = _drain_consumer()
	consumer.assignment.return_value = []
	consumer.poll.return_value = None
	with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer), \
		 patch.object(drain_kafka_topic.time, 'monotonic', side_effect=[0, 0, 0, 2]):
		try:
			drainer.drain_topic('source', assignment_timeout=1.0)
		except RuntimeError as error:
			assert 'Timed out' in str(error)
		else:
			raise AssertionError('Expected assignment timeout')
	consumer.close.assert_called_once()

	for fatal, limit in ((True, 5), (False, 3)):
		consumer = _drain_consumer()
		error = MagicMock()
		error.fatal.return_value = fatal
		message = MagicMock()
		message.error.return_value = error
		consumer.poll.return_value = message
		with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer), \
			 redirect_stderr(io.StringIO()):
			try:
				drainer.drain_topic('source', max_errors=limit)
			except RuntimeError:
				pass
			else:
				raise AssertionError('Expected Kafka error')
		assert consumer.poll.call_count == (1 if fatal else limit)
		consumer.close.assert_called_once()


@then("the drainer rejects partial assignments and partition revocation")
def drainer_exclusive(context):
	_, path = _prosumer(context)
	drainer = drain_kafka_topic.RupertTopicDrainer(str(path))
	consumer = _drain_consumer((0, 1))
	consumer.assignment.return_value = [TopicPartition('source-topic', 0)]
	consumer.poll.return_value = _message()
	with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer):
		try:
			drainer.drain_topic('source', idle_polls=1)
		except RuntimeError as error:
			assert 'every partition' in str(error)
		else:
			raise AssertionError('Expected partial assignment failure')
	consumer.commit.assert_not_called()
	consumer.close.assert_called_once()

	subscribe_options = consumer.subscribe.call_args.kwargs
	assert 'on_assign' not in subscribe_options

	for callback_name in ('on_revoke', 'on_lost'):
		consumer = _drain_consumer((0, 1))
		calls = []
		def poll(_timeout):
			calls.append(1)
			if len(calls) == 2:
				consumer.subscribe.call_args.kwargs[callback_name](consumer, consumer.assignment())
			return _message() if len(calls) == 1 else None
		consumer.poll.side_effect = poll
		with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer):
			try:
				drainer.drain_topic('source', idle_polls=1)
			except RuntimeError as error:
				assert 'ownership changed' in str(error)
			else:
				raise AssertionError('Expected ownership change failure')
		consumer.commit.assert_not_called()
		consumer.close.assert_called_once()

	consumer = _drain_consumer((0, 1))
	consumer.assignment.side_effect = [
		[TopicPartition('source-topic', 0), TopicPartition('source-topic', 1)],
		[TopicPartition('source-topic', 0), TopicPartition('source-topic', 2)],
	]
	consumer.poll.side_effect = [_message(), None]
	with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer):
		try:
			drainer.drain_topic('source', idle_polls=1)
		except RuntimeError as error:
			assert 'ownership changed' in str(error)
		else:
			raise AssertionError('Expected changed partition failure')
	consumer.commit.assert_not_called()

	consumer = _drain_consumer()
	expanded = MagicMock()
	expanded.error = None
	expanded.partitions = {0: MagicMock(), 1: MagicMock()}
	consumer.list_topics.side_effect = [
		consumer.list_topics.return_value, MagicMock(topics={'source-topic': expanded})
	]
	consumer.poll.side_effect = [_message(), None]
	with patch.object(drain_kafka_topic, 'Consumer', return_value=consumer):
		try:
			drainer.drain_topic('source', idle_polls=1)
		except RuntimeError as error:
			assert 'partitions changed' in str(error)
		else:
			raise AssertionError('Expected topic expansion failure')
	consumer.commit.assert_not_called()


@then("the broker receives the production dead-letter record and source offset")
def broker_production_api(context):
	client, path = _prosumer(context)
	suffix = uuid.uuid4().hex
	settings = _config(str(path.parent))
	settings['logging']['level'] = 'INFO'
	settings['kafka']['connection'] = {
		'bootstrap.servers': os.environ['kafka_boostrap_servers'],
		'message.timeout.ms': 15000,
	}
	settings['kafka']['consumer'].update({
		'group.id': f'rupert-production-{suffix}',
		'auto.offset.reset': 'earliest',
	})
	settings['kafka']['topics'] = {
		'source': f'rupert.production.source.{suffix}',
		'dlq': f'rupert.production.dlq.{suffix}',
	}
	settings['kafka']['dead_letter_topic'] = 'dlq'
	path.write_text(json.dumps(settings), encoding='utf-8')
	client = RupertProsumer(str(path))
	admin = RupertProsumerAdminClient(str(path))
	source = settings['kafka']['topics']['source']
	dlq = settings['kafka']['topics']['dlq']
	probe = None
	listener = None
	errors = []
	try:
		admin.initialize()
		assert source in admin.get_topics()
		asyncio.run(asyncio.wait_for(client.send('source', b'bad-payload'), timeout=30))
		def process(_message):
			client.stop()
			raise ValueError('bad event')
		def listen():
			try:
				client.listen('source')
			except Exception as error:  # pylint: disable=broad-exception-caught
				errors.append(error)
		client.process_event = process
		listener = threading.Thread(target=listen, daemon=True)
		listener.start()
		listener.join(45)
		assert not listener.is_alive(), 'Production listener timed out'
		assert not errors, errors
		probe = Consumer({
			'bootstrap.servers': settings['kafka']['connection']['bootstrap.servers'],
			'group.id': settings['kafka']['consumer']['group.id'],
			'enable.auto.commit': False,
		})
		offsets = probe.committed([TopicPartition(source, 0)], timeout=10)
		assert offsets[0].error is None and offsets[0].offset == 1
		probe.close()
		probe = Consumer({
			'bootstrap.servers': settings['kafka']['connection']['bootstrap.servers'],
			'group.id': f'rupert-dlq-probe-{suffix}',
			'auto.offset.reset': 'earliest',
			'enable.auto.commit': False,
		})
		probe.subscribe([dlq])
		deadline = time.monotonic() + 30
		record = None
		while time.monotonic() < deadline and record is None:
			record = probe.poll(1)
			if record is not None and record.error():
				raise RuntimeError(str(record.error()))
		assert record is not None
		assert record.value() == b'bad-payload'
		assert ('rupert.source.topic', source.encode()) in record.headers()
		assert ('rupert.source.offset', b'0') in record.headers()
	finally:
		if listener is not None and listener.is_alive():
			client.stop()
			listener.join(15)
		if probe is not None:
			probe.close()
		client.close()
		try:
			admin.reset()
		finally:
			admin.close()
