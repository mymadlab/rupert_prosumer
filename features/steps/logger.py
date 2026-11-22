# pylint: disable=missing-module-docstring,missing-function-docstring,not-callable,too-many-lines
"""
Loguru test cases
"""

import os
import datetime
import inspect
import subprocess
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from behave import given, then, when
from loguru import logger
from loguru._file_sink import FileSink
from rupert_prosumer.rupert_logger import RupertLogger  # pylint: disable=no-name-in-module
from rupert_prosumer import (
	AdminInitializationCleanupError, RupertProsumer, RupertProsumerAdminClient
)

class _CloseFailsAfterClosing:
	def __init__(self, stream):
		self.stream = stream

	def __getattr__(self, name):
		return getattr(self.stream, name)

	def close(self):
		self.stream.close()
		raise OSError('simulated partial close failure')


def _new_log_file() -> str:
	with tempfile.NamedTemporaryFile(mode='w',
																	suffix='.log',
																	delete=False,
																	encoding='utf-8') as temp_file:
		return temp_file.name


def _read_log_file(file_path: str) -> str:
	return Path(file_path).read_text(encoding='utf-8')


def _build_logger_config(file_path: str,
												level: str = 'DEBUG',
												rotation=None,
												retention=None) -> dict:
	return {
		'log_file': file_path,
		'rotation': rotation,
		'retention': retention,
		'level': level,
	}


_LOGURU_LEVELS = [
	'TRACE',
	'DEBUG',
	'INFO',
	'SUCCESS',
	'WARNING',
	'ERROR',
	'CRITICAL',
]


def _level_below(level: str) -> str:
	normalized_level = level.upper()
	assert normalized_level in _LOGURU_LEVELS, f'Unsupported loguru level: {level}'
	level_position = _LOGURU_LEVELS.index(normalized_level)
	assert level_position > 0, 'TRACE has no lower built-in level.'
	return _LOGURU_LEVELS[level_position - 1]


@given("a temporary writable log file path")
def step_given_temporary_writable_log_file_path(context):
	context.log_file_path = _new_log_file()


@given("Loguru is configured to write log messages to a file")
def step_given_loguru_configured_to_write_to_file(context):
	context.log_file_path = _new_log_file()
	context.add_cleanup(Path(context.log_file_path).unlink)
	context.logger_config = _build_logger_config(context.log_file_path)


@when("we configure loguru to write to the file")
def step_when_we_configure_loguru_to_write_to_file(context):
	context.rupert_logger = RupertLogger(context.logger_config)
	context.add_cleanup(context.rupert_logger.close)


@then("messages should be written to the file when emitted")
def step_then_messages_should_be_written_when_emitted(context):
	message = 'messages should be written check'
	context.rupert_logger.info(message)
	assert message in _read_log_file(context.log_file_path)


@when('logs are created and rotated in a subprocess with umask "{mask}"')
def step_when_logs_created_with_umask(context, mask):
	repo = Path(__file__).resolve().parents[2]
	script = """
import os, pathlib, stat, sys
from rupert_prosumer import RupertLogger
root, mask = pathlib.Path(sys.argv[1]), int(sys.argv[2], 8)
os.umask(mask)
target = root / 'mode.log'
instance = RupertLogger({'log_file': str(target), 'level': 'INFO',
                         'rotation': 200, 'retention': None})
try:
    initial = stat.S_IMODE(target.stat().st_mode)
    instance.info('before rotation')
    instance.info('after rotation ' + 'x' * 300)
    rotated, = (path for path in root.glob('mode*.log') if path != target)
    assert 'before rotation' in rotated.read_text(encoding='utf-8')
    assert 'after rotation' in target.read_text(encoding='utf-8')
    print(f'{initial:o} {stat.S_IMODE(rotated.stat().st_mode):o} '
          f'{stat.S_IMODE(target.stat().st_mode):o}')
finally:
    instance.close()
"""
	context.mode_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, mask],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then('the initial, rotated and replacement files have mode "{mode}"')
def step_then_log_modes_match_umask(context, mode):
	assert context.mode_result.returncode == 0, context.mode_result.stderr
	assert context.mode_result.stdout.strip() == f'{mode} {mode} {mode}', context.mode_result.stdout


@when('an attempt to assign "{value}" to the sink ID precedes "{operation}" '
		'in a bounded subprocess')
def step_when_mutate_sink_id(context, value, operation):
	repo = Path(__file__).resolve().parents[2]
	script = """
import pathlib, sys
from loguru import logger
from rupert_prosumer import RupertLogger
root, value, operation = pathlib.Path(sys.argv[1]), *sys.argv[2:]
def config(name):
    return {'log_file': str(root / name), 'level': 'INFO',
            'rotation': None, 'retention': None}
first_config, second_config = config('first.log'), config('second.log')
first, second = RupertLogger(first_config), RupertLogger(second_config)
original_id, other_id = first.logger_id, second.logger_id
first_token = first._RupertLogger__logger_token
try:
    try:
        first.logger_id = None if value == 'none' else other_id
    except AttributeError:
        pass
    else:
        raise AssertionError('sink ID was writable')
    assert first.logger_id == original_id
    if operation == 'close':
        first.close()
        assert first.logger_id is None
    else:
        first.reinit(config('replacement.log'))
        assert first.logger_id not in (None, original_id, other_id)
        first.info('replacement record')
        assert 'replacement record' in (root / 'replacement.log').read_text()
    second.info('second record')
    assert 'second record' in (root / 'second.log').read_text()
    new_owner = RupertLogger(first_config)
    try:
        new_owner.info('new owner record')
        assert 'new owner record' in (root / 'first.log').read_text()
        before = (root / 'first.log').read_text()
        second.info('another second record')
        if operation == 'reinit':
            first.info('another replacement record')
        logger.bind(_rupert_logger_token=first_token).info('stale handler probe')
        assert (root / 'first.log').read_text() == before
    finally:
        new_owner.close()
finally:
    first.close()
    second.close()
"""
	context.sink_id_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, value, operation],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("the sink ID remains protected and both destinations are handled correctly")
def step_then_sink_id_protected(context):
	assert context.sink_id_result.returncode == 0, context.sink_id_result.stderr


@when('a shared sink attempts "{operation}" on a concurrently logging instance '
		'in a bounded subprocess')
def step_when_shared_sink_reenters(context, operation):
	repo = Path(__file__).resolve().parents[2]
	script = """
import pathlib, sys, threading
from loguru import logger
from rupert_prosumer import RupertLogger
root, operation = pathlib.Path(sys.argv[1]), sys.argv[2]
def config(name):
    return {'log_file': str(root / name), 'level': 'INFO',
            'rotation': None, 'retention': None}
first, second = RupertLogger(config('first.log')), RupertLogger(config('second.log'))
callback_started, second_locked, second_logging = (threading.Event() for _ in range(3))
errors, rejections = [], []
def callback(message):
    if message.record['message'] != 'first record':
        return
    callback_started.set()
    assert second_locked.wait(2) and second_logging.wait(2)
    try:
        if operation == 'close':
            second.close()
        elif operation == 'reinit':
            second.reinit(config('replacement.log'))
        elif operation == 'log':
            second.info('recursive record')
        elif operation == 'config':
            _ = second.config
        else:
            RupertLogger(config('third.log'))
    except RuntimeError as error:
        rejections.append(str(error))
    else:
        raise AssertionError('callback re-entry was not rejected')
def run_first():
    try:
        first.info('first record')
    except Exception as error:
        errors.append(error)
def run_second():
    try:
        with second._RupertLogger__lock:
            second_locked.set()
            assert callback_started.wait(2)
            second_logging.set()
            second.info('second record')
    except Exception as error:
        errors.append(error)
sink_id = logger.add(callback, catch=False)
threads = [threading.Thread(target=run_first), threading.Thread(target=run_second)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
assert not errors, errors
assert len(rejections) == 1 and 'callback' in rejections[0].lower(), rejections
assert 'first record' in (root / 'first.log').read_text()
assert 'second record' in (root / 'second.log').read_text()
logger.remove(sink_id)
def failing_sink(_message):
    raise OSError('shared sink failure')
failing_id = logger.add(failing_sink, catch=False)
try:
    try:
        first.info('failing record')
    except RuntimeError as error:
        assert isinstance(error.__cause__, OSError)
    else:
        raise AssertionError('shared sink failure was not reported')
finally:
    logger.remove(failing_id)
first.info('after shared sink failure')
assert first.config == config('first.log')
first.close()
second.close()
"""
	context.shared_reentry_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, operation],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("callback re-entry is rejected and both logging threads finish")
def step_then_shared_sink_reentry_rejected(context):
	assert context.shared_reentry_result.returncode == 0, context.shared_reentry_result.stderr


@when("we try to reconfigure it with an invalid log level")
def step_when_reconfigure_with_invalid_level(context):
	context.original_sink_id = context.rupert_logger.logger_id
	try:
		context.rupert_logger.reinit(dict(context.logger_config, level='INVALID_LEVEL'))
	except RuntimeError as error:
		assert 'INVALID_LEVEL' in str(error)
	else:
		raise AssertionError('Expected the invalid log level to be rejected.')


@then("the previous settings and file sink should still be active")
def step_then_previous_settings_and_sink_are_active(context):
	assert context.rupert_logger.config == context.logger_config
	assert context.rupert_logger.logger_id == context.original_sink_id
	message = 'message after rejected reconfiguration'
	context.rupert_logger.info(message)
	assert message in _read_log_file(context.log_file_path)


@given("a logger with a temporary log directory")
def step_given_logger_with_temporary_directory(context):
	context.log_dir = tempfile.mkdtemp(prefix='rupert-logger-lifecycle-')
	context.add_cleanup(shutil.rmtree, context.log_dir)
	context.log_file_path = str(Path(context.log_dir) / 'test.log')
	context.logger_config = _build_logger_config(context.log_file_path, level='INFO')
	context.rupert_logger = RupertLogger(context.logger_config)
	context.add_cleanup(context.rupert_logger.close)


@when("the file sink fails while writing a message")
def step_when_file_sink_fails(context):
	with patch('loguru._file_sink.FileSink.write', side_effect=OSError('simulated disk failure')):
		try:
			context.rupert_logger.info('not written')
		except RuntimeError as error:
			context.write_error = error
		else:
			raise AssertionError('Expected the file write to fail.')


@then("the logging call should report the write error")
def step_then_write_error_is_reported(context):
	assert 'simulated disk failure' in str(context.write_error)
	assert isinstance(context.write_error.__cause__, OSError)


@when('retention fails during rotation and remains unavailable for a subsequent "{operation}"')
def step_when_rotation_retention_fails(context, operation):
	context.rupert_logger.reinit(dict(context.logger_config, rotation=300, retention='1 hour'))
	context.rupert_logger.info('before rotation')
	context.expired_log = Path(context.log_dir) / 'test.expired.log'
	context.expired_log.write_text('expired', encoding='utf-8')
	expired_time = time.time() - 7200
	os.utime(context.expired_log, (expired_time, expired_time))
	remove = os.remove

	def fail_expired(path, *args, **kwargs):
		if Path(path).resolve() == context.expired_log.resolve():
			raise OSError('simulated rotation retention failure')
		return remove(path, *args, **kwargs)

	def perform():
		if operation == 'log':
			context.rupert_logger.info('after retention recovery')
		elif operation == 'close':
			context.rupert_logger.close()
		else:
			context.rupert_logger.reinit(dict(context.logger_config,
												log_file=str(Path(context.log_dir) / 'new.log')))

	with patch('os.remove', side_effect=fail_expired):
		for action in (lambda: context.rupert_logger.info('x' * 400), perform):
			try:
				action()
			except RuntimeError as error:
				assert 'simulated rotation retention failure' in str(error)
			else:
				raise AssertionError('Expected retention failure to be reported.')
	assert context.expired_log.exists()
	context.retry_rotation_operation = perform


@when("an oversized record is retried after an interrupted size rotation")
def step_when_retry_oversized_record(context):
	context.rupert_logger.reinit(dict(context.logger_config, rotation=300, retention=1))
	context.rupert_logger.info('prior archive content')
	context.oversized_record = 'oversized retry ' + 'x' * 400
	with patch('os.rename', side_effect=OSError('rotation rename failed')):
		try:
			context.rupert_logger.info(context.oversized_record)
		except RuntimeError as error:
			assert 'rotation rename failed' in str(error)
		else:
			raise AssertionError('Expected interrupted rotation to fail.')
	context.rupert_logger.info(context.oversized_record)


@then("the prior archive and retried record are both retained")
def step_then_oversized_retry_is_retained(context):
	archives = list(Path(context.log_dir).glob('test.*.log'))
	assert len(archives) == 1, archives
	assert 'prior archive content' in archives[0].read_text(encoding='utf-8')
	assert context.oversized_record in _read_log_file(context.log_file_path)


@when('a global caller-specific redaction patcher runs with "{activation}" caller activation')
def step_when_global_redaction_runs(context, activation):
	repo = Path(__file__).resolve().parents[2]
	script = """
import inspect, pathlib, sys
from loguru import logger
from rupert_prosumer import RupertLogger
root, activation = pathlib.Path(sys.argv[1]), sys.argv[2]
logger.remove()
seen, records = [], []
def redact(record):
    seen.append((record['name'], record['function'], record['line'], record['file'].path))
    if record['name'] == __name__:
        record['message'] = record['message'].replace('private-data', '[redacted]')
logger.configure(patcher=redact)
shared = logger.add(lambda message: records.append(message.record), format='{message}')
config = {'log_file': str(root / 'redaction.log'), 'level': 'INFO',
          'rotation': None, 'retention': None}
instance = RupertLogger(config)
def application_function():
    line = inspect.currentframe().f_lineno + 1
    instance.info('private-data')
    return line
try:
    if activation == 'disabled':
        logger.disable(__name__)
    line = application_function()
    assert seen == [(__name__, 'application_function', line, '<string>')], seen
    assert records[0]['message'] == '[redacted]'
    assert records[0]['name'] == __name__
    file_text = (root / 'redaction.log').read_text()
    assert '[redacted]' in file_text and 'private-data' not in file_text, file_text
    def replacement(record):
        if record['name'] == __name__:
            record['message'] = record['message'].replace('private-data', '[replacement]')
    logger.configure(patcher=replacement)
    instance.reinit(dict(config, log_file=str(root / 'replacement.log')))
    application_function()
    assert records[-1]['message'] == '[replacement]'
    file_text = (root / 'replacement.log').read_text()
    assert '[replacement]' in file_text and 'private-data' not in file_text
    def failing(_record):
        raise ValueError('redaction failed')
    logger.configure(patcher=failing)
    try:
        application_function()
    except RuntimeError as error:
        assert isinstance(error.__cause__, ValueError) and 'redaction failed' in str(error)
    else:
        raise AssertionError('Expected redaction failure')
    assert len(records) == 2 and 'private-data' not in (root / 'replacement.log').read_text()
finally:
    logger.enable(__name__)
    logger.configure(patcher=None)
    instance.close()
    logger.remove(shared)
"""
	context.redaction_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, activation],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("both sinks receive only redacted records with caller metadata")
def step_then_global_redaction_succeeds(context):
	assert context.redaction_result.returncode == 0, context.redaction_result.stderr


@then('retrying "{operation}" runs retention without another rotation')
def step_then_failed_rotation_retention_retried(context, operation):
	if operation == 'reinit':
		context.rupert_logger.close()
	context.retry_rotation_operation()
	assert not context.expired_log.exists()
	if operation == 'log':
		assert 'after retention recovery' in _read_log_file(context.log_file_path)
		assert len(list(Path(context.log_dir).glob('test.*.log'))) == 1
	elif operation == 'close':
		assert context.rupert_logger.logger_id is None
	else:
		assert context.rupert_logger.config['log_file'] == str(Path(context.log_dir) / 'new.log')


@when('timed rotation fails at "{phase}" before "{operation}"')
def step_when_timed_rotation_fails(context, phase, operation):
	context.rupert_logger.reinit(dict(context.logger_config, rotation='1 hour', retention='1 hour'))
	context.rupert_logger.info('before interrupted rotation')
	context.expired_log = Path(context.log_dir) / 'test.expired.log'
	context.expired_log.write_text('expired', encoding='utf-8')
	expired_time = time.time() - 7200
	os.utime(context.expired_log, (expired_time, expired_time))
	sink = context.rupert_logger._RupertLogger__sink.file_sink  # pylint: disable=protected-access
	sink._rotation_function._limit = (  # pylint: disable=protected-access
		datetime.datetime.now() - datetime.timedelta(seconds=1)
	)
	targets = {
		'close': (sink, '_close_file'),
		'path': (sink, '_create_path'),
		'directory': (sink, '_create_dirs'),
		'rename': (os, 'rename'),
		'retention': (sink, '_retention_function'),
		'open': (sink, '_create_file'),
	}
	if phase == 'timestamp':
		target = patch('loguru._file_sink.set_ctime', side_effect=OSError('rotation phase failed'))
	elif phase == 'glob':
		target = patch('rupert_prosumer._loguru_compat.glob.glob',
						side_effect=OSError('rotation phase failed'))
	elif phase == 'partial':
		stream = sink._file  # pylint: disable=protected-access
		target = patch.object(sink, '_file', _CloseFailsAfterClosing(stream))
	else:
		target = patch.object(*targets[phase], side_effect=OSError('rotation phase failed'))
	with target:
		try:
			context.rupert_logger.info('interrupted record')
		except RuntimeError as error:
			expected = 'partial close failure' if phase == 'partial' else 'rotation phase failed'
			assert expected in str(error)
		else:
			raise AssertionError('Expected interrupted rotation to fail.')
	assert context.expired_log.exists() == (phase not in ('open', 'timestamp'))
	context.rotation_operation = operation


@then('the interrupted rotation is completed before "{operation}" succeeds')
def step_then_interrupted_rotation_completed(context, operation):
	if operation == 'log':
		context.rupert_logger.info('after interrupted rotation')
	elif operation == 'close':
		context.rupert_logger.close()
	else:
		context.rupert_logger.reinit(dict(context.logger_config,
											log_file=str(Path(context.log_dir) / 'new.log')))
	assert not context.expired_log.exists()
	rotated = list(Path(context.log_dir).glob('test.*.log'))
	assert len(rotated) == 1, rotated
	assert 'before interrupted rotation' in rotated[0].read_text(encoding='utf-8')
	if operation == 'log':
		assert 'after interrupted rotation' in _read_log_file(context.log_file_path)


@when('a caller module is "{activation}" with "{optimization}" Python '
		'before and after logger reconfiguration')
def step_when_caller_activation_is_configured(context, activation, optimization):
	repo = Path(__file__).resolve().parents[2]
	script = """
import inspect, pathlib, sys
from loguru import logger
from rupert_prosumer import RupertLogger
root, activation = pathlib.Path(sys.argv[1]), sys.argv[2]
logger.remove()
records = []
shared = logger.add(lambda message: records.append(message.record), format='{message}',
                    filter=lambda record: record['name'] == __name__)
config = {'log_file': str(root / 'first.log'), 'level': 'INFO',
          'rotation': None, 'retention': None}
instance = RupertLogger(config)
def application_function(message):
    line = inspect.currentframe().f_lineno + 1
    instance.info(message)
    return line
try:
    if activation == 'disabled':
        logger.disable(__name__)
    for path in ('first.log', 'second.log'):
        if path == 'second.log':
            instance.reinit(dict(config, log_file=str(root / path)))
        line = application_function(path)
        record = records[-1]
        if (record['name'], record['function'], record['line']) != (
            __name__, 'application_function', line
        ):
            raise AssertionError(record)
        if path not in (root / path).read_text():
            raise AssertionError('missing file record: ' + path)
    if len(records) != 2:
        raise AssertionError('unexpected shared sink records')
finally:
    logger.enable(__name__)
    instance.close()
    logger.remove(shared)
"""
	command = [sys.executable]
	if optimization == 'optimized':
		command.append('-O')
	else:
		assert optimization == 'normal'
	context.activation_result = subprocess.run(
		[*command, '-c', script, context.log_dir, activation],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("Rupert logs reach both the file and shared sink with caller metadata")
def step_then_caller_activation_does_not_suppress(context):
	assert context.activation_result.returncode == 0, context.activation_result.stderr


@when('an application function emits a "{level}" record')
def step_when_caller_emits_record(context, level):
	context.rupert_logger.reinit(dict(context.logger_config, level='TRACE'))
	records = []
	sink_id = logger.add(lambda message: records.append(message.record), level='TRACE')
	try:
		def application_function():
			line = inspect.currentframe().f_lineno + 1
			getattr(context.rupert_logger, level)('caller attribution')
			return line

		context.caller_line = application_function()
	finally:
		logger.remove(sink_id)
	assert len(records) == 1
	context.caller_record = records[0]


@then("the file and shared sink identify the application function and call line")
def step_then_caller_is_identified(context):
	record = context.caller_record
	assert Path(record['file'].path).resolve() == Path(__file__).resolve()
	assert record['function'] == 'application_function'
	assert record['line'] == context.caller_line
	file_content = _read_log_file(context.log_file_path)
	assert f"application_function:{context.caller_line}" in file_content


@when('caller attribution is checked with optimization "{optimization}" in a subprocess')
def step_when_caller_attribution_in_subprocess(context, optimization):
	repo = Path(__file__).resolve().parents[2]
	script = """
import inspect, pathlib, sys
from loguru import logger
from rupert_prosumer import RupertLogger
logger.remove()
instance = RupertLogger({'log_file': str(pathlib.Path(sys.argv[1]) / 'caller.log'),
                         'level': 'TRACE', 'rotation': None, 'retention': None})
records = []
sink = logger.add(lambda message: records.append(message.record), level='TRACE')
def application_function(level):
    line = inspect.currentframe().f_lineno + 1
    getattr(instance, level)('caller attribution')
    return line
try:
    for level in ('trace', 'debug', 'info', 'success', 'warning', 'error', 'critical'):
        expected = application_function(level)
        record = records[-1]
        if record['function'] != 'application_function' or record['line'] != expected:
            raise AssertionError((level, expected, record['function'], record['line']))
        if record['file'].path != '<string>':
            raise AssertionError(record['file'].path)
finally:
    logger.remove(sink)
    instance.close()
"""
	command = [sys.executable]
	if optimization == 'optimized':
		command.append('-O')
	else:
		assert optimization == 'normal'
	context.caller_process = subprocess.run(
		[*command, '-c', script, context.log_dir],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("all log levels identify their application caller")
def step_then_caller_attribution_subprocess_succeeds(context):
	assert context.caller_process.returncode == 0, context.caller_process.stderr


@when('"{failure}" fails while stdout is unavailable')
def step_when_failure_with_broken_stdout(context, failure):
	class BrokenStdout:
		"""Simulate an unavailable standard output stream."""

		def write(self, _text):
			raise OSError('stdout is unavailable')

		def flush(self):
			raise OSError('stdout is unavailable')

	def perform():
		if failure == 'write':
			with patch.object(FileSink, 'write', side_effect=OSError('simulated write failure')):
				context.rupert_logger.info('not written')
		elif failure == 'settings':
			context.rupert_logger.reinit(dict(context.logger_config, level='INVALID_LEVEL'))
		elif failure == 'destination':
			context.rupert_logger.reinit(dict(context.logger_config, log_file=context.log_dir))
		elif failure == 'path':
			context.rupert_logger.reinit(dict(context.logger_config, log_file='{bad}'))
		else:
			assert failure == 'sink setup'
			with patch('rupert_prosumer.rupert_logger._OwnedFileSink.configure',
						side_effect=OSError('simulated setup failure')):
				RupertLogger(dict(context.logger_config,
									log_file=str(Path(context.log_dir) / 'candidate.log')))

	with patch('sys.stdout', BrokenStdout()):
		try:
			perform()
		except Exception as error:  # pylint: disable=broad-exception-caught
			context.broken_stdout_error = error
		else:
			raise AssertionError('Expected operation to fail.')


@then('the original "{failure}" error is reported with its cause')
def step_then_broken_stdout_preserves_error(context, failure):
	error = context.broken_stdout_error
	assert isinstance(error, RuntimeError), repr(error)
	expected = {
		'write': (OSError, 'simulated write failure'),
		'settings': (ValueError, 'INVALID_LEVEL'),
		'destination': (OSError, 'not a regular file'),
		'path': (KeyError, 'bad'),
		'sink setup': (OSError, 'simulated setup failure'),
	}
	cause_type, text = expected[failure]
	assert isinstance(error.__cause__, cause_type), repr(error.__cause__)
	assert text in str(error)


@then("the original logger remains usable")
def step_then_original_logger_remains_usable(context):
	context.rupert_logger.info('logger still active')
	assert 'logger still active' in _read_log_file(context.log_file_path)


@when('a callable "{policy}" policy attempts "{operation}" during "{setup}" '
		'in a bounded subprocess')
def step_when_callable_policy_is_configured(context, policy, operation, setup):
	repo = Path(__file__).resolve().parents[2]
	script = """
import pathlib, sys
from rupert_prosumer import RupertLogger
root, policy, operation, setup = pathlib.Path(sys.argv[1]), *sys.argv[2:]
config = {'log_file': str(root / 'active.log'), 'level': 'INFO',
          'rotation': None, 'retention': None}
instance = RupertLogger(config)
called = []
def callback(*args):
    called.append(True)
    if operation == 'close':
        instance.close()
    else:
        instance.reinit(config)
    return False
candidate = dict(config, log_file=str(root / 'candidate.log'), **{policy: callback})
try:
    try:
        if setup == 'construction':
            unexpected = RupertLogger(candidate)
        else:
            instance.reinit(candidate)
    except RuntimeError as error:
        assert isinstance(error.__cause__, TypeError), repr(error)
        assert policy in str(error) and 'callable' in str(error).lower()
    else:
        if setup == 'construction':
            unexpected.close()
        else:
            instance.info('trigger rotation')
            instance.close()
        raise AssertionError('Callable policy was accepted')
    assert not called
    assert not pathlib.Path(candidate['log_file']).exists()
    instance.info('active after rejection')
    assert 'active after rejection' in pathlib.Path(config['log_file']).read_text()
finally:
    instance.close()
"""
	context.callback_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, policy, operation, setup],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("the policy is rejected without running the callback or disrupting the active logger")
def step_then_callable_policy_is_rejected(context):
	assert context.callback_result.returncode == 0, context.callback_result.stderr


@given("a logger with a temporary log directory and a shared sink")
def step_given_logger_with_shared_sink(context):
	step_given_logger_with_temporary_directory(context)
	context.shared_messages = []
	sink_id = logger.add(context.shared_messages.append, level='TRACE', format='{message}')
	context.add_cleanup(logger.remove, sink_id)


@when("messages are logged before and after changing the minimum level")
def step_when_messages_logged_at_different_thresholds(context):
	context.rupert_logger.debug('hidden debug')
	context.rupert_logger.info('visible info')
	context.rupert_logger.reinit(dict(context.logger_config, level='ERROR'))
	context.rupert_logger.warning('hidden warning')
	context.rupert_logger.error('visible error')


@then("the shared sink receives only messages allowed by each configured level")
def step_then_shared_sink_respects_thresholds(context):
	assert [str(message).strip() for message in context.shared_messages] == [
		'visible info', 'visible error'
	]


@when("the original and exposed logger configurations are modified")
def step_when_logger_configuration_snapshots_are_modified(context):
	context.logger_config['level'] = 'DEBUG'
	snapshot = context.rupert_logger.config
	snapshot['level'] = 'DEBUG'
	context.rupert_logger.debug('hidden original and snapshot debug')
	context.rupert_logger.info('visible original info')
	assert context.rupert_logger.config['level'] == 'INFO'
	try:
		context.rupert_logger.config = dict(context.logger_config)
	except AttributeError:
		pass
	else:
		raise AssertionError('Expected config assignment to be rejected.')
	new_config = dict(context.rupert_logger.config, level='WARNING')
	context.rupert_logger.reinit(new_config)
	new_config['level'] = 'DEBUG'
	context.rupert_logger.config['level'] = 'DEBUG'
	context.rupert_logger.info('hidden after reconfiguration')
	context.rupert_logger.warning('visible after reconfiguration')
	assert context.rupert_logger.config['level'] == 'WARNING'
	try:
		context.rupert_logger.reinit(dict(new_config, level='INVALID_LEVEL'))
	except RuntimeError:
		pass
	else:
		raise AssertionError('Expected invalid reconfiguration to fail.')
	context.rupert_logger.info('hidden after failed reconfiguration')
	context.rupert_logger.warning('visible after failed reconfiguration')


@then("the shared sink uses only levels set by successful reconfiguration")
def step_then_shared_sink_respects_immutable_configuration(context):
	assert [str(message).strip() for message in context.shared_messages] == [
		'visible original info', 'visible after reconfiguration',
		'visible after failed reconfiguration'
	]
	contents = _read_log_file(context.log_file_path)
	assert 'hidden' not in contents
	for message in ('visible original info', 'visible after reconfiguration',
					'visible after failed reconfiguration'):
		assert message in contents


@given("a logger with an expired log file and retention enabled")
def step_given_logger_with_expired_file(context):
	step_given_logger_with_temporary_directory(context)
	context.logger_config['retention'] = '1 hour'
	context.rupert_logger.reinit(context.logger_config)
	context.rupert_logger.info('old message')
	expired = time.time() - 7200
	os.utime(context.log_file_path, (expired, expired))


@when("the logger is reconfigured with the same file and writes a message")
def step_when_reconfigured_same_file(context):
	context.rupert_logger.reinit(context.logger_config)
	context.rupert_logger.info('message after reinit')


@then("the message is visible at the configured path")
def step_then_reconfigured_message_is_visible(context):
	assert 'message after reinit' in _read_log_file(context.log_file_path)


@when('the logger is reconfigured with relative destination "{destination}" '
		'and the working directory changes')
def step_when_reconfigure_relative_path(context, destination):
	original_cwd = os.getcwd()
	context.original_directory = Path(context.log_dir) / 'original-{braces}'
	context.other_directory = Path(context.log_dir) / 'other'
	context.original_directory.mkdir()
	context.other_directory.mkdir()
	try:
		os.chdir(context.original_directory)
		context.rupert_logger.reinit(dict(context.logger_config, log_file=destination))
		os.chdir(context.other_directory)
		context.rupert_logger.info('anchored record')
	finally:
		os.chdir(original_cwd)


@then("the message is written only under the original working directory")
def step_then_relative_destination_is_anchored(context):
	files = list(context.original_directory.iterdir())
	assert len(files) == 1
	assert 'anchored record' in files[0].read_text(encoding='utf-8')
	assert not list(context.other_directory.iterdir())


@when('"{operation}" encounters a "{failure}" failure while stopping its sink')
def step_when_sink_shutdown_fails(context, operation, failure):
	context.failed_operation = operation
	context.replacement_path = str(Path(context.log_dir) / 'replacement.log')
	if failure == 'retention':
		context.rupert_logger.reinit(dict(context.logger_config, retention='1 hour'))
	context.config_before_failure = context.rupert_logger.config.copy()
	context.rupert_logger.info('before shutdown failure')

	def perform():
		if operation == 'close':
			context.rupert_logger.close()
		else:
			context.rupert_logger.reinit(
				dict(context.logger_config, log_file=context.replacement_path)
			)

	try:
		if failure == 'flush':
			with patch.object(FileSink, '_close_file', side_effect=OSError('simulated flush failure')):
				perform()
		elif failure == 'partial close':
			sink = context.rupert_logger._RupertLogger__sink.file_sink  # pylint: disable=protected-access
			sink._file = _CloseFailsAfterClosing(sink._file)  # pylint: disable=protected-access
			perform()
		elif failure == 'remove':
			old_id = context.rupert_logger.logger_id
			remove = logger.remove

			def fail_old_remove(handler_id):
				if handler_id == old_id:
					raise OSError('simulated remove failure')
				remove(handler_id)

			with patch.object(logger, 'remove', side_effect=fail_old_remove):
				perform()
		elif failure == 'retention':
			sink = context.rupert_logger._RupertLogger__sink.file_sink  # pylint: disable=protected-access
			with patch.object(sink, '_retention_function',
								side_effect=OSError('simulated retention failure')):
				perform()
		else:
			raise AssertionError(f'Unexpected failure: {failure}')
	except (RuntimeError, OSError) as error:
		assert f'simulated {failure} failure' in str(error)
	else:
		raise AssertionError('Expected sink shutdown to fail.')


@when('the owned sink is externally removed with "{outcome}"')
def step_when_owned_sink_is_removed(context, outcome):
	original_id = context.rupert_logger.logger_id
	assert original_id is not None
	if outcome == 'failure':
		with patch.object(FileSink, '_close_file', side_effect=OSError('external stop failure')):
			try:
				logger.remove(original_id)
			except OSError as error:
				assert 'external stop failure' in str(error)
			else:
				raise AssertionError('Expected external removal to fail.')
	else:
		assert outcome == 'success'
		logger.remove(original_id)
	assert context.rupert_logger.logger_id == original_id
	context.config_before_failure = context.rupert_logger.config.copy()
	context.replacement_path = str(Path(context.log_dir) / 'replacement.log')


@then("logging is rejected and the owned destination remains reserved")
def step_then_external_removal_is_detected(context):
	try:
		context.rupert_logger.info('must not disappear')
	except RuntimeError as error:
		assert 'sink' in str(error).lower()
	else:
		raise AssertionError('Expected removed sink to be detected.')
	try:
		other = RupertLogger(context.logger_config)
	except RuntimeError as error:
		assert 'already' in str(error).lower()
	else:
		other.close()
		raise AssertionError('Expected ownership to remain reserved.')


@when("the owned sink is removed immediately before a record is emitted")
def step_when_sink_is_removed_during_emit(context):
	bound = context.rupert_logger._RupertLogger__logger  # pylint: disable=protected-access
	emit = bound._log  # pylint: disable=protected-access
	sink_id = context.rupert_logger.logger_id

	def remove_then_emit(*args, **kwargs):
		logger.remove(sink_id)
		return emit(*args, **kwargs)

	with patch.object(bound.__class__, '_log', side_effect=remove_then_emit):
		try:
			context.rupert_logger.info('racing message')
		except RuntimeError as error:
			context.race_error = error
		else:
			raise AssertionError('Expected a missing-sink error.')


@then("the logging call reports the missing sink and close releases the destination")
def step_then_race_is_reported(context):
	assert 'sink' in str(context.race_error).lower()
	context.rupert_logger.close()
	other = RupertLogger(context.logger_config)
	context.add_cleanup(other.close)
	other.info('destination released')
	assert 'destination released' in _read_log_file(context.log_file_path)


@when("the owned sink is externally removed before setup completes")
def step_when_removed_during_setup(context):
	add = logger.add

	def remove_after_add(sink, **kwargs):
		sink_id = add(sink, **kwargs)
		if not isinstance(sink, str):
			logger.remove(sink_id)
		return sink_id

	with patch.object(logger, 'add', side_effect=remove_after_add):
		try:
			instance = RupertLogger(context.logger_config)
		except RuntimeError as error:
			context.setup_error = error
		else:
			instance.close()
			raise AssertionError('Expected interrupted setup to fail.')


@then("logger construction fails without reserving or creating its destination")
def step_then_interrupted_setup_is_clean(context):
	assert 'stopped' in str(context.setup_error).lower()
	assert not Path(context.log_file_path).exists()
	instance = RupertLogger(context.logger_config)
	context.add_cleanup(instance.close)
	instance.info('setup recovered')
	assert 'setup recovered' in _read_log_file(context.log_file_path)


@then("the logger rejects logging and retains its previous destination")
def step_then_failed_sink_remains_reserved(context):
	assert context.rupert_logger.config == context.config_before_failure
	assert not Path(context.replacement_path).exists()
	try:
		context.rupert_logger.info('must not be emitted')
	except RuntimeError as error:
		assert 'closed' in str(error).lower() or 'cleanup' in str(error).lower()
	else:
		raise AssertionError('Expected logging to be rejected after shutdown failure.')
	try:
		context.rupert_logger.reinit(context.logger_config)
	except RuntimeError:
		pass
	else:
		raise AssertionError('Expected reinitialization to be rejected until cleanup succeeds.')
	try:
		other = RupertLogger(context.logger_config)
	except RuntimeError as error:
		assert 'already' in str(error).lower()
	else:
		other.close()
		raise AssertionError('Expected failed sink to retain its destination.')


@then("retrying close releases the destination after cleanup succeeds")
def step_then_retry_close_releases_destination(context):
	context.rupert_logger.close()
	assert context.rupert_logger.logger_id is None
	other = RupertLogger(context.logger_config)
	context.add_cleanup(other.close)
	other.info('new owner after cleanup')
	assert 'new owner after cleanup' in _read_log_file(context.log_file_path)
	other.close()
	context.rupert_logger.reinit(context.logger_config)
	context.rupert_logger.info('reinitialized after cleanup')
	assert 'reinitialized after cleanup' in _read_log_file(context.log_file_path)


@when("the file closes but reports an error before retention runs")
def step_when_close_fails_before_retention(context):
	context.rupert_logger.reinit(dict(context.logger_config, retention='1 hour'))
	context.expired_log = Path(context.log_dir) / 'test.expired.log'
	context.expired_log.write_text('expired', encoding='utf-8')
	expired_time = time.time() - 7200
	os.utime(context.expired_log, (expired_time, expired_time))
	context.rupert_logger.info('retention retry')
	sink = context.rupert_logger._RupertLogger__sink.file_sink  # pylint: disable=protected-access
	sink._file = _CloseFailsAfterClosing(sink._file)  # pylint: disable=protected-access
	try:
		context.rupert_logger.close()
	except RuntimeError as error:
		assert 'partial close failure' in str(error)
	else:
		raise AssertionError('Expected partial close to fail.')
	assert context.expired_log.exists()


@then("retrying close runs retention and releases the destination")
def step_then_retention_runs_after_retry(context):
	context.rupert_logger.close()
	assert not context.expired_log.exists()
	other = RupertLogger(context.logger_config)
	context.add_cleanup(other.close)


@when("the logger is closed and logging is attempted at different levels")
def step_when_closed_logger_is_used(context):
	context.rupert_logger.close()
	for level in ('debug', 'info'):
		try:
			getattr(context.rupert_logger, level)('closed logger message')
		except RuntimeError as error:
			assert 'closed' in str(error).lower()
		else:
			raise AssertionError(f'Expected closed logger to reject {level}.')


@then("both logging calls fail and the shared sink receives no messages")
def step_then_shared_sink_has_no_closed_messages(context):
	assert not context.shared_messages


@when("the replacement sink cannot be registered")
def step_when_replacement_registration_fails(context):
	context.replacement_path = str(Path(context.log_dir) / 'replacement.log')
	add = logger.add

	def reject_replacement(sink, **kwargs):
		if not isinstance(sink, str):
			raise RuntimeError('simulated registration failure')
		return add(sink, **kwargs)

	with patch.object(logger, 'add', side_effect=reject_replacement):
		try:
			context.rupert_logger.reinit(
				dict(context.logger_config, log_file=context.replacement_path)
			)
		except RuntimeError as error:
			assert 'simulated registration failure' in str(error)
		else:
			raise AssertionError('Expected replacement registration to fail.')


@then("the logger is closed and both destinations are available for reuse")
def step_then_failed_replacement_is_closed(context):
	assert context.rupert_logger.config == context.logger_config
	assert context.rupert_logger.logger_id is None
	try:
		context.rupert_logger.info('not emitted')
	except RuntimeError as error:
		assert 'closed' in str(error).lower()
	else:
		raise AssertionError('Expected the logger to be closed.')
	for path in (context.log_file_path, context.replacement_path):
		other = RupertLogger(dict(context.logger_config, log_file=path))
		context.add_cleanup(other.close)
		other.info('available for reuse')
		other.close()
	context.rupert_logger.reinit(context.logger_config)
	context.rupert_logger.info('reopened')
	assert 'reopened' in _read_log_file(context.log_file_path)


@when("a logger with relative retention is closed from another working directory")
def step_when_relative_retention_closes_elsewhere(context):
	original_cwd = os.getcwd()
	context.original_directory = Path(context.log_dir) / 'original'
	context.other_directory = Path(context.log_dir) / 'other'
	context.original_directory.mkdir()
	context.other_directory.mkdir()
	context.original_file = context.original_directory / 'relative.log'
	context.other_file = context.other_directory / 'relative.log'
	context.other_file.write_text('other file', encoding='utf-8')
	expired = time.time() - 7200
	os.utime(context.other_file, (expired, expired))
	try:
		os.chdir(context.original_directory)
		context.rupert_logger.reinit(dict(context.logger_config,
										log_file='relative.log', retention='1 hour'))
		context.rupert_logger.info('expired record')
		os.utime(context.original_file, (expired, expired))
		os.chdir(context.other_directory)
		context.rupert_logger.close()
	finally:
		os.chdir(original_cwd)


@then("retention only removes the expired file from its original directory")
def step_then_retention_is_anchored(context):
	assert not context.original_file.exists()
	assert context.other_file.read_text(encoding='utf-8') == 'other file'


@when('reconfiguration is paused while a concurrent "{operation}" is attempted')
def step_when_concurrent_operation_during_reconfiguration(context, operation):
	assert operation in ('log', 'close')
	context.new_log_file = str(Path(context.log_dir) / 'new.log')
	transition_started = threading.Event()
	release_transition = threading.Event()
	operation_started = threading.Event()
	operation_finished = threading.Event()
	errors = []
	remove = logger.remove
	old_id = context.rupert_logger.logger_id

	def paused_remove(handler_id):
		if handler_id == old_id:
			transition_started.set()
			if not release_transition.wait(5):
				raise TimeoutError('Timed out waiting to resume reconfiguration')
		remove(handler_id)

	def reconfigure():
		try:
			context.rupert_logger.reinit(dict(context.logger_config, log_file=context.new_log_file))
		except Exception as error:  # pylint: disable=broad-exception-caught
			errors.append(error)

	def concurrent_operation():
		operation_started.set()
		try:
			if operation == 'log':
				context.rupert_logger.info('during reconfiguration')
			else:
				context.rupert_logger.close()
		except Exception as error:  # pylint: disable=broad-exception-caught
			errors.append(error)
		finally:
			operation_finished.set()

	with patch.object(logger, 'remove', side_effect=paused_remove):
		reload_thread = threading.Thread(target=reconfigure)
		operation_thread = threading.Thread(target=concurrent_operation)
		reload_thread.start()
		try:
			assert transition_started.wait(5), 'Reconfiguration did not reach the transition'
			operation_thread.start()
			assert operation_started.wait(5), 'Concurrent operation did not start'
			assert not operation_finished.wait(0.2), f'{operation} bypassed the transition'
		finally:
			release_transition.set()
			reload_thread.join(5)
			if operation_thread.ident is not None:
				operation_thread.join(5)
		assert not reload_thread.is_alive(), 'Reconfiguration did not finish'
		assert not operation_thread.is_alive(), f'{operation} did not finish'
	assert not errors, f'Concurrent operation failed: {errors}'


@then('the "{operation}" waits for reconfiguration and uses the replacement sink')
def step_then_concurrent_operation_uses_replacement(context, operation):
	if operation == 'log':
		assert 'during reconfiguration' not in _read_log_file(context.log_file_path)
		assert _read_log_file(context.new_log_file).count('during reconfiguration') == 1
	else:
		assert context.rupert_logger.logger_id is None
		try:
			context.rupert_logger.info('after close')
		except RuntimeError as error:
			assert 'closed' in str(error).lower()
		else:
			raise AssertionError('Expected logging after close to fail.')
		assert not Path(context.new_log_file).exists()


@when("we try to reconfigure it with a directory as the file")
def step_when_reconfigure_with_directory(context):
	context.original_sink_id = context.rupert_logger.logger_id
	try:
		context.rupert_logger.reinit(dict(context.logger_config, log_file=context.log_dir))
	except RuntimeError:
		pass
	else:
		raise AssertionError('Expected the directory to be rejected as a log file.')


@when('reconfiguration encounters a FIFO "{timing}" in a bounded subprocess')
def step_when_reconfiguration_encounters_fifo(context, timing):
	repo = Path(__file__).resolve().parents[2]
	script = """
import os, pathlib, sys
from unittest.mock import patch
from rupert_prosumer import RupertLogger
root, timing = pathlib.Path(sys.argv[1]).resolve(), sys.argv[2]
target = root / 'replacement'
config = {'log_file': str(root / 'original.log'), 'level': 'INFO',
          'rotation': None, 'retention': None}
if timing in ('before', 'construction'):
    os.mkfifo(target)
else:
    target.write_text('regular file', encoding='utf-8')
instance = RupertLogger(config)
original_open = os.open
readers = []
def replace_before_open(path, flags, *args, **kwargs):
    if pathlib.Path(path) == target:
        target.unlink()
        os.mkfifo(target)
        if timing == 'during open':
            readers.append(original_open(target, os.O_RDONLY | os.O_NONBLOCK))
    return original_open(path, flags, *args, **kwargs)
try:
    with patch('os.open', side_effect=replace_before_open) if timing.startswith('during open') else patch.dict({}):
        try:
            if timing == 'construction':
                other = RupertLogger(dict(config, log_file=str(target)))
                other.close()
            else:
                instance.reinit(dict(config, log_file=str(target)))
        except RuntimeError as error:
            assert 'configuration' in str(error).lower()
        else:
            raise AssertionError('FIFO was accepted')
    assert instance.config == config
    instance.info('original sink remains active')
    assert 'original sink remains active' in pathlib.Path(config['log_file']).read_text()
finally:
    for reader in readers:
        os.close(reader)
    instance.close()
"""
	context.fifo_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, timing],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("the FIFO is rejected and the original sink remains usable")
def step_then_fifo_rejected(context):
	assert context.fifo_result.returncode == 0, context.fifo_result.stderr


@when('a FIFO is substituted at the "{operation}" sink open with "{reader}" '
		'in a bounded subprocess')
def step_when_fifo_at_sink_open(context, operation, reader):
	repo = Path(__file__).resolve().parents[2]
	script = """
import os, pathlib, sys
from unittest.mock import patch
from loguru._file_sink import FileSink
from rupert_prosumer import RupertLogger
root, operation, reader = pathlib.Path(sys.argv[1]).resolve(), sys.argv[2], sys.argv[3]
target = root / 'target.log'
original = root / 'original.log'
config = {'log_file': str(target), 'level': 'INFO', 'rotation': None, 'retention': None}
target.write_text('existing regular file', encoding='utf-8')
old_create = FileSink._create_file
readers = []
def replace_then_open(sink, path):
    if pathlib.Path(path) == target:
        target.unlink(missing_ok=True)
        os.mkfifo(target)
        if reader == 'reader':
            readers.append(os.open(target, os.O_RDONLY | os.O_NONBLOCK))
    return old_create(sink, path)
instance = None
try:
    if operation == 'construction':
        with patch.object(FileSink, '_create_file', replace_then_open):
            try:
                instance = RupertLogger(config)
            except RuntimeError as error:
                assert isinstance(error.__cause__, OSError)
            else:
                raise AssertionError('FIFO construction was accepted')
    else:
        instance = RupertLogger(dict(config, log_file=str(original)))
        if operation == 'delayed':
            instance.reinit(config)
        else:
            instance.reinit(dict(config, rotation=1))
            instance.info('create before rotation')
        with patch.object(FileSink, '_create_file', replace_then_open):
            try:
                instance.info('write with FIFO destination')
            except RuntimeError as error:
                assert isinstance(error.__cause__, OSError)
            else:
                raise AssertionError('FIFO write was accepted')
        target.unlink()
        instance.info('write after replacing FIFO')
        assert 'write after replacing FIFO' in target.read_text(encoding='utf-8')
finally:
    if instance is not None:
        instance.close()
    for fd in readers:
        os.close(fd)
"""
	context.fifo_result = subprocess.run(
		[sys.executable, '-c', script, context.log_dir, operation, reader],
		cwd=repo, capture_output=True, text=True, timeout=5, check=False,
	)


@then("the sink reports the FIFO failure without blocking")
def step_then_sink_reports_fifo(context):
	assert context.fifo_result.returncode == 0, context.fifo_result.stderr


@when('we reconfigure with an invalid "{setting}" and nonexistent destination "{filename}"')
def step_when_reconfigure_invalid_setting_and_new_path(context, setting, filename):
	context.original_sink_id = context.rupert_logger.logger_id
	context.replacement_directory = Path(context.log_dir) / 'not-created'
	candidate = dict(context.logger_config, log_file=str(context.replacement_directory / filename))
	candidate[setting] = 'not-a-valid-setting'
	try:
		context.rupert_logger.reinit(candidate)
	except RuntimeError:
		pass
	else:
		raise AssertionError(f'Expected invalid {setting} to be rejected.')


@then("the replacement directory should not exist")
def step_then_replacement_directory_does_not_exist(context):
	assert not context.replacement_directory.exists()


@when('another logger attempts to use the "{alias}" destination')
def step_when_second_logger_attempts_same_file(context, alias):
	context.rupert_logger.reinit(dict(context.logger_config, retention='1 hour'))
	context.rupert_logger.info('record before competing claim')
	expired = time.time() - 7200
	os.utime(context.log_file_path, (expired, expired))
	path = Path(context.log_file_path)
	if alias == 'symlink':
		path = Path(context.log_dir) / 'alias.log'
		path.symlink_to(context.log_file_path)
	elif alias == 'hardlink':
		path = Path(context.log_dir) / 'alias.log'
		os.link(context.log_file_path, path)
	elif alias == 'rotation':
		path = Path(context.log_dir) / 'test.2020-01-01.log'
	else:
		assert alias == 'same'
	context.alias_config = dict(context.logger_config, log_file=str(path), retention='1 hour')
	try:
		other = RupertLogger(context.alias_config)
	except RuntimeError as error:
		context.ownership_error = error
	else:
		other.close()
		raise AssertionError('Expected duplicate ownership to be rejected.')


@then("the second logger is rejected and the original sink remains usable")
def step_then_duplicate_owner_is_rejected(context):
	assert 'already' in str(context.ownership_error).lower()
	assert Path(context.log_file_path).exists()
	context.rupert_logger.info('original owner still writes')
	assert 'original owner still writes' in _read_log_file(context.log_file_path)


@then("the destination can be claimed after the original logger closes")
def step_then_destination_can_be_reclaimed(context):
	context.rupert_logger.close()
	other = RupertLogger(context.alias_config)
	context.add_cleanup(other.close)
	other.info('new owner writes')
	assert 'new owner writes' in _read_log_file(context.alias_config['log_file'])


@when("the first logger attempts to reconfigure to the second logger's file")
def step_when_reconfigure_to_owned_file(context):
	context.first_config = context.first_rupert_logger.config.copy()
	context.first_id = context.first_rupert_logger.logger_id
	try:
		context.first_rupert_logger.reinit(
			dict(context.first_config, log_file=context.second_log_file_path)
		)
	except RuntimeError:
		pass
	else:
		raise AssertionError('Expected an owned replacement to be rejected.')


@then("both original sinks remain usable")
def step_then_both_original_sinks_are_usable(context):
	assert context.first_rupert_logger.config == context.first_config
	assert context.first_rupert_logger.logger_id == context.first_id
	step_when_each_logger_instance_emits_a_message(context)
	step_then_messages_appear_only_in_owning_log_file(context)


@when('the logger reserves a nonexistent destination and another claims its "{alias}" alias')
def step_when_alias_claims_delayed_destination(context, alias):
	directory = Path(context.log_dir) / 'CaseDir'
	if alias == 'unicode':
		target = directory / 'caf\u00e9.LOG'
		other = directory / 'cafe\u0301.log'
	else:
		target = directory / 'Target.LOG'
		other = {
			'case': directory / 'target.log',
			'rotation': directory / 'target.old.log',
			'directory case': Path(context.log_dir) / 'casedir' / 'Target.LOG',
		}[alias]
	context.rupert_logger.reinit(dict(context.logger_config, log_file=str(target), retention=None))
	assert not target.exists()
	try:
		competing = RupertLogger(dict(context.logger_config, log_file=str(other), retention=None))
	except RuntimeError as error:
		context.ownership_error = error
	else:
		competing.close()
		raise AssertionError('Expected alias of delayed destination to be rejected.')
	context.delayed_target = target


@then("the alias is rejected and the delayed owner can still write")
def step_then_delayed_owner_can_write(context):
	assert 'already' in str(context.ownership_error).lower()
	assert not context.delayed_target.exists()
	context.rupert_logger.info('delayed owner remains active')
	assert 'delayed owner remains active' in context.delayed_target.read_text(encoding='utf-8')


@when("a logger attempts to claim a dynamic log path")
def step_when_claim_dynamic_path(context):
	context.dynamic_config = dict(
		context.logger_config, log_file=str(Path(context.log_dir) / 'dynamic-{time}.log')
	)
	try:
		dynamic = RupertLogger(context.dynamic_config)
	except RuntimeError:
		pass
	else:
		dynamic.close()
		raise AssertionError('Expected the dynamic path to be rejected.')


@then("the dynamic path is rejected until the original logger closes")
def step_then_dynamic_path_can_be_claimed_after_close(context):
	context.rupert_logger.close()
	context.dynamic_logger = RupertLogger(context.dynamic_config)
	context.add_cleanup(context.dynamic_logger.close)


@then("the dynamic logger prevents another logger from claiming a static path")
def step_then_dynamic_logger_is_exclusive(context):
	try:
		other = RupertLogger(context.logger_config)
	except RuntimeError:
		pass
	else:
		other.close()
		raise AssertionError('Expected the static path to be rejected.')
	context.dynamic_logger.info('dynamic owner writes')
	assert any('dynamic owner writes' in path.read_text(encoding='utf-8')
				for path in Path(context.log_dir).glob('dynamic-*.log'))


@given("a temporary directory for competing logger instances")
def step_given_directory_for_competing_loggers(context):
	context.log_dir = tempfile.mkdtemp(prefix='rupert-logger-ownership-')
	context.add_cleanup(shutil.rmtree, context.log_dir)
	context.log_file_path = str(Path(context.log_dir) / 'shared.log')
	context.logger_config = _build_logger_config(context.log_file_path, retention='1 hour')


@when('the "{order}" import order is exercised with "{path_order}" and "{working_directory}"')
def step_when_mixed_imports_are_exercised(context, order, path_order, working_directory):
	repo = Path(__file__).resolve().parents[2]
	script = """
import importlib, pathlib, sys
repo, order, log_path, path_order = sys.argv[1:]
parent = str(pathlib.Path(repo).parent)
sys.path[:] = [p for p in sys.path if p not in ('', repo, parent)]
sys.path[:0] = [parent, repo] if path_order == 'parent-first' else [repo, parent]
if order == 'standalone-first':
    standalone = importlib.import_module('rupert_logger')
    package = importlib.import_module('rupert_prosumer')
else:
    package = importlib.import_module('rupert_prosumer')
    standalone = importlib.import_module('rupert_logger')
assert package.RupertLogger is standalone.RupertLogger
assert importlib.import_module('rupert_prosumer.rupert_logger') is standalone
assert importlib.import_module('rupert_prosumer.rupert_prosumer').RupertLogger is standalone.RupertLogger
config = {'log_file': log_path, 'level': 'INFO', 'rotation': None, 'retention': None}
first = standalone.RupertLogger(config)
try:
    try:
        second = package.RupertLogger(config)
    except RuntimeError as error:
        assert 'already' in str(error).lower()
    else:
        second.close()
        raise AssertionError('duplicate ownership was accepted')
finally:
    first.close()
"""
	context.import_result = subprocess.run(
		[sys.executable, '-c', script, str(repo), order, context.log_file_path, path_order],
		cwd={'temporary': context.log_dir, 'repository': repo, 'parent': repo.parent}[working_directory],
		capture_output=True, text=True, check=False,
	)


@then("both import routes use the same logger and ownership registry")
def step_then_mixed_imports_share_ownership(context):
	assert context.import_result.returncode == 0, context.import_result.stderr


@when("the package is imported from a copied installation")
def step_when_package_imported_from_copied_installation(context):
	repo = Path(__file__).resolve().parents[2]
	installed = Path(context.log_dir) / 'site-packages' / 'rupert_prosumer'
	installed.mkdir(parents=True)
	shutil.copy(repo / '__init__.py', installed / '__init__.py')
	shutil.copytree(repo / 'rupert_prosumer', installed / 'rupert_prosumer',
					ignore=shutil.ignore_patterns('__pycache__'))
	script = """
import importlib, sys
sys.path.insert(0, sys.argv[1])
import rupert_prosumer
assert rupert_prosumer.RupertLogger is importlib.import_module('rupert_prosumer.rupert_logger').RupertLogger
assert rupert_prosumer.RupertProsumer is importlib.import_module('rupert_prosumer.rupert_prosumer').RupertProsumer
"""
	context.import_result = subprocess.run(
		[sys.executable, '-c', script, str(installed.parent)],
		cwd=context.log_dir, capture_output=True, text=True, check=False,
	)


@then("the installed package exposes its logger and client")
def step_then_installed_package_exposes_apis(context):
	assert context.import_result.returncode == 0, context.import_result.stderr


@when('logger imports are exercised without Kafka in the "{layout}" layout')
def step_when_logger_imports_without_kafka(context, layout):
	repo = Path(__file__).resolve().parents[2]
	if layout == 'installation':
		installed = Path(context.log_dir) / 'site-packages' / 'rupert_prosumer'
		installed.mkdir(parents=True)
		shutil.copy(repo / '__init__.py', installed / '__init__.py')
		shutil.copy(repo / 'rupert_logger.py', installed / 'rupert_logger.py')
		shutil.copytree(repo / 'rupert_prosumer', installed / 'rupert_prosumer',
						ignore=shutil.ignore_patterns('__pycache__'))
		paths = [installed.parent, installed]
	else:
		paths = [repo.parent, repo] if layout == 'parent' else [repo, repo.parent]
	script = """
import importlib, importlib.abc, sys
class BlockKafka(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'confluent_kafka' or fullname.startswith('confluent_kafka.'):
            raise ModuleNotFoundError('simulated missing Kafka dependency')
sys.meta_path.insert(0, BlockKafka())
sys.path[:0] = sys.argv[1:3]
standalone = importlib.import_module('rupert_logger')
package = importlib.import_module('rupert_prosumer')
assert standalone is importlib.import_module('rupert_prosumer.rupert_logger')
assert standalone.RupertLogger is package.RupertLogger
assert package.RupertConfig is importlib.import_module('rupert_prosumer.rupert_config').RupertConfig
instance = standalone.RupertLogger({'log_file': sys.argv[3], 'level': 'INFO',
                                    'rotation': None, 'retention': None})
try:
    instance.info('logger without Kafka')
finally:
    instance.close()
try:
    from rupert_prosumer import RupertProsumer
except ModuleNotFoundError as error:
    assert 'simulated missing Kafka dependency' in str(error)
else:
    raise AssertionError('Kafka client unexpectedly imported')
"""
	context.import_result = subprocess.run(
		[sys.executable, '-c', script, *(str(path) for path in paths), context.log_file_path],
		cwd=context.log_dir, capture_output=True, text=True, check=False,
	)


@then("the logger works and requesting a Kafka client reports the missing dependency")
def step_then_logger_works_without_kafka(context):
	assert context.import_result.returncode == 0, context.import_result.stderr
	assert 'logger without Kafka' in _read_log_file(context.log_file_path)


@when("the package is imported with an unsupported Loguru version")
def step_when_unsupported_loguru_is_imported(context):
	repo = Path(__file__).resolve().parents[2]
	script = """
import sys, loguru
sys.path.insert(0, sys.argv[1])
loguru.__version__ = '0.7.99'
try:
    import rupert_prosumer
except ImportError as error:
    assert 'requires Loguru 0.7.3' in str(error)
    assert '0.7.99' in str(error)
else:
    raise AssertionError('Unsupported Loguru version was accepted')
"""
	context.import_result = subprocess.run(
		[sys.executable, '-c', script, str(repo)],
		cwd=context.log_dir, capture_output=True, text=True, check=False,
	)


@then("the package reports the required Loguru version")
def step_then_unsupported_loguru_is_reported(context):
	assert context.import_result.returncode == 0, context.import_result.stderr


@when("two threads simultaneously claim the same destination")
def step_when_two_threads_claim_destination(context):
	start = threading.Barrier(2)
	context.claims = []
	context.claim_errors = []

	def claim():
		try:
			start.wait(timeout=5)
			context.claims.append(RupertLogger(context.logger_config))
		except (RuntimeError, threading.BrokenBarrierError) as error:
			context.claim_errors.append(error)

	threads = [threading.Thread(target=claim) for _ in range(2)]
	for thread in threads:
		thread.start()
	for thread in threads:
		thread.join(5)
		assert not thread.is_alive()
	for instance in context.claims:
		context.add_cleanup(instance.close)


@then("exactly one logger owns the destination and can write")
def step_then_one_logger_owns_destination(context):
	assert len(context.claims) == 1
	assert len(context.claim_errors) == 1
	assert 'already' in str(context.claim_errors[0]).lower()
	context.claims[0].info('winning owner writes')
	assert 'winning owner writes' in _read_log_file(context.log_file_path)


@when("logger creation is rejected because of an invalid level")
def step_when_invalid_logger_creation(context):
	try:
		instance = RupertLogger(dict(context.logger_config, level='INVALID_LEVEL'))
	except RuntimeError:
		pass
	else:
		instance.close()
		raise AssertionError('Expected invalid configuration to be rejected.')
	assert not Path(context.log_file_path).exists()


@then("a valid logger can claim that destination")
def step_then_valid_logger_claims_destination(context):
	instance = RupertLogger(context.logger_config)
	context.add_cleanup(instance.close)
	instance.info('valid owner writes')
	assert 'valid owner writes' in _read_log_file(context.log_file_path)


@given("a prosumer with a temporary logger")
def step_given_prosumer_with_logger(context):
	step_given_logger_with_temporary_directory(context)
	context.prosumer = RupertProsumer.__new__(RupertProsumer)
	context.prosumer.config = {
		'logging': dict(context.logger_config, log_directory=context.log_dir),
		'kafka': {'connection': {}, 'consumer': {}, 'topics': {}, 'dead_letter_topic': 'dlq'},
	}
	context.prosumer.logger = context.rupert_logger
	context.prosumer.consumer = None
	context.prosumer.close_consumer = True
	context.prosumer._RupertProsumer__listen_lock = threading.Lock()
	context.prosumer._RupertProsumer__state_lock = threading.Lock()
	context.prosumer._RupertProsumer__has_listened = False
	context.prosumer.consecutive_errors = {'count': 0, 'max': 5}
	context.add_cleanup(context.prosumer.close)


@when('the consumer exits with "{outcome}"')
def step_when_consumer_exits(context, outcome):
	assert outcome in ('normal', 'setup failure', 'loop failure')
	context.consumer_outcome = outcome
	context.original_logger = context.prosumer.logger
	context.prosumer.close_consumer = outcome != 'loop failure'
	with patch('rupert_prosumer.rupert_prosumer.Consumer') as consumer:
		if outcome == 'setup failure':
			consumer.side_effect = ValueError('bad consumer')
		elif outcome == 'loop failure':
			consumer.return_value.poll.side_effect = ValueError('bad poll')
		try:
			context.prosumer.listen('lifecycle')
		except (RuntimeError, ValueError) as error:
			context.consumer_error = error
		else:
			context.consumer_error = None
		if outcome != 'setup failure':
			consumer.return_value.close.assert_called_once()


@when("the consumer starts with its current log destination")
def step_when_consumer_starts_with_same_log_destination(context):
	path = str(Path(context.log_dir) / 'consumer.lifecycle.log')
	context.prosumer.logger.reinit(dict(context.logger_config, log_file=path))
	step_when_consumer_exits(context, 'normal')


@then("its logger is closed and the consumer resources are released")
def step_then_consumer_logger_is_closed(context):
	assert context.original_logger.logger_id is None
	assert context.prosumer.logger is None
	assert context.prosumer.consumer is None
	if context.consumer_outcome == 'normal':
		assert context.consumer_error is None
	elif context.consumer_outcome == 'setup failure':
		assert isinstance(context.consumer_error, RuntimeError)
		assert 'bad consumer' in str(context.consumer_error)
		assert 'bad consumer' in _read_log_file(
			str(Path(context.log_dir) / 'consumer.lifecycle.log')
		)
	else:
		assert isinstance(context.consumer_error, ValueError)
		assert 'bad poll' in str(context.consumer_error)


@when("shutdown logging fails")
def step_when_shutdown_logging_fails(context):
	context.prosumer.close_consumer = False
	with patch.object(context.prosumer.logger, 'warning', side_effect=RuntimeError('disk error')):
		try:
			context.prosumer.stop()
		except RuntimeError as error:
			assert 'disk error' in str(error)
		else:
			raise AssertionError('Expected shutdown logging to fail.')


@then("shutdown is still signaled")
def step_then_shutdown_is_signaled(context):
	assert context.prosumer.close_consumer


@given("a prosumer with a temporary logger and another logger")
def step_given_prosumer_and_other_logger(context):
	step_given_prosumer_with_logger(context)
	context.other_log_file = str(Path(context.log_dir) / 'other.log')
	context.other_logger = RupertLogger(dict(context.logger_config, log_file=context.other_log_file))
	context.add_cleanup(context.other_logger.close)


@when("the prosumer is closed twice")
def step_when_prosumer_closed_twice(context):
	context.original_logger = context.prosumer.logger
	context.prosumer.close()
	context.prosumer.close()


@then("its logger is closed and the other logger can still write")
def step_then_other_logger_still_writes(context):
	assert context.original_logger.logger_id is None
	assert context.prosumer.logger is None
	context.other_logger.info('other still active')
	assert 'other still active' in _read_log_file(context.other_log_file)


@given("an admin client configuration with a temporary logger")
def step_given_admin_configuration_with_logger(context):
	step_given_logger_with_temporary_directory(context)
	context.admin_settings = {
		'logging': context.logger_config,
		'kafka': {'connection': {}, 'consumer': {}},
	}


@when('the admin client has "{outcome}"')
def step_when_admin_client_finishes(context, outcome):
	assert outcome in ('a successful close', 'an initialization failure')
	with patch('rupert_prosumer.rupert_prosumer.RupertConfig') as config, \
		patch('rupert_prosumer.rupert_prosumer.RupertLogger', return_value=context.rupert_logger), \
		patch('rupert_prosumer.rupert_prosumer.AdminClient') as admin:
		config.return_value.config = context.admin_settings
		if outcome == 'an initialization failure':
			admin.side_effect = ValueError('bad admin')
			try:
				RupertProsumerAdminClient('unused')
			except RuntimeError as error:
				assert 'bad admin' in str(error)
			else:
				raise AssertionError('Expected admin initialization to fail.')
		else:
			client = RupertProsumerAdminClient('unused')
			context.add_cleanup(client.close)
			client.close()
			client.close()
			assert client.logger is None


@then("its logger is closed")
def step_then_admin_logger_is_closed(context):
	assert context.rupert_logger.logger_id is None


@when("admin initialization and logger cleanup both fail")
def step_when_admin_and_cleanup_fail(context):
	with patch('rupert_prosumer.rupert_prosumer.RupertConfig') as config, \
		patch('rupert_prosumer.rupert_prosumer.RupertLogger', return_value=context.rupert_logger), \
		patch('rupert_prosumer.rupert_prosumer.AdminClient', side_effect=ValueError('bad admin')), \
		patch.object(FileSink, '_close_file', side_effect=OSError('bad cleanup')):
		config.return_value.config = context.admin_settings
		try:
			RupertProsumerAdminClient('unused')
		except RuntimeError as error:
			context.admin_error = error
		else:
			raise AssertionError('Expected admin initialization to fail.')


@then("the error exposes both failures and a retryable logger")
def step_then_admin_error_exposes_recovery(context):
	error = context.admin_error
	assert isinstance(error, AdminInitializationCleanupError)
	assert 'bad admin' in str(error.initialization_error)
	assert 'bad cleanup' in str(error.cleanup_error)
	assert error.__cause__ is error.initialization_error
	assert isinstance(error.cleanup_error.__cause__, OSError)
	assert error.logger is context.rupert_logger
	try:
		other = RupertLogger(context.logger_config)
	except RuntimeError:
		pass
	else:
		other.close()
		raise AssertionError('Expected the logger to retain its path.')
	error.logger.close()
	other = RupertLogger(context.logger_config)
	context.add_cleanup(other.close)
	other.info('admin cleanup recovered')
	assert 'admin cleanup recovered' in _read_log_file(context.log_file_path)


@when('admin setup and error reporting fail with cleanup "{cleanup}"')
def step_when_admin_reporting_fails(context, cleanup):
	context.cleanup_outcome = cleanup
	with patch('rupert_prosumer.rupert_prosumer.RupertConfig') as config, \
		patch('rupert_prosumer.rupert_prosumer.RupertLogger', return_value=context.rupert_logger), \
		patch('rupert_prosumer.rupert_prosumer.AdminClient', side_effect=ValueError('bad admin')), \
		patch.object(FileSink, 'write', side_effect=OSError('bad log write')):
		config.return_value.config = context.admin_settings
		if cleanup == 'fails':
			cleanup_patch = patch.object(FileSink, '_close_file', side_effect=OSError('bad cleanup'))
		else:
			assert cleanup == 'succeeds'
			cleanup_patch = patch.object(FileSink, '_close_file', autospec=True,
										side_effect=FileSink._close_file)  # pylint: disable=protected-access
		with cleanup_patch:
			try:
				RupertProsumerAdminClient('unused')
			except RuntimeError as error:
				context.admin_error = error
			else:
				raise AssertionError('Expected admin initialization to fail.')


@then('the setup and reporting failures are preserved with cleanup "{cleanup}"')
def step_then_admin_reporting_failures_preserved(context, cleanup):
	error = context.admin_error
	if cleanup == 'fails':
		assert isinstance(error, AdminInitializationCleanupError)
		assert 'bad cleanup' in str(error.cleanup_error)
		assert error.logger is context.rupert_logger
		setup_error = error.initialization_error
	else:
		setup_error = error
		assert context.rupert_logger.logger_id is None
	assert 'bad admin' in str(setup_error)
	assert isinstance(setup_error.__cause__, ValueError)
	assert 'bad admin' in str(setup_error.__cause__)
	assert 'bad log write' in str(setup_error.logging_error)
	if cleanup == 'fails':
		error.logger.close()


@given("two logger instances are configured with separate log files")
def step_given_two_logger_instances_with_separate_log_files(context):
	context.first_log_file_path = _new_log_file()
	context.add_cleanup(Path(context.first_log_file_path).unlink)
	context.second_log_file_path = _new_log_file()
	context.add_cleanup(Path(context.second_log_file_path).unlink)
	context.first_rupert_logger = RupertLogger(
		_build_logger_config(context.first_log_file_path)
	)
	context.add_cleanup(context.first_rupert_logger.close)
	context.second_rupert_logger = RupertLogger(
		_build_logger_config(context.second_log_file_path)
	)
	context.add_cleanup(context.second_rupert_logger.close)


@when("each logger instance emits a message")
def step_when_each_logger_instance_emits_a_message(context):
	context.first_log_message = 'message from first logger instance'
	context.second_log_message = 'message from second logger instance'
	context.first_rupert_logger.info(context.first_log_message)
	context.second_rupert_logger.info(context.second_log_message)


@then("each message should appear only in its owning log file")
def step_then_messages_appear_only_in_owning_log_file(context):
	first_output = _read_log_file(context.first_log_file_path)
	second_output = _read_log_file(context.second_log_file_path)
	assert context.first_log_message in first_output
	assert context.second_log_message not in first_output
	assert context.second_log_message in second_output
	assert context.first_log_message not in second_output


@when("the first logger emits a message and is closed twice")
def step_when_first_logger_is_closed_twice(context):
	context.first_rupert_logger.info('written before closing')
	context.first_rupert_logger.close()
	context.first_rupert_logger.close()


@then("the first sink should be closed and the second sink should still write")
def step_then_only_second_sink_is_active(context):
	first_file = Path(context.first_log_file_path)
	assert 'written before closing' in first_file.read_text(encoding='utf-8')
	assert context.first_rupert_logger.logger_id is None
	try:
		context.first_rupert_logger.info('emitted after closing')
	except RuntimeError as error:
		assert 'closed' in str(error).lower()
	else:
		raise AssertionError('Expected logging after close to fail.')
	context.second_rupert_logger.info('second sink still active')
	assert 'second sink still active' in _read_log_file(context.second_log_file_path)
	assert 'emitted after closing' not in first_file.read_text(encoding='utf-8')


@given("Loguru is configured to roll logs based on time")
def step_given_loguru_configured_to_roll_logs_based_on_time(context):
	context.rolling_dir = tempfile.mkdtemp(prefix='rupert-logger-')
	context.add_cleanup(shutil.rmtree, context.rolling_dir)
	context.log_file_path = str(Path(context.rolling_dir) / 'timed.log')
	context.logger_config = _build_logger_config(
		context.log_file_path,
		level='INFO',
		rotation='5 seconds',
		retention='30 seconds',
	)


@when("we configure loguru to roll logs every 5 seconds")
def step_when_configure_roll_logs_every_5_seconds(context):
	context.rupert_logger = RupertLogger(context.logger_config)
	context.add_cleanup(context.rupert_logger.close)


@when("retentions is set to 30 seconds")
def step_when_retentions_is_set_to_30_seconds(context):
	context.logger_config['retention'] = '30 seconds'
	context.rupert_logger.reinit(context.logger_config)


@then("logs should be rolled every 5 seconds and old logs should be deleted after 30 seconds")
def step_then_logs_should_be_rolled_and_old_logs_deleted(context):
	context.rupert_logger.info('before-time-roll')
	time.sleep(6)
	context.rupert_logger.info('after-time-roll')

	log_files = list(Path(context.rolling_dir).glob('timed*.log'))
	assert len(log_files) > 1, 'Expected at least one rotated log file after 5 seconds.'
	active = Path(context.log_file_path)
	rotated = next(path for path in log_files if path != active)
	time.sleep(6)
	recent = Path(context.rolling_dir) / 'timed.recent.log'
	recent.write_text('recent rotated log', encoding='utf-8')
	now = time.time()
	os.utime(rotated, (now - 120, now - 120))
	os.utime(recent, (now - 5, now - 5))
	context.rupert_logger.info('after-retention-roll')
	assert not rotated.exists(), 'Expected the expired rotated log to be deleted.'
	assert recent.exists(), 'Expected a rotated log younger than 30 seconds to remain.'
	assert active.exists()
	assert 'after-retention-roll' in active.read_text(encoding='utf-8')


@when("retention runs with a fixed clock at the 30 second boundary")
def step_when_retention_runs_at_boundary(context):
	context.rupert_logger.reinit(dict(context.logger_config, retention='30 seconds'))
	context.rupert_logger.info('active log')
	fixed_now = 1700000000
	context.retention_files = {}
	for name, age in (('older', 31), ('boundary', 30), ('newer', 29)):
		path = Path(context.log_dir) / f'test.{name}.log'
		path.write_text(name, encoding='utf-8')
		os.utime(path, (fixed_now - age, fixed_now - age))
		context.retention_files[name] = path

	class FrozenDateTime(datetime.datetime):
		"""Clock used solely by Loguru's retention callback."""

		@classmethod
		def now(cls, tz=None):
			return cls.fromtimestamp(fixed_now, tz)

	with patch('loguru._file_sink.datetime', SimpleNamespace(datetime=FrozenDateTime)):
		context.rupert_logger.close()


@then("files at or beyond the boundary are removed and newer files remain")
def step_then_retention_boundary_is_enforced(context):
	assert not context.retention_files['older'].exists()
	assert not context.retention_files['boundary'].exists()
	assert context.retention_files['newer'].exists()
	assert Path(context.log_file_path).exists()

@given('Loguru is configured with minimum log level "{level}"')
def step_given_loguru_with_minimum_log_level(context, level):
	normalized_level = level.upper()
	assert normalized_level in _LOGURU_LEVELS, f'Unsupported loguru level: {level}'

	context.log_level = normalized_level
	context.log_file_path = _new_log_file()
	context.add_cleanup(Path(context.log_file_path).unlink)
	context.logger_config = _build_logger_config(context.log_file_path, level=normalized_level)
	context.rupert_logger = RupertLogger(context.logger_config)
	context.add_cleanup(context.rupert_logger.close)


@when('we emit one message at "{level}" level')
def step_when_emit_one_message_at_level(context, level):
	normalized_level = level.upper()
	assert normalized_level == context.log_level, 'Step level does not match configured sink level.'

	context.expected_message = f'{normalized_level} message should be written'
	getattr(context.rupert_logger, normalized_level.lower())(context.expected_message)


@then('the "{level}" message should be written to the file')
def step_then_level_message_written_to_file(context, level):
	normalized_level = level.upper()
	assert normalized_level == context.log_level, 'Step level does not match configured sink level.'

	output = _read_log_file(context.log_file_path)
	assert context.expected_message in output


@when('we emit one message below "{level}" and one at "{level}"')
def step_when_emit_below_and_at_level(context, level):
	normalized_level = level.upper()
	assert normalized_level == context.log_level, 'Step level does not match configured sink level.'

	lower_level = _level_below(normalized_level)
	context.filtered_message = f'{lower_level} message should be filtered out'
	context.allowed_message = f'{normalized_level} message should be written'

	getattr(context.rupert_logger, lower_level.lower())(context.filtered_message)
	getattr(context.rupert_logger, normalized_level.lower())(context.allowed_message)


@then('only the "{level}" message should be written')
def step_then_only_configured_level_message_written(context, level):
	normalized_level = level.upper()
	assert normalized_level == context.log_level, 'Step level does not match configured sink level.'

	output = _read_log_file(context.log_file_path)
	assert context.filtered_message not in output
	assert context.allowed_message in output
