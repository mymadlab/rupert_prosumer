# pylint: disable=missing-module-docstring,missing-function-docstring,not-callable,too-many-lines
"""Behave steps for prosumer logger integration."""

import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from unittest.mock import patch

from behave import given, then, when
from loguru._file_sink import FileSink
from rupert_logger import RupertLogger
from rupert_prosumer import (
    AdminInitializationCleanupError, RupertProsumer, RupertProsumerAdminClient,
)

def _new_log_file() -> str:
	with tempfile.NamedTemporaryFile(mode='w',
																	suffix='.log',
																	delete=False,
																	encoding='utf-8') as temp_file:
		return temp_file.name

def _read_log_file(file_path: str) -> str:
	return Path(file_path).read_text(encoding='utf-8')

def _copy_standalone_packages(site_packages: Path) -> None:
	repository_parent = Path(__file__).resolve().parents[3]
	for name in ('rupert_config', 'rupert_logger'):
		shutil.copytree(repository_parent / name / name, site_packages / name,
						ignore=shutil.ignore_patterns('__pycache__'))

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

@given("a logger with a temporary log directory")
def step_given_logger_with_temporary_directory(context):
	context.log_dir = tempfile.mkdtemp(prefix='rupert-logger-lifecycle-')
	context.add_cleanup(shutil.rmtree, context.log_dir)
	context.log_file_path = str(Path(context.log_dir) / 'test.log')
	context.logger_config = _build_logger_config(context.log_file_path, level='INFO')
	context.rupert_logger = RupertLogger(context.logger_config)
	context.add_cleanup(context.rupert_logger.close)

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
import importlib, importlib.util, pathlib, sys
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
client = importlib.import_module('rupert_prosumer.rupert_prosumer')
assert client.RupertLogger is standalone.RupertLogger
standalone_config = importlib.import_module('rupert_config')
assert client.RupertConfig is standalone_config.RupertConfig
assert not hasattr(package, 'RupertLogger') and not hasattr(package, 'RupertConfig')
assert importlib.util.find_spec('rupert_prosumer.rupert_logger') is None
assert importlib.util.find_spec('rupert_prosumer.rupert_config') is None
try:
    from rupert_prosumer import RupertLogger
except ImportError:
    pass
else:
    raise AssertionError('RupertLogger is still exported by the prosumer')
try:
    from rupert_prosumer import RupertConfig
except ImportError:
    pass
else:
    raise AssertionError('RupertConfig is still exported by the prosumer')
for name in ('rupert_prosumer.rupert_logger', 'rupert_prosumer.rupert_config'):
    try:
        importlib.import_module(name)
    except ModuleNotFoundError as error:
        assert error.name == name
    else:
        raise AssertionError(f'{name} is still importable')
config = {'log_file': log_path, 'level': 'INFO', 'rotation': None, 'retention': None}
first = standalone.RupertLogger(config)
try:
    try:
        second = client.RupertLogger(config)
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

@then("the prosumer uses standalone packages without compatibility aliases")
def step_then_prosumer_uses_standalone_packages(context):
	assert context.import_result.returncode == 0, context.import_result.stderr

@when("the package is imported from a copied installation")
def step_when_package_imported_from_copied_installation(context):
	repo = Path(__file__).resolve().parents[2]
	installed = Path(context.log_dir) / 'site-packages' / 'rupert_prosumer'
	installed.mkdir(parents=True)
	shutil.copy(repo / '__init__.py', installed / '__init__.py')
	shutil.copytree(repo / 'rupert_prosumer', installed / 'rupert_prosumer',
					ignore=shutil.ignore_patterns('__pycache__'))
	_copy_standalone_packages(installed.parent)
	script = """
import importlib, importlib.util, pathlib, sys
sys.path.insert(0, sys.argv[1])
import rupert_prosumer
import rupert_config, rupert_logger
assert pathlib.Path(rupert_config.__file__).is_relative_to(sys.argv[1])
assert pathlib.Path(rupert_logger.__file__).is_relative_to(sys.argv[1])
client = importlib.import_module('rupert_prosumer.rupert_prosumer')
assert client.RupertLogger is rupert_logger.RupertLogger
assert client.RupertConfig is rupert_config.RupertConfig
assert rupert_prosumer.RupertProsumer is client.RupertProsumer
assert not hasattr(rupert_prosumer, 'RupertLogger') and not hasattr(rupert_prosumer, 'RupertConfig')
assert importlib.util.find_spec('rupert_prosumer.rupert_logger') is None
assert importlib.util.find_spec('rupert_prosumer.rupert_config') is None
"""
	context.import_result = subprocess.run(
		[sys.executable, '-c', script, str(installed.parent)],
		cwd=context.log_dir, capture_output=True, text=True, check=False,
	)

@then("the installed package uses standalone dependencies and exposes its client")
def step_then_installed_package_exposes_apis(context):
	assert context.import_result.returncode == 0, context.import_result.stderr

@when('logger imports are exercised without Kafka in the "{layout}" layout')
def step_when_logger_imports_without_kafka(context, layout):
	repo = Path(__file__).resolve().parents[2]
	if layout == 'installation':
		installed = Path(context.log_dir) / 'site-packages' / 'rupert_prosumer'
		installed.mkdir(parents=True)
		shutil.copy(repo / '__init__.py', installed / '__init__.py')
		shutil.copytree(repo / 'rupert_prosumer', installed / 'rupert_prosumer',
						ignore=shutil.ignore_patterns('__pycache__'))
		_copy_standalone_packages(installed.parent)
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
importlib.import_module('rupert_config')
assert not hasattr(package, 'RupertLogger') and not hasattr(package, 'RupertConfig')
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
