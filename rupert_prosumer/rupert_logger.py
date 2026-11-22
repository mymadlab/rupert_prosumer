"""
Description: Managers logging for rupert
"""
import os
import fnmatch
import glob
import stat
import sys
import unicodedata
from pathlib import Path
from string import Formatter
from threading import RLock, local
from uuid import uuid4
from loguru import logger
from beartype import beartype
from ._loguru_compat import (
	FileDateFormatter, RecoverableFileSink, open_regular_file, stop_file_sink, with_caller_patcher
)

_ownership_lock = RLock()
_owned_paths: dict[str, tuple[Path, bool]] = {}
_emission_context = local()


def _reject_callback_reentry() -> None:
	"""Reject wrapper operations from synchronous Loguru callbacks before locking."""
	if getattr(_emission_context, 'active', False):
		raise RuntimeError('RupertLogger operations are not allowed in Loguru callbacks')


class _OwnedFileSink:
	"""Keep the file sink reachable if Loguru removes its handler before stop fails."""

	def __init__(self) -> None:
		self.file_sink: RecoverableFileSink | None = None
		self.stop_started = False
		self.stop_finished = False
		self.stop_error: Exception | None = None
		self.write_count = 0
		self.__lock = RLock()

	def configure(self, path: str, config: dict, delay: bool) -> None:
		"""Create the underlying sink after the handler is registered."""
		with self.__lock:
			if self.stop_started:
				raise RuntimeError('Logger file sink was stopped during setup')
			self.file_sink = RecoverableFileSink(path, delay=delay, rotation=config['rotation'],
												retention=config['retention'], opener=open_regular_file)

	def write(self, message) -> None:
		"""Forward Loguru records to the file sink."""
		with self.__lock:
			if self.file_sink is None:
				raise RuntimeError('Logger file sink is not configured')
			self.file_sink.write(message)
			self.write_count += 1

	def stop(self) -> None:
		"""Stop the file sink, retaining it for a retry if shutdown fails."""
		with self.__lock:
			if self.stop_finished:
				return
			self.stop_started = True
			try:
				if self.file_sink is not None:
					stop_file_sink(self.file_sink)
			except Exception as error:
				self.stop_error = error
				raise
			self.stop_error = None
			self.stop_finished = True


class RupertLogger():  # pylint: disable=too-many-instance-attributes
	"""
		Description: Main class for initiating the logging
	"""
	@beartype
	def __init__(self, config: dict) -> None:
		"""
			Construct for RupertLogger class
			Responsible for:
				1. Initiating the logger with the provided configuration
		"""
		_reject_callback_reentry()
		self.__lock = RLock()
		self.__config = config.copy()
		self.__logger_token = uuid4().hex
		self.__logger = logger.bind(_rupert_logger_token=self.__logger_token)
		self.__logger_id: int | None = None
		self.__sink: _OwnedFileSink | None = None
		self.__cleanup_pending = False
		with _ownership_lock:
			path, dynamic, template = self.__ownership_path(self.__config)
			self.__check_ownership(path, dynamic)
			self.__validate_settings(self.__config, template)
			self.__minimum_level = self.__level_number(self.__config)
			self.__validate_log_file(template)
			self.__logger_id, self.__sink = self.__cfg_logger(self.__config, template)
			_owned_paths[self.__logger_token] = (path, dynamic)

	@property
	def logger_id(self) -> int | None:
		"""Return the tracked handler ID, not a live check for external removal."""
		return self.__logger_id

	@property
	def config(self) -> dict:
		"""Return a snapshot; use reinit() to change the active configuration."""
		_reject_callback_reentry()
		with self.__lock:
			return self.__config.copy()

	@beartype
	def reinit(self, config: dict) -> None:
		"""
			Method to reinitialize the logger with new configuration
		"""
		_reject_callback_reentry()
		with self.__lock:
			with _ownership_lock:
				if self.__cleanup_pending:
					raise RuntimeError('Logger cleanup is pending; retry close() before reinitializing')
				new_config = config.copy()
				path, dynamic, template = self.__ownership_path(new_config)
				self.__check_ownership(path, dynamic)
				self.__validate_settings(new_config, template)
				new_minimum_level = self.__level_number(new_config)
				self.__validate_log_file(template)
				if self.__sink is not None:
					self.__stop_sink()
				try:
					new_logger_id, new_sink = self.__cfg_logger(new_config, template, delay=True)
				except Exception:
					_owned_paths.pop(self.__logger_token, None)
					raise
				self.__config = new_config
				self.__minimum_level = new_minimum_level
				self.__logger_id = new_logger_id
				self.__sink = new_sink
				_owned_paths[self.__logger_token] = (path, dynamic)

	def close(self) -> None:
		"""Remove this instance's file sink, if it is active."""
		_reject_callback_reentry()
		with self.__lock:
			with _ownership_lock:
				if self.__sink is not None:
					self.__stop_sink()
					_owned_paths.pop(self.__logger_token, None)

	def __stop_sink(self) -> None:
		"""Keep ownership and a retryable sink when Loguru shutdown fails."""
		sink = self.__sink
		if sink is None:
			return
		try:
			if self.__logger_id is not None and not sink.stop_started:
				try:
					logger.remove(self.__logger_id)
				except ValueError as error:
					if sink.stop_error is error:
						raise
					sink.stop()
			else:
				sink.stop()
		except Exception as error:
			if sink.stop_started:
				self.__logger_id = None
			self.__cleanup_pending = True
			raise RuntimeError(f"Logger sink cleanup failed; retry close(): {error}") from error
		self.__logger_id = None
		self.__sink = None
		self.__cleanup_pending = False

	# Log level methods
	@beartype
	def trace(self, message: str) -> None:
		"""Logs a message with level TRACE."""
		self.__log('TRACE', message)

	@beartype
	def debug(self, message: str) -> None:
		"""Logs a message with level DEBUG."""
		self.__log('DEBUG', message)

	@beartype
	def info(self, message: str) -> None:
		"""Logs a message with level INFO."""
		self.__log('INFO', message)

	@beartype
	def success(self, message: str) -> None:
		"""Logs a message with level SUCCESS."""
		self.__log('SUCCESS', message)

	@beartype
	def warning(self, message: str) -> None:
		"""Logs a message with level WARNING."""
		self.__log('WARNING', message)

	@beartype
	def error(self, message: str) -> None:
		"""Logs a message with level ERROR."""
		self.__log('ERROR', message)

	@beartype
	def critical(self, message: str) -> None:
		"""Logs a message with level CRITICAL."""
		self.__log('CRITICAL', message)

	def __log(self, level: str, message: str) -> None:
		"""Apply the configured threshold before emitting to shared Loguru sinks."""
		_reject_callback_reentry()
		with self.__lock:
			try:
				if self.__cleanup_pending:
					raise RuntimeError('Logger cleanup is pending; retry close()')
				if self.__logger_id is None:
					raise RuntimeError('Logger is closed')
				sink = self.__sink
				if sink is None or sink.stop_started:
					raise RuntimeError('Logger file sink has been stopped; call close()')
				if logger.level(level).no >= self.__minimum_level:
					writes_before = sink.write_count
					# Beartype omits its method wrapper when Python runs with -O.
					depth = 2 + int(hasattr(getattr(RupertLogger, level.lower()), '__wrapped__'))
					frame = sys._getframe(depth)  # pylint: disable=protected-access
					filename = frame.f_code.co_filename
					function = frame.f_code.co_name
					module_name = frame.f_globals.get('__name__')
					line = frame.f_lineno
					del frame

					def patch_caller(record):
						name = os.path.basename(filename)
						record['file'] = type(record['file'])(name, filename)
						record['function'] = function
						record['line'] = line
						record['module'] = os.path.splitext(name)[0]
						record['name'] = module_name

					_emission_context.active = True
					try:
						with_caller_patcher(self.__logger, patch_caller).opt(depth=1).log(level, message)
					finally:
						_emission_context.active = False
					if sink.write_count == writes_before:
						raise RuntimeError('Logger file sink did not receive the record; call close()')
			except (KeyError, OSError, TypeError, ValueError, RuntimeError) as e:
				error = f"Error while logging {level} message: {e}"
				raise RuntimeError(error) from e

	@staticmethod
	def __level_number(config: dict) -> int:
		"""Resolve the validated sink threshold to an immutable number."""
		level = config['level']
		return logger.level(level).no if isinstance(level, str) else level

	def __validate_settings(self, config: dict, template: str) -> None:
		"""Validate Loguru options without opening files or running retention."""
		try:
			for option in ('rotation', 'retention'):
				if callable(config[option]):
					raise TypeError(f"Callable {option} policies are not supported")
			# A delayed sink with retention and no rotation runs retention when removed.
			for rotation, retention in ((config['rotation'], None), (1, config['retention'])):
				probe_id = logger.add(template, delay=True, rotation=rotation, retention=retention,
										level=config['level'], filter=lambda _record: False)
				logger.remove(probe_id)
		except (KeyError, TypeError, ValueError, OSError, RuntimeError) as e:
			message = f"Error in logger configuration: {e}"
			raise RuntimeError(message) from e

	def __validate_log_file(self, template: str) -> None:
		"""Check existing destinations without creating files or directories."""
		try:
			path = Path(template.format_map({'time': FileDateFormatter()})).resolve()
			if path.exists():
				if not stat.S_ISREG(path.stat().st_mode):
					raise OSError(f"Log destination is not a regular file: {path}")
				fd = open_regular_file(path, os.O_WRONLY | os.O_APPEND)
				os.close(fd)
			else:
				parent = path.parent
				while not parent.exists() and parent != parent.parent:
					parent = parent.parent
				if not parent.is_dir():
					raise NotADirectoryError(str(parent))
				if not os.access(parent, os.W_OK | os.X_OK):
					raise PermissionError(f"Cannot create log file under {parent}")
		except OSError as e:
			message = f"Error in logger configuration: {e}"
			raise RuntimeError(message) from e

	def __ownership_path(self, config: dict) -> tuple[Path, bool, str]:
		"""Normalize static paths and identify time-dependent Loguru paths."""
		try:
			template = str(self.__resolve_log_file_path(config))
			fields = [name for _, name, _, _ in Formatter().parse(template) if name is not None]
			template.format_map({'time': FileDateFormatter()})
			dynamic = bool(fields)
			if dynamic:
				if not os.path.isabs(template):
					cwd = str(Path.cwd()).replace('{', '{{').replace('}', '}}')
					template = os.path.normpath(os.path.join(cwd, template))
				path = Path(template)
			else:
				path = Path(template.format_map({})).resolve()
				template = str(path).replace('{', '{{').replace('}', '}}')
			return path, dynamic, template
		except (AttributeError, IndexError, KeyError, ValueError, TypeError, OSError) as e:
			message = f"Error in logger configuration: {e}"
			raise RuntimeError(message) from e

	def __check_ownership(self, path: Path, dynamic: bool) -> None:
		"""Reject process-local owners whose files or retention patterns overlap."""
		for token, (owned_path, owned_dynamic) in _owned_paths.items():
			if token == self.__logger_token:
				continue
			same_file = self.__ownership_key(str(path)) == self.__ownership_key(str(owned_path))
			if not dynamic and not owned_dynamic and not same_file:
				try:
					same_file = path.samefile(owned_path)
				except FileNotFoundError:
					pass
			if (dynamic or owned_dynamic or same_file
				or self.__matches_retention(path, owned_path)
				or self.__matches_retention(owned_path, path)):
				raise RuntimeError(f"Log file ownership already held: {owned_path}")

	@staticmethod
	def __ownership_key(path: str) -> str:
		"""Conservatively compare names across case and Unicode normalization rules."""
		return unicodedata.normalize('NFD', unicodedata.normalize('NFD', path).casefold())

	@staticmethod
	def __matches_retention(path: Path, sink_path: Path) -> bool:
		"""Match Loguru's static-file retention patterns against another active path."""
		sink = RupertLogger.__ownership_key(str(sink_path))
		candidate = RupertLogger.__ownership_key(str(path))
		root, extension = os.path.splitext(sink)
		patterns = [glob.escape(sink), glob.escape(sink) + '.*']
		if extension:
			patterns.extend([
				glob.escape(root) + '.*' + glob.escape(extension),
				glob.escape(root) + '.*' + glob.escape(extension) + '.*',
			])
		return any(fnmatch.fnmatchcase(candidate, pattern) for pattern in patterns)

	@beartype
	def __cfg_logger(self, config: dict, template: str,
					delay: bool = False) -> tuple[int, _OwnedFileSink]:
		"""
			Private method to configure the logger based on the provided configuration
		"""
		try:
			sink = _OwnedFileSink()
			logger_id = logger.add(sink,
							enqueue=False,
							catch=False,
							colorize=False,
							filter=self.__filter_log_record,
							level=config['level'])
			try:
				sink.configure(template, config, delay)
			except Exception:
				if not sink.stop_started:
					try:
						logger.remove(logger_id)
					except ValueError:
						if not sink.stop_started:
							raise
				raise
		except (KeyError, TypeError, ValueError, FileNotFoundError, PermissionError, IsADirectoryError,
					OSError, RuntimeError) as e:
			message = f"Error in logger configuration: {e}"
			raise RuntimeError(message) from e
		return logger_id, sink

	@beartype
	def __filter_log_record(self, record: dict) -> bool:
		"""Accept only records emitted through this RupertLogger instance."""
		return record['extra'].get('_rupert_logger_token') == self.__logger_token

	@beartype
	def __resolve_log_file_path(self, config: dict) -> Path:
		"""Resolve the configured log file path from file or directory settings."""
		log_file = config.get('log_file')
		if log_file:
			return Path(log_file).expanduser()

		log_directory = config.get('log_directory')
		if log_directory:
			return Path(log_directory).expanduser() / 'rupert.log'

		raise KeyError('log_file or log_directory')
