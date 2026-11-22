"""Loguru 0.7.3 file-sink compatibility boundary."""

import glob
import datetime
import os
import stat
from dataclasses import dataclass

from loguru import __version__

if __version__ != '0.7.3':
	raise ImportError(f'RupertLogger requires Loguru 0.7.3; found {__version__}')

from loguru._file_sink import FileDateFormatter, FileSink  # pylint: disable=wrong-import-position
from loguru import _file_sink as loguru_file_sink  # pylint: disable=wrong-import-position

__all__ = [
	'FileDateFormatter', 'RecoverableFileSink', 'open_regular_file', 'stop_file_sink',
	'with_caller_patcher',
]


class _CallerPatchingCore:
	"""Delegate to Loguru's live core, applying caller metadata before its patcher."""

	def __init__(self, core, patcher):
		self.__core = core
		self.__patcher = patcher

	def __getattr__(self, name):
		return getattr(self.__core, name)

	@property
	def patcher(self):
		"""Apply caller metadata before the current global patcher."""
		def patch(record):
			self.__patcher(record)
			global_patcher = self.__core.patcher
			if global_patcher is not None:
				global_patcher(record)
		return patch


def with_caller_patcher(bound_logger, patcher):
	"""Build an emission-only logger that shares the live Loguru core."""
	core = bound_logger._core  # pylint: disable=protected-access
	options = bound_logger._options  # pylint: disable=protected-access
	return bound_logger.__class__(_CallerPatchingCore(core, patcher), *options)


@dataclass
class _RotationState:
	old_path: str
	stage: str = 'close'
	new_path: str = ''
	renamed_path: str | None = None


class RecoverableFileSink(FileSink):
	"""Resume an interrupted Loguru rotation before writing or stopping."""

	def __init__(self, *args, **kwargs):
		super().__init__(*args, **kwargs)
		self.__rotation: _RotationState | None = None

	def __resume_rotation(self):  # pylint: disable=too-many-branches
		state = self.__rotation
		if state is None:
			return
		if state.stage == 'close':
			if self._file is not None:
				if self._file.closed:
					self._file = None
					self._file_path = None
				else:
					self._close_file()
			state.stage = 'path'
		if state.stage == 'path':
			state.new_path = self._create_path()
			state.stage = 'directory'
		if state.stage == 'directory':
			self._create_dirs(state.new_path)
			state.stage = 'rename'
		if state.stage == 'rename':
			if state.new_path == state.old_path:
				if state.renamed_path is None:
					creation_time = loguru_file_sink.get_ctime(state.old_path)
					root, extension = os.path.splitext(state.old_path)
					state.renamed_path = loguru_file_sink.generate_rename_path(
						root, extension, creation_time
					)
				os.rename(state.old_path, state.renamed_path)
				state.old_path = state.renamed_path
			state.stage = 'compression'
		if state.stage == 'compression':
			if self._compression_function is not None:
				self._compression_function(state.old_path)
			state.stage = 'retention'
		if state.stage == 'retention':
			if self._retention_function is not None:
				logs = {
					path for pattern in self._glob_patterns
					for path in glob.glob(pattern) if os.path.isfile(path)
				}
				self._retention_function(list(logs))
			state.stage = 'open'
		if state.stage == 'open':
			self._create_file(state.new_path)
			state.stage = 'timestamp'
		if state.stage == 'timestamp':
			loguru_file_sink.set_ctime(state.new_path, datetime.datetime.now().timestamp())
			self.__rotation = None

	def _terminate_file(self, *, is_rotating=False):
		if not is_rotating:
			super()._terminate_file(is_rotating=False)
			return
		if self._file_path is None:
			raise RuntimeError('Cannot rotate a file without an active path')
		self.__rotation = _RotationState(self._file_path)
		self.__resume_rotation()

	def write(self, message):
		rotation_pending = self.__rotation is not None
		self.__resume_rotation()
		if rotation_pending:
			if self._file is None:
				raise RuntimeError('Rotation completed without an active file')
			self._file.write(message)
		else:
			super().write(message)

	def stop(self):
		self.__resume_rotation()
		super().stop()


def open_regular_file(path: str | os.PathLike, flags: int) -> int:
	"""Open without waiting on FIFOs and return only regular-file descriptors."""
	fd = os.open(path, flags | getattr(os, 'O_NONBLOCK', 0), 0o666)
	try:
		if not stat.S_ISREG(os.fstat(fd).st_mode):
			raise OSError(f'Log destination is not a regular file: {path}')
	except BaseException:
		os.close(fd)
		raise
	return fd


def stop_file_sink(sink: FileSink) -> None:
	"""Retry a stop whose file close raised after closing the stream."""
	file = sink._file  # pylint: disable=protected-access
	if file is not None and file.closed:
		sink._file = None  # pylint: disable=protected-access
		sink._file_path = None  # pylint: disable=protected-access
	sink.stop()
