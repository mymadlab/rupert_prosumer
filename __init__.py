"""Compatibility package for source trees installed as a package directory."""

from pathlib import Path
from typing import TYPE_CHECKING

__path__ = [str(Path(__file__).parent / 'rupert_prosumer')]

from ._exports import RupertConfig, RupertLogger, __getattr__  # pylint: disable=wrong-import-position,import-error

if TYPE_CHECKING:
	from .rupert_prosumer import (  # pylint: disable=import-error
		AdminInitializationCleanupError, AdminInitializationError, ConfirmedDeliveryError, RupertProsumer,
		RupertProsumerAdminClient
	)

__all__ = [
	'RupertProsumer', 'RupertProsumerAdminClient', 'AdminInitializationCleanupError',
	'AdminInitializationError', 'ConfirmedDeliveryError', 'RupertConfig', 'RupertLogger',
]
