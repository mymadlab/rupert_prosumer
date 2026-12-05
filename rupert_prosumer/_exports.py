"""Shared package exports for checkout and installed layouts."""

from importlib import import_module

_CLIENT_EXPORTS = {
	'RupertProsumer', 'RupertProsumerAdminClient', 'AdminInitializationCleanupError',
	'AdminInitializationError', 'ConfirmedDeliveryError',
}


def __getattr__(name: str):
	"""Load Kafka clients only when a client API is requested."""
	if name not in _CLIENT_EXPORTS:
		raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
	return getattr(import_module('.rupert_prosumer', __package__), name)

__all__ = ['__getattr__']
