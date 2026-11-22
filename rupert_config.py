"""Compatibility alias for the canonical package configuration module."""

import sys
from importlib import import_module

sys.modules[__name__] = import_module('rupert_prosumer.rupert_config')
