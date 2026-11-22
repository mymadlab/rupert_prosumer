"""Behave integration-test selection."""
import os


def before_scenario(_context, scenario):
	"""Only run broker smoke tests when an integration broker is configured."""
	if 'broker_integration' in scenario.effective_tags and not os.getenv('kafka_boostrap_servers'):
		scenario.skip('Set kafka_boostrap_servers to run broker integration tests')
