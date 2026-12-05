Feature: Prosumer logger integration

	Scenario Outline: Prosumer uses standalone logger and configuration packages
		Given a temporary directory for competing logger instances
		When the "<order>" import order is exercised with "<path_order>" and "<working_directory>"
		Then the prosumer uses standalone packages without compatibility aliases

		Examples:
			| order            | path_order   | working_directory |
			| standalone-first | parent-first | temporary         |
			| package-first    | parent-first | temporary         |
			| standalone-first | repo-first   | temporary         |
			| package-first    | repo-first   | temporary         |
			| standalone-first | parent-first | repository        |
			| package-first    | parent-first | repository        |
			| standalone-first | repo-first   | repository        |
			| package-first    | repo-first   | repository        |
			| standalone-first | parent-first | parent            |
			| package-first    | parent-first | parent            |
			| standalone-first | repo-first   | parent            |
			| package-first    | repo-first   | parent            |


	Scenario: The installed source layout exposes the canonical package
		Given a temporary directory for competing logger instances
		When the package is imported from a copied installation
		Then the installed package uses standalone dependencies and exposes its client


	Scenario Outline: Logger imports do not require Kafka
		Given a temporary directory for competing logger instances
		When logger imports are exercised without Kafka in the "<layout>" layout
		Then the logger works and requesting a Kafka client reports the missing dependency

		Examples:
			| layout       |
			| checkout     |
			| parent       |
			| installation |


	Scenario Outline: Close the consumer logger on exit
		Given a prosumer with a temporary logger
		When the consumer exits with "<outcome>"
		Then its logger is closed and the consumer resources are released

		Examples:
			| outcome       |
			| normal        |
			| setup failure |
			| loop failure  |


	Scenario: Reuse the consumer logger when its destination is unchanged
		Given a prosumer with a temporary logger
		When the consumer starts with its current log destination
		Then its logger is closed and the consumer resources are released


	Scenario: Stop signals shutdown even if logging fails
		Given a prosumer with a temporary logger
		When shutdown logging fails
		Then shutdown is still signaled


	Scenario: Closing a prosumer preserves other loggers
		Given a prosumer with a temporary logger and another logger
		When the prosumer is closed twice
		Then its logger is closed and the other logger can still write


	Scenario Outline: Close the admin client logger
		Given an admin client configuration with a temporary logger
		When the admin client has "<outcome>"
		Then its logger is closed

		Examples:
			| outcome             |
			| a successful close  |
			| an initialization failure |


	Scenario: Recover the logger if admin initialization and cleanup both fail
		Given an admin client configuration with a temporary logger
		When admin initialization and logger cleanup both fail
		Then the error exposes both failures and a retryable logger


	Scenario Outline: Preserve admin setup and reporting failures
		Given an admin client configuration with a temporary logger
		When admin setup and error reporting fail with cleanup "<cleanup>"
		Then the setup and reporting failures are preserved with cleanup "<cleanup>"

		Examples:
			| cleanup |
			| succeeds |
			| fails    |

