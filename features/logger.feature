Feature: Rupert Logger

	Scenario: Writing log messages to a file
		Given Loguru is configured to write log messages to a file
		When we configure loguru to write to the file
		Then messages should be written to the file when emitted

	Scenario Outline: Created and rotated logs respect the process umask
		Given a temporary directory for competing logger instances
		When logs are created and rotated in a subprocess with umask "<umask>"
		Then the initial, rotated and replacement files have mode "<mode>"

		Examples:
			| umask | mode |
			| 022   | 644  |
			| 077   | 600  |

	Scenario: Retention removes files at the exact age threshold
		Given a logger with a temporary log directory
		When retention runs with a fixed clock at the 30 second boundary
		Then files at or beyond the boundary are removed and newer files remain

	Scenario: Keep log messages in the owning logger's file
		Given two logger instances are configured with separate log files
		When each logger instance emits a message
		Then each message should appear only in its owning log file

	Scenario: Closing one logger leaves the other logger active
		Given two logger instances are configured with separate log files
		When the first logger emits a message and is closed twice
		Then the first sink should be closed and the second sink should still write

	Scenario Outline: The owned sink ID cannot be replaced
		Given a temporary directory for competing logger instances
		When an attempt to assign "<value>" to the sink ID precedes "<operation>" in a bounded subprocess
		Then the sink ID remains protected and both destinations are handled correctly

		Examples:
			| value | operation |
			| none  | close     |
			| other | close     |
			| none  | reinit    |
			| other | reinit    |

	Scenario Outline: Reject shared sink re-entry before acquiring another logger's lock
		Given a temporary directory for competing logger instances
		When a shared sink attempts "<operation>" on a concurrently logging instance in a bounded subprocess
		Then callback re-entry is rejected and both logging threads finish

		Examples:
			| operation |
			| close     |
			| reinit    |
			| log       |
			| config    |
			| construct |

	Scenario: Reject invalid reconfiguration without changing the active sink
		Given Loguru is configured to write log messages to a file
		When we configure loguru to write to the file
		And we try to reconfigure it with an invalid log level
		Then the previous settings and file sink should still be active

	Scenario: File write errors reach the caller
		Given a logger with a temporary log directory
		When the file sink fails while writing a message
		Then the logging call should report the write error

	Scenario Outline: Retry retention after a failed rotation
		Given a logger with a temporary log directory
		When retention fails during rotation and remains unavailable for a subsequent "<operation>"
		Then retrying "<operation>" runs retention without another rotation

		Examples:
			| operation |
			| log       |
			| close     |
			| reinit    |

	Scenario: An oversized retry does not rotate away the preceding archive
		Given a logger with a temporary log directory
		When an oversized record is retried after an interrupted size rotation
		Then the prior archive and retried record are both retained

	Scenario Outline: Global patchers redact using caller metadata
		Given a temporary directory for competing logger instances
		When a global caller-specific redaction patcher runs with "<activation>" caller activation
		Then both sinks receive only redacted records with caller metadata

		Examples:
			| activation |
			| enabled    |
			| disabled   |

	Scenario Outline: Resume interrupted timed rotation
		Given a logger with a temporary log directory
		When timed rotation fails at "<phase>" before "<operation>"
		Then the interrupted rotation is completed before "<operation>" succeeds

		Examples:
			| phase     | operation |
			| close     | log       |
			| partial   | log       |
			| path      | log       |
			| directory | log       |
			| rename    | log       |
			| glob      | log       |
			| retention | log       |
			| open      | log       |
			| timestamp | log       |
			| rename    | close     |
			| rename    | reinit    |

	Scenario Outline: Caller activation does not suppress Rupert logs
		Given a temporary directory for competing logger instances
		When a caller module is "<activation>" with "<optimization>" Python before and after logger reconfiguration
		Then Rupert logs reach both the file and shared sink with caller metadata

		Examples:
			| activation | optimization |
			| enabled    | normal       |
			| disabled   | normal       |
			| enabled    | optimized    |
			| disabled   | optimized    |

	Scenario Outline: Log records identify the application caller
		Given a logger with a temporary log directory
		When an application function emits a "<level>" record
		Then the file and shared sink identify the application function and call line

		Examples:
			| level    |
			| trace    |
			| debug    |
			| info     |
			| success  |
			| warning  |
			| error    |
			| critical |

	Scenario Outline: Caller attribution works with interpreter optimization
		Given a temporary directory for competing logger instances
		When caller attribution is checked with optimization "<optimization>" in a subprocess
		Then all log levels identify their application caller

		Examples:
			| optimization |
			| normal       |
			| optimized    |

	Scenario Outline: Errors remain visible when stdout is broken
		Given a logger with a temporary log directory
		When "<failure>" fails while stdout is unavailable
		Then the original "<failure>" error is reported with its cause
		And the original logger remains usable

		Examples:
			| failure       |
			| write         |
			| settings      |
			| destination   |
			| path          |
			| sink setup    |

	Scenario Outline: Callable file policies cannot re-enter logger lifecycle methods
		Given a temporary directory for competing logger instances
		When a callable "<policy>" policy attempts "<operation>" during "<setup>" in a bounded subprocess
		Then the policy is rejected without running the callback or disrupting the active logger

		Examples:
			| policy    | operation | setup         |
			| retention | close     | construction  |
			| retention | reinit    | construction  |
			| retention | close     | reconfigure   |
			| retention | reinit    | reconfigure   |
			| rotation  | close     | construction  |
			| rotation  | reinit    | construction  |
			| rotation  | close     | reconfigure   |
			| rotation  | reinit    | reconfigure   |

	Scenario: The configured level applies to shared sinks after reconfiguration
		Given a logger with a temporary log directory and a shared sink
		When messages are logged before and after changing the minimum level
		Then the shared sink receives only messages allowed by each configured level

	Scenario: Configuration snapshots cannot alter the active threshold
		Given a logger with a temporary log directory and a shared sink
		When the original and exposed logger configurations are modified
		Then the shared sink uses only levels set by successful reconfiguration

	Scenario: Reconfigure the same file after retention expires it
		Given a logger with an expired log file and retention enabled
		When the logger is reconfigured with the same file and writes a message
		Then the message is visible at the configured path

	Scenario Outline: Relative destinations remain anchored after the working directory changes
		Given a logger with a temporary log directory
		When the logger is reconfigured with relative destination "<destination>" and the working directory changes
		Then the message is written only under the original working directory

		Examples:
			| destination       |
			| relative.log      |
			| time-{time}.log   |
			| name-{{tag}}.log  |

	Scenario Outline: Recover from a sink shutdown failure
		Given a logger with a temporary log directory
		When "<operation>" encounters a "<failure>" failure while stopping its sink
		Then the logger rejects logging and retains its previous destination
		And retrying close releases the destination after cleanup succeeds

		Examples:
			| operation     | failure   |
			| close         | flush     |
			| close         | partial close |
			| close         | retention |
			| close         | remove    |
			| reconfigure   | flush     |
			| reconfigure   | partial close |
			| reconfigure   | retention |
			| reconfigure   | remove    |

	Scenario: Retention still runs after a partially failed file close
		Given a logger with a temporary log directory
		When the file closes but reports an error before retention runs
		Then retrying close runs retention and releases the destination

	Scenario Outline: Detect external removal of the owned Loguru sink
		Given a logger with a temporary log directory
		When the owned sink is externally removed with "<outcome>"
		Then logging is rejected and the owned destination remains reserved
		And retrying close releases the destination after cleanup succeeds

		Examples:
			| outcome |
			| success |
			| failure |

	Scenario: Detect removal racing with a logging call
		Given a logger with a temporary log directory
		When the owned sink is removed immediately before a record is emitted
		Then the logging call reports the missing sink and close releases the destination

	Scenario: Reject removal racing with sink setup
		Given a temporary directory for competing logger instances
		When the owned sink is externally removed before setup completes
		Then logger construction fails without reserving or creating its destination

	Scenario: A closed logger does not emit to shared sinks
		Given a logger with a temporary log directory and a shared sink
		When the logger is closed and logging is attempted at different levels
		Then both logging calls fail and the shared sink receives no messages

	Scenario: Replacement registration fails after the previous sink stops
		Given a logger with a temporary log directory
		When the replacement sink cannot be registered
		Then the logger is closed and both destinations are available for reuse

	Scenario: Relative retention remains anchored after the working directory changes
		Given a logger with a temporary log directory
		When a logger with relative retention is closed from another working directory
		Then retention only removes the expired file from its original directory

	Scenario Outline: Serialize logger operations with reconfiguration
		Given a logger with a temporary log directory
		When reconfiguration is paused while a concurrent "<operation>" is attempted
		Then the "<operation>" waits for reconfiguration and uses the replacement sink

		Examples:
			| operation |
			| log       |
			| close     |

	Scenario: Reject an unopenable replacement file
		Given a logger with a temporary log directory
		When we try to reconfigure it with a directory as the file
		Then the previous settings and file sink should still be active

	Scenario Outline: Reject a FIFO replacement without blocking
		Given a temporary directory for competing logger instances
		When reconfiguration encounters a FIFO "<timing>" in a bounded subprocess
		Then the FIFO is rejected and the original sink remains usable

		Examples:
			| timing      |
			| before      |
			| during open |
			| during open no reader |

	Scenario: Reject a FIFO during logger construction without blocking
		Given a temporary directory for competing logger instances
		When reconfiguration encounters a FIFO "construction" in a bounded subprocess
		Then the FIFO is rejected and the original sink remains usable

	Scenario Outline: Reject a FIFO substituted at the actual sink open
		Given a temporary directory for competing logger instances
		When a FIFO is substituted at the "<operation>" sink open with "<reader>" in a bounded subprocess
		Then the sink reports the FIFO failure without blocking

		Examples:
			| operation    | reader    |
			| construction | no reader |
			| construction | reader    |
			| delayed      | no reader |
			| delayed      | reader    |
			| rotation     | no reader |
			| rotation     | reader    |

	Scenario Outline: Invalid settings do not create a replacement destination
		Given a logger with a temporary log directory
		When we reconfigure with an invalid "<setting>" and nonexistent destination "<filename>"
		Then the previous settings and file sink should still be active
		And the replacement directory should not exist

		Examples:
			| setting   | filename        |
			| level     | test.log        |
			| rotation  | test.log        |
			| retention | test.log        |
			| level     | test-{time}.log |

	Scenario Outline: Reject a second owner of a log file
		Given a logger with a temporary log directory
		When another logger attempts to use the "<alias>" destination
		Then the second logger is rejected and the original sink remains usable
		And the destination can be claimed after the original logger closes

		Examples:
			| alias    |
			| same     |
			| symlink  |
			| hardlink |
			| rotation |

	Scenario: Reject reconfiguration to another logger's file
		Given two logger instances are configured with separate log files
		When the first logger attempts to reconfigure to the second logger's file
		Then both original sinks remain usable

	Scenario Outline: Reject case and Unicode aliases of a delayed destination
		Given a logger with a temporary log directory
		When the logger reserves a nonexistent destination and another claims its "<alias>" alias
		Then the alias is rejected and the delayed owner can still write

		Examples:
			| alias             |
			| case              |
			| rotation          |
			| unicode           |
			| directory case    |

	Scenario: Dynamic log paths require exclusive process-local ownership
		Given a logger with a temporary log directory
		When a logger attempts to claim a dynamic log path
		Then the dynamic path is rejected until the original logger closes
		And the dynamic logger prevents another logger from claiming a static path

	Scenario: Concurrent claims of a log file have exactly one owner
		Given a temporary directory for competing logger instances
		When two threads simultaneously claim the same destination
		Then exactly one logger owns the destination and can write

	Scenario: A rejected logger configuration does not reserve the destination
		Given a temporary directory for competing logger instances
		When logger creation is rejected because of an invalid level
		Then a valid logger can claim that destination

	Scenario Outline: Mixed imports share logger ownership
		Given a temporary directory for competing logger instances
		When the "<order>" import order is exercised with "<path_order>" and "<working_directory>"
		Then both import routes use the same logger and ownership registry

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
		Then the installed package exposes its logger and client

	Scenario Outline: Logger imports do not require Kafka
		Given a temporary directory for competing logger instances
		When logger imports are exercised without Kafka in the "<layout>" layout
		Then the logger works and requesting a Kafka client reports the missing dependency

		Examples:
			| layout       |
			| checkout     |
			| parent       |
			| installation |

	Scenario: An unvalidated Loguru version is rejected explicitly
		Given a temporary directory for competing logger instances
		When the package is imported with an unsupported Loguru version
		Then the package reports the required Loguru version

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

	Scenario: Rolling logs based on time
		Given Loguru is configured to roll logs based on time
		When we configure loguru to roll logs every 5 seconds
		And retentions is set to 30 seconds
		Then logs should be rolled every 5 seconds and old logs should be deleted after 30 seconds

	Scenario Outline: Set each built-in log level as the minimum sink threshold
		Given Loguru is configured with minimum log level "<level>"
		When we emit one message at "<level>" level
		Then the "<level>" message should be written to the file

		Examples:
			| level    |
			| TRACE    |
			| DEBUG    |
			| INFO     |
			| SUCCESS  |
			| WARNING  |
			| ERROR    |
			| CRITICAL |

	Scenario Outline: Filter out messages below the configured minimum level
		Given Loguru is configured with minimum log level "<level>"
		When we emit one message below "<level>" and one at "<level>"
		Then only the "<level>" message should be written

		Examples:
			| level    |
			| DEBUG    |
			| INFO     |
			| SUCCESS  |
			| WARNING  |
			| ERROR    |
			| CRITICAL |
