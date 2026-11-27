Feature: Kafka Admin Client, Producer, and Consumer Functionality

	@broker_integration
	Scenario: Broker smoke test to create topics
		Given a Kafka admin client is set up
		When we create a new topic
		Then the topic should be successfully created in the Kafka cluster
	
	@broker_integration
	Scenario: Broker smoke test to delete topics
		Given a Kafka admin client is set up
		When we delete an existing topic
		Then the topic should be successfully deleted from the Kafka cluster

	@broker_integration
	Scenario: Broker smoke test can list topics
		Given a Kafka admin client is set up
		When we list the Kafka topics
		Then we should receive a dictionary of topics

	@broker_integration
	Scenario: Broker smoke test can send and receive messages
		Given a Kafka producer and consumer are set up
		When the producer sends a message to a topic
		Then the consumer should receive the message from the topic

	Scenario: Consumer delivers failed records to the dead-letter topic before committing
		Then the production consumer safely handles processing and delivery failures

	Scenario: Consumer counts failures without advancing failed offsets
		Then the production consumer counts consecutive failures correctly

	Scenario: A dead-letter delivery failure cannot advance offsets
		Then exhausted dead-letter retries leave the event uncommitted

	Scenario: An offset commit failure cannot advance to another event
		Then exhausted commit retries stop without polling another event

	Scenario: Consumer rejects unsafe offset settings and missing DLQ
		Then the production consumer rejects unsafe delivery configuration

	Scenario: Consumer commits successful processing and resets error counts
		Then successful production processing commits and resets the failure count

	Scenario: Repeated processing failures reach the limit after dead-lettering
		Then the production consumer counts repeated processing failures

	Scenario: Producer reports errors after confirmed delivery distinctly
		Then the production producer distinguishes confirmed delivery from failure

	Scenario: Producer success log includes Kafka server and topic
		Then the producer success log includes the server and topic

	Scenario: Reload rejects invalid sensitive logging configuration atomically
		Then invalid reload leaves the production prosumer configuration unchanged

	Scenario: Drain CLI consumes messages without a logger
		Then the drain CLI drains and closes a mocked consumer

	Scenario: Topic initialization does not print credentials
		Then the topic initializer does not print the configuration

	Scenario: Production admin APIs create list and delete topics
		Then the production admin APIs use the Kafka clients

	Scenario: Producer configurations enforce all replica acknowledgements
		Then unsafe producer acknowledgements are rejected before sending or consuming

	Scenario: Cancellation after delivery preserves the confirmed outcome
		Then cancellation at post-delivery awaits is reported as confirmed delivery

	Scenario: Handler errors are logged without sensitive details by default
		Then processing error logs honor the explicit sensitive-error opt-in

	Scenario: Failure tracebacks do not expose handler exception text
		Then formatted failure tracebacks honor sensitive-error logging settings

	Scenario: Topic arguments cannot redirect log file paths
		Then unsafe topic arguments are rejected before creating loggers or Kafka clients

	Scenario: A listener can restart but cannot run concurrently
		Then sequential listener runs work and overlapping runs are rejected

	Scenario: Consumer subscription logs the Kafka server and topic
		Then the consumer subscription success log includes the server and topic

	Scenario: Drainer waits for assignment and bounds Kafka failures
		Then the drainer handles assignment delays timeouts and Kafka errors

	Scenario: Drainer requires stable ownership of every partition
		Then the drainer rejects partial assignments and partition revocation

	@broker_integration
	Scenario: Production APIs deliver and commit a dead-lettered event
		Then the broker receives the production dead-letter record and source offset
