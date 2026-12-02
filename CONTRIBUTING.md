Contribution Guide
==================

Thank you for considering contributing to this library. Please make sure your code follows the PSR-2 coding standard and the PSR-4 autoloading standard before sending a pull request.

Test
----

With Docker running, install the PHP dependencies and run the test suite.

```bash
composer install
composer test
```

The test command pulls `amazon/dynamodb-local:latest` and starts it in memory on a
temporary loopback port with telemetry disabled. The model tests recreate their
tables before each test, and the command removes the container when PHPUnit exits.

To use a dedicated DynamoDB Local instance you started yourself, set
`DYNAMODB_TEST_ENDPOINT`. The tests delete and recreate the `test_model` and
`composite_test_model` tables on that instance. Give each concurrent run its own
instance. Pass `-disableTelemetry` when starting it to avoid generating
`dynamodb-local-metadata.json`.

```bash
DYNAMODB_TEST_ENDPOINT=http://127.0.0.1:8000 composer test
```

To run the facade tests by themselves, use `vendor/bin/phpunit tests/Facades`.
