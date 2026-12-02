#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${DYNAMODB_TEST_ENDPOINT:-}" ]]; then
    image=amazon/dynamodb-local:latest
    docker pull "$image"
    container=$(docker run --detach --publish 127.0.0.1::8000 "$image" \
        -jar DynamoDBLocal.jar -inMemory -sharedDb -disableTelemetry)
    trap 'docker rm --force "$container" >/dev/null' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    address=$(docker port "$container" 8000/tcp)
    export DYNAMODB_TEST_ENDPOINT="http://$address"
fi

php -r '
    require "vendor/autoload.php";
    \BaoPham\DynamoDb\Tests\DynamoDbTestTables::waitUntilReady();
'
vendor/bin/phpunit "$@"
