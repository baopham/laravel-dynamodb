<?php

namespace BaoPham\DynamoDb\Tests;

use Aws\DynamoDb\DynamoDbClient;
use Aws\DynamoDb\Exception\DynamoDbException;
use RuntimeException;

class DynamoDbTestTables
{
    private const THROUGHPUT = ['ReadCapacityUnits' => 1, 'WriteCapacityUnits' => 1];

    public static function clientConfig(): array
    {
        return [
            'version' => '2012-08-10',
            'credentials' => [
                'key' => 'dynamodblocal',
                'secret' => 'secret',
            ],
            'region' => 'us-east-1',
            'endpoint' => getenv('DYNAMODB_TEST_ENDPOINT') ?: 'http://127.0.0.1:8000',
            'retries' => 0,
            'http' => [
                'connect_timeout' => 1,
                'timeout' => 3,
            ],
        ];
    }

    public static function recreate(DynamoDbClient $client): void
    {
        foreach (self::definitions() as $definition) {
            $table = ['TableName' => $definition['TableName']];
            $wait = $table + ['@waiter' => ['delay' => 1, 'maxAttempts' => 10]];

            try {
                $client->deleteTable($table);
                $client->waitUntil('TableNotExists', $wait);
            } catch (DynamoDbException $exception) {
                if ($exception->getAwsErrorCode() !== 'ResourceNotFoundException') {
                    throw $exception;
                }
            }

            $client->createTable($definition);
            $client->waitUntil('TableExists', $wait);
        }
    }

    public static function waitUntilReady(): void
    {
        $client = new DynamoDbClient(self::clientConfig());
        $deadline = microtime(true) + 20;

        while (true) {
            try {
                $client->listTables(['Limit' => 1]);
                return;
            } catch (DynamoDbException $exception) {
                if ($exception->getStatusCode() !== null && $exception->getStatusCode() < 500) {
                    throw $exception;
                }
                if (microtime(true) >= $deadline) {
                    throw new RuntimeException(
                        'DynamoDB Local did not become ready at ' . $client->getEndpoint(),
                        0,
                        $exception
                    );
                }
                usleep(200000);
            }
        }
    }

    private static function definitions(): array
    {
        $id = ['AttributeName' => 'id', 'KeyType' => 'HASH'];
        $countIndex = [
            'IndexName' => 'count_index',
            'KeySchema' => [['AttributeName' => 'count', 'KeyType' => 'HASH']],
            'Projection' => ['ProjectionType' => 'ALL'],
            'ProvisionedThroughput' => self::THROUGHPUT,
        ];
        $attributes = [
            ['AttributeName' => 'id', 'AttributeType' => 'S'],
            ['AttributeName' => 'count', 'AttributeType' => 'N'],
        ];

        return [
            [
                'TableName' => 'test_model',
                'KeySchema' => [$id],
                'AttributeDefinitions' => $attributes,
                'GlobalSecondaryIndexes' => [$countIndex],
                'ProvisionedThroughput' => self::THROUGHPUT,
            ],
            [
                'TableName' => 'composite_test_model',
                'KeySchema' => [$id, ['AttributeName' => 'id2', 'KeyType' => 'RANGE']],
                'AttributeDefinitions' => array_merge($attributes, [
                    ['AttributeName' => 'id2', 'AttributeType' => 'S'],
                ]),
                'GlobalSecondaryIndexes' => [
                    $countIndex,
                    [
                        'IndexName' => 'id_count_index',
                        'KeySchema' => [$id, ['AttributeName' => 'count', 'KeyType' => 'RANGE']],
                        'Projection' => ['ProjectionType' => 'ALL'],
                        'ProvisionedThroughput' => self::THROUGHPUT,
                    ],
                ],
                'ProvisionedThroughput' => self::THROUGHPUT,
            ],
        ];
    }
}
