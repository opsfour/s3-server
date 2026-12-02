<?php

declare(strict_types=1);

namespace OpsFour\S3Server\Tests\Unit\Http;

use Amp\Http\Server\Driver\Client;
use Amp\Http\Server\Request;
use League\Uri\Http;
use OpsFour\S3Server\Http\S3TransportErrorHandler;
use PHPUnit\Framework\TestCase;

final class S3TransportErrorHandlerTest extends TestCase
{
    public function test_body_limit_error_without_request_uses_s3_xml(): void
    {
        $response = (new S3TransportErrorHandler())->handleError(413, 'Payload too large');

        self::assertSame(400, $response->getStatus());
        self::assertSame('application/xml', $response->getHeader('content-type'));
        self::assertNotSame('', $response->getHeader('x-amz-request-id'));
        self::assertNotSame('', $response->getHeader('x-amz-id-2'));
        self::assertSame('AmazonS3', $response->getHeader('Server'));
        self::assertStringContainsString('<Code>EntityTooLarge</Code>', \Amp\ByteStream\buffer($response->getBody()));
    }

    public function test_management_path_keeps_transport_response_when_request_is_available(): void
    {
        $request = new Request(
            $this->createMock(Client::class),
            'POST',
            Http::new('http://127.0.0.1/.admin/credentials'),
        );

        $response = (new S3TransportErrorHandler())->handleError(413, 'Payload too large', $request);

        self::assertSame(413, $response->getStatus());
        self::assertSame('text/html; charset=utf-8', $response->getHeader('content-type'));
    }
}
