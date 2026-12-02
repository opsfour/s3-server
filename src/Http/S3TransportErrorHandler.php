<?php

declare(strict_types=1);

namespace OpsFour\S3Server\Http;

use Amp\Http\Server\DefaultErrorHandler;
use Amp\Http\Server\ErrorHandler;
use Amp\Http\Server\Request;
use Amp\Http\Server\Response;
use OpsFour\S3Server\Xml\ErrorResponseBuilder;

/** Keeps transport body-limit errors on the S3 error wire contract. */
final class S3TransportErrorHandler implements ErrorHandler
{
    private readonly DefaultErrorHandler $default;

    public function __construct()
    {
        $this->default = new DefaultErrorHandler();
    }

    public function handleError(int $status, ?string $reason = null, ?Request $request = null): Response
    {
        // Amp clears the Request reference before reading its body. A driver
        // body-limit error can therefore arrive without a route to classify.
        if ($status !== 413 || ($request !== null && self::isManagementPath($request->getUri()->getPath()))) {
            return $this->default->handleError($status, $reason, $request);
        }

        $requestId = $request?->hasAttribute('requestId') ? $request->getAttribute('requestId') : null;
        if (! is_string($requestId) || $requestId === '') {
            $requestId = bin2hex(random_bytes(16));
        }
        $hostId = $request?->hasAttribute('amzId2') ? $request->getAttribute('amzId2') : null;
        if (! is_string($hostId) || $hostId === '') {
            $hostId = base64_encode(random_bytes(36));
        }
        $body = ErrorResponseBuilder::build(
            'EntityTooLarge',
            'Request body exceeds the configured limit.',
            $request?->getUri()->getPath() ?? '',
            $requestId,
            $hostId,
        );

        return new Response(
            status: 400,
            headers: [
                'content-type' => 'application/xml',
                'x-amz-request-id' => $requestId,
                'x-amz-id-2' => $hostId,
                'Server' => 'AmazonS3',
            ],
            body: $request?->getMethod() === 'HEAD' ? '' : $body,
        );
    }

    private static function isManagementPath(string $path): bool
    {
        for ($i = 0; $i < 4; ++$i) {
            $decoded = rawurldecode($path);
            if ($decoded === $path) {
                break;
            }
            $path = $decoded;
        }

        foreach (['/.live', '/.health', '/.metrics', '/.admin'] as $prefix) {
            if ($path === $prefix || str_starts_with($path, $prefix . '/')) {
                return true;
            }
        }

        return false;
    }
}
