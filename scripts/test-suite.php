<?php

declare(strict_types=1);

if ($argc > 1) {
    fwrite(STDERR, "The batched test runner does not accept arguments; use vendor/bin/phpunit for targeted tests or options.\n");
    exit(2);
}

// Keep PHPUnit's configured limits and ordering while bounding process-wide
// class and mock metadata retained over the complete test-file inventory.
$root = dirname(__DIR__);
$configuration = $root . '/phpunit.xml';
$xml = simplexml_load_file($configuration);
if ($xml === false || ! isset($xml->testsuites)) {
    fwrite(STDERR, "Could not read PHPUnit test suites.\n");
    exit(1);
}

$files = [];
$seen = [];
foreach ($xml->testsuites->testsuite as $suite) {
    $suiteFiles = [];
    if (count($suite->exclude) > 0) {
        fwrite(STDERR, "Unsupported PHPUnit suite exclusion; update the batched runner.\n");
        exit(1);
    }
    foreach ($suite->directory as $entry) {
        $directory = $root . '/' . trim((string) $entry);
        $suffixes = isset($entry['suffix']) ? [(string) $entry['suffix']] : ['Test.php', '.phpt'];
        if (! is_dir($directory) || in_array('', $suffixes, true)) {
            fwrite(STDERR, "Invalid PHPUnit test directory or suffix: {$directory}\n");
            exit(1);
        }
        $iterator = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($directory, FilesystemIterator::SKIP_DOTS));
        foreach ($iterator as $item) {
            if ($item->isFile()) {
                foreach ($suffixes as $suffix) {
                    if (str_ends_with($item->getFilename(), $suffix)) {
                        $suiteFiles[] = $item->getPathname();
                        break;
                    }
                }
            }
        }
    }
    foreach ($suite->file as $entry) {
        $file = $root . '/' . trim((string) $entry);
        if (! is_file($file)) {
            fwrite(STDERR, "Missing PHPUnit test file: {$file}\n");
            exit(1);
        }
        $suiteFiles[] = $file;
    }
    sort($suiteFiles, SORT_STRING);
    foreach ($suiteFiles as $file) {
        if (isset($seen[$file])) {
            fwrite(STDERR, "Duplicate PHPUnit test file: {$file}\n");
            exit(1);
        }
        $seen[$file] = true;
        $files[] = $file;
    }
}
if ($files === []) {
    fwrite(STDERR, "No PHPUnit test files found.\n");
    exit(1);
}

$batches = array_chunk($files, 40);
foreach ($batches as $index => $batch) {
    fwrite(STDOUT, sprintf("PHPUnit batch %d/%d (%d files)\n", $index + 1, count($batches), count($batch)));
    $process = proc_open(
        [PHP_BINARY, $root . '/vendor/bin/phpunit', '--configuration=' . $configuration, '--fail-on-deprecation', '--display-skipped', ...$batch],
        [STDIN, ['pipe', 'w'], ['pipe', 'w']],
        $pipes,
        $root,
    );
    if (! is_resource($process)) {
        fwrite(STDERR, "Could not start PHPUnit.\n");
        exit(1);
    }
    $streams = [1 => $pipes[1], 2 => $pipes[2]];
    foreach ($streams as $stream) {
        stream_set_blocking($stream, false);
    }
    while ($streams !== []) {
        $read = array_values($streams);
        $write = [];
        $except = [];
        if (stream_select($read, $write, $except, 1) === false) {
            fwrite(STDERR, "Could not read PHPUnit output.\n");
            exit(1);
        }
        foreach ($read as $stream) {
            $descriptor = $stream === $pipes[1] ? 1 : 2;
            $chunk = fread($stream, 8192);
            if ($chunk !== false && $chunk !== '') {
                fwrite($descriptor === 1 ? STDOUT : STDERR, $chunk);
            }
            if (feof($stream)) {
                fclose($stream);
                unset($streams[$descriptor]);
            }
        }
    }
    $status = proc_close($process);
    if ($status !== 0) {
        exit($status > 0 ? $status : 1);
    }
}
fwrite(STDOUT, sprintf("All %d PHPUnit test files passed in %d batches.\n", count($files), count($batches)));
