<?php

use phasync\Net\Dns;
use phasync\Net\DnsRecordType;


/**
 * Tests that resolve a real name need the network: skip, with the reason, when the system's own
 * resolver cannot resolve it either (a CI runner's resolver hiccup is not a bug of Dns). When
 * the system resolves it and Dns does not, the test still fails.
 */
function needsDns(): void
{
    \set_error_handler(static fn () => true); // the probe's own warnings are not the test's
    try {
        for ($try = 0; $try < 3; ++$try) {
            if (\checkdnsrr('google.com', 'A')) {
                return;
            }
            \usleep(200000);
        }
    } finally {
        \restore_error_handler();
    }
    test()->markTestSkipped('needs DNS: the system resolver cannot resolve google.com');
}

test('Dns resolves localhost from hosts file', function () {
    Dns::clearCache();
    $ip = Dns::resolve('localhost');
    expect($ip)->toBe('127.0.0.1');
});

test('Dns resolves localhost IPv6 from hosts file', function () {
    Dns::clearCache();
    $ip = Dns::resolve('localhost', DnsRecordType::AAAA);
    expect($ip)->toBe('::1');
});

test('Dns passes through IPv4 addresses', function () {
    $ip = Dns::resolve('192.168.1.1');
    expect($ip)->toBe('192.168.1.1');
});

test('Dns passes through IPv6 addresses', function () {
    $ip = Dns::resolve('::1');
    expect($ip)->toBe('::1');
});

test('Dns returns null for IPv4 when requesting AAAA', function () {
    $ip = Dns::resolve('192.168.1.1', DnsRecordType::AAAA);
    expect($ip)->toBeNull();
});

test('Dns returns null for IPv6 when requesting A', function () {
    $ip = Dns::resolve('::1', DnsRecordType::A);
    expect($ip)->toBeNull();
});

test('Dns resolves real hostname', function () {
    needsDns();
    phasync::run(function () {
        Dns::clearCache();
        $ip = Dns::resolve('google.com', DnsRecordType::A, 5.0);
        expect($ip)->not->toBeNull();
        expect(filter_var($ip, FILTER_VALIDATE_IP, FILTER_FLAG_IPV4))->not->toBeFalse();
    });
});

test('Dns resolves real hostname AAAA', function () {
    needsDns();
    phasync::run(function () {
        Dns::clearCache();
        $ip = Dns::resolve('google.com', DnsRecordType::AAAA, 5.0);
        // May be null if no AAAA record, but if present must be valid IPv6
        if ($ip !== null) {
            expect(filter_var($ip, FILTER_VALIDATE_IP, FILTER_FLAG_IPV6))->not->toBeFalse();
        }
    });
});

test('Dns caches results', function () {
    needsDns();
    phasync::run(function () {
        Dns::clearCache();

        $start = microtime(true);
        $all = Dns::resolveAll('google.com', DnsRecordType::A, 5.0);
        $first = microtime(true) - $start;

        $start = microtime(true);
        $ip = Dns::resolve('google.com', DnsRecordType::A, 5.0);
        $second = microtime(true) - $start;

        // resolve() picks one of several records at random, so check it came from the cache
        expect($all)->toContain($ip);
        expect($second)->toBeLessThan($first); // Cache should be faster
        expect($second)->toBeLessThan(0.01); // Should be nearly instant (generous: CI runs with coverage)
    });
});

test('Dns returns null for invalid hostname', function () {
    phasync::run(function () {
        $ip = Dns::resolve('this-hostname-definitely-does-not-exist-12345.invalid', DnsRecordType::A, 2.0);
        expect($ip)->toBeNull();
    });
});

test('Dns resolveAll returns array of IPs', function () {
    needsDns();
    phasync::run(function () {
        Dns::clearCache();
        $ips = Dns::resolveAll('google.com', DnsRecordType::A, 5.0);
        expect($ips)->toBeArray();
        expect($ips)->not->toBeEmpty();
        foreach ($ips as $ip) {
            expect(filter_var($ip, FILTER_VALIDATE_IP, FILTER_FLAG_IPV4))->not->toBeFalse();
        }
    });
});
