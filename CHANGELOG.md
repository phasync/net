# Changelog

## Unreleased

- Tests: the DNS tests that resolve a real name skip, with the reason, when the system's own resolver cannot resolve it either; the cache test's bound is 10 ms. CI tests PHP 8.6 with phasync 2.1.0.
- README: the PHP versions it runs on, 8.2 to 8.6.

## 2.0.2 (2026-10-30)

The same as 2.0.2-RC1, tested with phasync 2.0.7.

## 2.0.2-RC1 (2026-10-29)

- A large `StreamDuplex::write()` the kernel takes in parts goes out in 64 KB slices from an offset; each partial write copied the whole rest (a 16 MB write: about 1.2 s of copying).

## 2.0.1 (2026-10-19)

Documentation corrections.

## 2.0.0 (2026-10-19)

The 2.0 release, the successor of phasync/server 1.x: TCP, UDP and Unix socket servers and
clients on phasync 2.0. Moving from phasync/server 1.x: see the README's "Upgrading from 1.x".
