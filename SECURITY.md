<!-- SPDX-License-Identifier: Apache-2.0 -->
# Security

sinc is a local sandbox. It is not meant to be reachable from other machines.

- The bundled object storage gets a random password on the first `sinc up`, kept in `~/.sinc/s3-secret`.
- The web UI and its SQL editor listen on 127.0.0.1 only, and requests to the SQL editor need a header that other websites cannot send.
- The installer verifies the SHA-256 checksum of what it downloads.

To report a vulnerability, write to [it-security@ververica.com](mailto:it-security@ververica.com) (the contact in [ververica.com/.well-known/security.txt](https://www.ververica.com/.well-known/security.txt)) and do not open a public issue. Please include the sinc version (`sinc version`) and the steps to reproduce.
