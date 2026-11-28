# A publicly signed certificate chain

`example.com-chain.pem` is the chain example.com served on 2026-11-28 (captured with
`openssl s_client -connect example.com:443 -servername example.com -showcerts`): its leaf
certificate (example.com, valid 2026-11-24 to 2027-02-22) and the issuing chain up to the
SSL.com and Comodo roots, which ship in the public WebPKI root set (`webpki-roots`).

The bus must never trust it (vendor/README.md). `tests/natsbus/public_ca.rs` uses it in two ways:
- At a fixed time inside its validity, it is checked against the exact trust store a dialing
  bus link builds. It must be refused (UnknownIssuer), and as a control it must be accepted
  against the public roots.
- A fake hub presents it live, and a leaf must refuse the link. After 2027-02-22 the leaf
  still refuses, but for expiry, so the test stops checking the reason and says so. Capture a
  fresh chain then to keep checking it.

Public certificates only, no keys.
