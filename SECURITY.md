# Security policy

## No secrets in this repository

This repository is public and its history is permanent. It must never contain:

- passwords, tokens, API keys, private keys, keystores or truststores, even expired or fake looking ones;
- real host names, IP addresses, account ids, user names or email addresses of people or companies.

KCM declarations reference secrets by file name only (`passwordFrom: { file: <name> }`); the files live on
the KCM server, in the directory set by `KCM_IAC_SECRETS_DIR`. Use `example.com` host names in examples.

Every pull request is checked by `tools/validate.py`, and GitHub secret scanning with push protection is on.
If a secret reaches the repository anyway, consider it leaked: revoke it at its source first, then tell the
maintainers. Rewriting the history does not make it secret again.

## Reporting a problem

To report a security problem in KCM itself or in this repository, do not open a public issue: write to
the maintainers through the contact page of https://kcmhub.io, or use "Report a vulnerability" in the
Security tab of this repository.
