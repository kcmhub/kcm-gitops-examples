## What changes

<!-- Which folder (GitOps source) and which objects: added, changed, removed. -->

## Checklist

- [ ] `python tools/validate.py` passes locally
- [ ] No secret: passwords, tokens and keys are `*From: { file: <name> }` references only
- [ ] No real host name, IP address, person, customer or company name (use `example.com`)
- [ ] A removed topic keeps `deletionPolicy: Retain` unless deleting its data is intended
- [ ] Partitions only grow; the replication factor is unchanged
