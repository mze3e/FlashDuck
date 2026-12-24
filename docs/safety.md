# How data stays safe

- One process writes to a store. A second process on the same folder, or a
  second server on the same bucket path, is refused.
- By default a save returns only after it is in S3. If the upload fails you get
  `NotConfirmedError`: the change is saved on this machine, so **do not repeat
  it**; it is uploaded with the next save or `flush()`.
- `durability="async"` uploads in the background. Saves are faster, and losing
  the machine can lose the last few seconds.
- A restore checks every file against its recorded checksum.
- S3 keeps the newest 50 copies plus the last copy of each of 30 days.

After a server is killed, its lock on the bucket lasts 60 seconds. The same
folder can reopen at once. A different machine must wait, or run
`flashduck unlock s3://...` once you are sure the old one has stopped.

## S3 and compatible services

Credentials and region come from the usual AWS settings. For other services pass
`--endpoint-url` (or `endpoint_url=`). The service must support conditional
writes; `flashduck doctor --remote` checks that. Turning on bucket encryption is
recommended: FlashDuck does not encrypt files itself.
