# Command line

Run `flashduck COMMAND --help` for every option. S3 commands take `--endpoint-url`
for services other than AWS.

| Command | What it does |
|---|---|
| `flashduck init PATH [--remote URL]` | Create a store |
| `flashduck import PATH FILE --table NAME [--key COL]` | Add the rows of a CSV, Parquet or JSON file, all or none |
| `flashduck sql PATH "SELECT ..." [--format table\|json\|csv]` | Run one query |
| `flashduck backup PATH DESTINATION` | Copy the store to a folder or `s3://` URL |
| `flashduck copies SOURCE` | List the copies held there |
| `flashduck restore PATH SOURCE [--copy N] [--remote URL]` | Rebuild a store in an empty folder |
| `flashduck compact PATH [--keep-days 30]` | Shrink the store and drop old history |
| `flashduck unlock REMOTE` | Remove the lock a stopped server left |
| `flashduck doctor [--remote URL]` | Check that FlashDuck can run here and use the remote |
