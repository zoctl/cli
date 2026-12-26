# Moving data and checking recovery

Use a Linux or macOS runner. Keep the move file and its private workspace
together through the return window. A separate workspace per move protects
the saved DNS records, replication state, approvals, pairing and local
reports. Restrict access and back up the workspace securely.

## Prepare the move

After an apply, save the draft from the run page. Confirm the counted
`move` ID against Billing before the first switch. Check all selected
stores, including databases hosted on virtual machines. A server can hold
multiple databases. Replace the placeholders, choose limits, and use
unique dataset names. A missing selection or an unknown engine needs
manual review. An apply does not copy data or change traffic.

This example only copies objects. To switch traffic, include the edited
`cutover` section from the draft.

```json
{
  "version": 1, "source": "aws", "target": "gcp",
  "datasets": [
    {"name": "media", "kind": "objects",
     "from": "s3://assets?region=us-east-1", "to": "gs://new-assets"}
  ],
  "limits": {"max_objects": 10000, "max_bytes": 1073741824, "hours": 2}
}
```

```sh
zoctl validate -move move.json
zoctl sync -move move.json -workspace move-data
zoctl sync -move move.json -check
```

Validation checks the file, bucket address syntax and reverse sync options
offline. It does not test credentials, connectivity, capacity or data.
Store credentials only in the environment. For example, this copy reads
`SOURCE_AWS_ACCESS_KEY_ID`, `SOURCE_AWS_SECRET_ACCESS_KEY`, the session
token for temporary credentials (`SOURCE_AWS_SESSION_TOKEN`) and
`TARGET_GOOGLE_OAUTH_ACCESS_TOKEN` or `TARGET_GOOGLE_SERVICE_ACCOUNT_KEY`.
Keep source access read-only. Database fields `from_env` and `to_env`
hold variable names such as `SOURCE_DB` and `TARGET_DB`.

For PostgreSQL, specify the existing source `publication` and `slot`.
Use matching tables or explicitly request `"copy_schema": true` for
missing tables. Check grants, extensions, types and the rest of the
schema separately. For reverse replication, use PostgreSQL 16 or newer
on both sides and set `back_env` to the name of a `STANDBY_` variable
holding the old database's write URL and `back_from_env` to a `TARGET_`
variable with a separate replication login. Configure every database for
reverse sync or leave all of them one-way.

## Switch and monitor

Pause writers, check the data, and review the DNS and sequence counts.
Verify target-only entries. Approving the plan records them as the
baseline for a later return. A changed plan needs a new approval.
Confirm health and application behavior separately. Readback queries
the DNS provider. Cached answers can outlast a successful check.

```sh
zoctl cutover -move move.json -workspace move-data
zoctl sync -move move.json -workspace move-data -back -every 5m -rounds 12 -verify-every 3
zoctl sync -move move.json -workspace move-data -back -check
zoctl cutover -move move.json -workspace move-data -back -check
```

Run the commands separately. Only approve the switch or the standby
sync after reviewing its plan. A standby sync requires a completed
cutover that still stands and separate `STANDBY_` write credentials.
The example runs an initial pass and up to 12 catch-up rounds five
minutes apart while the process stays open. It compares the data every
third successful round and at the end. The interval starts after work
finishes. Omit `-verify-every` to check only on stopping. Zero or
omitted `-rounds` runs until the limits or interruption. Each approval
is spent once. File limits bound the object copy and the time window
(1–744 hours). Native PostgreSQL replication runs for that window
without an object or byte quota. Monitor WAL retention on the target.

The two `-check` commands above read data, and the second also checks DNS
and the return plan. Run them after the active sync stops. Checks use the original source read credentials and do not need
standby write keys. They save local evidence without writing either cloud or switching traffic.
A result describes only the time checked. On a return, stop both sides'
writers, check again, then review and separately approve
`zoctl cutover -move move.json -workspace move-data -back`.

- A reverse object sync restores changed and missing objects. Objects
  deleted on the target remain on the old side and can reappear.
- Two-way PostgreSQL requires caught-up replication. One-way PostgreSQL
  compares whole published rows in independent read-only snapshots.
  Allow space and time for scans and sorts. Incompatible binary types
  or filtered reads can prevent verification. Confirm shared or unowned
  sequences separately. Only sequences owned by published columns
  qualify for automatic adjustment.
- MySQL and MariaDB (kind `mysql`) and Redis have no reverse sync.
  Including one prevents reverse sync for the entire file. A return
  requires the data checks to pass, including unchanged target-only
  MySQL tables. Keep Redis targets empty at first approval and dedicated
  to the move. A sync can delete keys absent from the source. Verification
  includes persistence and expiration with a 100 ms timing allowance.
- If DNS readback fails, inspect the provider and the saved state before
  replanning. For `return_slot_left`, verify ownership and subscription
  state before manual cleanup. An inactive slot can still retain WAL.

Older cutover records lack a move identity. Independently verify the
original file, dataset order, credentials' destinations and counted ID.
Only then use `zoctl cutover -adopt -move move.json -workspace move-data`.
It checks the recorded DNS changes and dataset count, asks for a digest
and retains `cutover-before-adoption.json`. It cannot prove those older
dataset identities. Legacy slots and publications require manual cleanup.

## Compare a backup with an isolated restore

Supply two stable local directories, one containing a backup in expanded
form and one containing the corresponding files from an independently
restored copy. Keep applications quiescent and give the runner read-only
access to both trees. Keep the existing private workspace outside both.
For a new standalone drill, create it with `mkdir -m 700 move-data`.

```sh
zoctl drill -move move.json -workspace move-data -backup backup -restore isolated-restore
zoctl recovery -move move.json -workspace move-data
zoctl recovery -move move.json -workspace move-data -month 2026-12 -json
```

The drill compares paths and SHA-256 digests of regular files. It refuses
empty or overlapping trees, symlinks inside them, corresponding files
that share an inode, extra entries, unreadable files and differences.
It does not provision infrastructure, restore archives, test a database
startup, verify permissions or switch traffic. Test those separately.
Use `-rounds 7 -every 24h` for seven checks of the supplied paths.
The first starts immediately. Leave the process running. A mismatch
records failure and stops the schedule. The maximum is 744 checks.

The local report summarizes standby checks, return checks and drills by
UTC month, including totals, last verification and latest observations.
It contains counts and timings without paths, contents or checksums.
By default the runner shares nothing. For optional console reporting,
pair the workspace with the code from Team using `zoctl runner pair
-console https://app.zoctl.com -contact URL -workspace move-data`, where
`URL` is your own HTTPS review page. Include the counted ID in the
move file and add `-report` to the commands you want to share. A sync
sends a heartbeat every minute while active. The console shows the
latest recovery observations and the last accepted billing transition.
Only completed switch and return reports change that transition. Confirm
receipt on Billing. The monthly report stays local.
