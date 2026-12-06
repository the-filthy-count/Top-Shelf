# Changed-file reconciliation

The scheduled post-processing check consumes a persistent SQLite worklist instead
of scanning the next 500 library videos. Library inserts and relevant index updates,
filesystem write/rename events, and `/api/library/post-process` notifications enqueue
affected records. Incomplete records are seeded once when upgrading.

Explicit post-process outputs survive restarts. Files must remain stable for at
least 60 seconds before fingerprinting. Decode/probe failures retain their visible error and a durable file signature,
but leave the automatic worklist. A changed size or modification time permits
a fresh attempt; unchanged events and elapsed time do not. Storage outages
still use backoff. Health → Errors provides per-file manual retry; Library Index
also explicitly retries flagged files. Errors clear only after verification succeeds. Versioned acknowledgement preserves events arriving
while a file is being processed. Unchanged files require no filesystem checks when
the worklist is empty.

Native filesystem monitoring covers configured library roots and refreshes those
watches when the scheduled job runs. Changes while the app is stopped, or changes
on remote filesystems which do not deliver native events, require Library Index
or the existing authenticated post-process notification. No recursive polling
observer is used. Monitor setup failures are logged with the affected root.
