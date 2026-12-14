-- Sync chooses a lane on insert. Established jobs retain their lane.
GRANT INSERT (serving_mode) ON rfc.sync_jobs TO rfc_sync;
