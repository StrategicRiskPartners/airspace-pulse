# STDDS pilot release gates

Optional third feed. Additive terminal_data snapshot. National TAStatus report counts only; not system uptime. Surface and departure messages not validated. No raw payloads or identifiers published.

1. Coordinate credential rotation and inactivity reset with SWIM support.
2. Add repository Actions secrets SWIM_STDDS_USER, SWIM_STDDS_QUEUE, SWIM_STDDS_PASSWORD. No secrets in files.
3. Pass offline CI and review terms. Stop local Jumpstart before exclusive queue handover.
4. Merge only after review; verify broker metrics and terminal_data snapshot. No extra simultaneous consumer or paid services.
5. Display delayed/unavailable states; no operational use. Do not publish flight analytics until schemas and LADD filtering validated.

Rollback: remove STDDS secrets or revert change and restart at controlled handover.
