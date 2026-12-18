# Frozen Stored-Proto Compatibility Corpus

Each `vX.Y.txt` file in this directory records immutable, base64-encoded binary
protobuf payloads representing resources persisted by that minor release
(`v1.0`, `v1.1`, and so on).

`TestStoredBlobBackwardCompatibility` decodes every payload using the same read
path as the store layer (`DiscardUnknown` followed by `defaults.Apply`),
ensuring that long-lived databases containing dormant rows written by earlier
minor releases stay readable, default-complete, and update-safe within the `v1`
API line.

## Rules

1. **Never edit or delete entries in an already-released `vX.Y.txt` file.**
   Once a minor release ships, databases in the wild can hold blobs encoded at
   that version indefinitely.
2. **Add a new `vX.Y.txt` file when cutting a minor release** that introduces
   new resource types or persisted fields:
   ```sh
   go test ./cmd/ateapi/internal/store/storecontract -run TestStoredBlobBackwardCompatibility -generate-stored-blobs=v1.2
   ```
3. Keep each fixture minimal for its release so `defaults.Apply` backfill paths
   (fields omitted by older writers) remain continuously exercised.
