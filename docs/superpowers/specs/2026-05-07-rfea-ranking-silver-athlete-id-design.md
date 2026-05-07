## Summary

`silver.rfea_ranking` should preserve raw RFEA identity and metadata while also exposing the warehouse's canonical athlete mapping when available.

## Contract

- Keep raw source athlete id in `rfea_athlete_id`.
- Add nullable canonical `athlete_id` using the same lookup strategy used in the other flows.
- Keep all rows from the source even when no canonical athlete match exists.
- Keep the source-backed scope-derived columns already added in silver.

## Silver Behavior

- Rename source table columns into the existing English silver names.
- Preserve the raw RFEA site id separately from the warehouse athlete id.
- Resolve `athlete_id` by matching `athlete_name` against `silver.athletes` with the shared lookup behavior used elsewhere in the repository.
- Leave `athlete_id` as `NULL` when no roster alias matches.
- Prefer row-level `event_name` when present, with scope-level `event_label` only as fallback.

## DDL

`silver.rfea_ranking` should contain both:

- `rfea_athlete_id STRING`
- `athlete_id INT`

The rest of the new source-backed dimension columns remain additive.

## Testing

- Query-step coverage should assert both id columns are selected in silver.
- Flow coverage should verify unmatched rows are retained with `athlete_id = NULL`.
- Flow coverage should verify a matching athlete name maps to canonical `athlete_id` while preserving `rfea_athlete_id`.
- DDL coverage should assert both id columns exist in the declared silver schema.

## Notes

- This keeps silver source-faithful without overloading `athlete_id` with two meanings.
- This follows the existing warehouse convention that canonical athlete linkage is additive and nullable.
