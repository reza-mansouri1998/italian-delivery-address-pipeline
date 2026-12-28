-- Execute only after the Python task verifies a complete replacement snapshot.
-- The source is a session-local, validated and version-pinned candidate view.
-- gold_target is replaced by the validated configured table name in gold.py.
MERGE INTO gold_target AS t
USING gold_candidates AS s
    ON t.pharmacy_id = s.pharmacy_id
WHEN MATCHED AND NOT (
    t.municipality_code <=> s.municipality_code
    AND t.source_address <=> s.source_address
    AND t.candidate_count <=> s.candidate_count
    AND t.resolution <=> s.resolution
    AND t.access_id <=> s.access_id
) THEN
    UPDATE
        SET
            t.municipality_code = s.municipality_code,
            t.source_address = s.source_address,
            t.candidate_count = s.candidate_count,
            t.resolution = s.resolution,
            t.access_id = s.access_id
WHEN NOT MATCHED THEN
    INSERT (
        pharmacy_id,
        municipality_code,
        source_address,
        candidate_count,
        resolution,
        access_id
    ) VALUES (
        s.pharmacy_id,
        s.municipality_code,
        s.source_address,
        s.candidate_count,
        s.resolution,
        s.access_id
    )
WHEN NOT MATCHED BY SOURCE THEN DELETE;
