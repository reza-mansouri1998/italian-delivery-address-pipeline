-- Pre-publication quality checks for the current Silver snapshot.
-- gold_candidates and selected_pharmacies are session-local temporary views.

WITH expected_groups AS (
    SELECT
        pharmacy_id,
        COUNT(*) AS expected_count,
        MAX(pre_match_status) AS expected_status
    FROM selected_pharmacies
    GROUP BY pharmacy_id
),

candidate_groups AS (
    SELECT
        pharmacy_id,
        COUNT(*) AS actual_count,
        MAX(resolution) AS actual_status,
        COUNT(CASE
            WHEN resolution IS NULL OR resolution NOT IN (
                'SOURCE_CONFLICT',
                'MISSING_ADDRESS',
                'UNSUPPORTED_FORMAT',
                'NO_EXACT_MATCH',
                'MULTIPLE_MATCHES',
                'SPECIAL_NUMBERING',
                'UNIQUE_MATCH'
            ) THEN 1
        END) AS invalid_resolutions,
        COUNT(CASE
            WHEN candidate_count IS NULL OR candidate_count < 0 THEN 1
        END) AS invalid_candidate_counts,
        COUNT(CASE
            WHEN (
                resolution IN (
                    'SOURCE_CONFLICT',
                    'MISSING_ADDRESS',
                    'UNSUPPORTED_FORMAT',
                    'NO_EXACT_MATCH'
                ) AND candidate_count != 0
            ) OR (
                resolution IN ('UNIQUE_MATCH', 'SPECIAL_NUMBERING')
                AND candidate_count != 1
            ) OR (
                resolution = 'MULTIPLE_MATCHES' AND candidate_count <= 1
            ) THEN 1
        END) AS inconsistent_candidate_counts,
        COUNT(CASE
            WHEN (
                resolution = 'UNIQUE_MATCH' AND access_id IS NULL
            ) OR (
                resolution != 'UNIQUE_MATCH' AND access_id IS NOT NULL
            ) THEN 1
        END) AS invalid_access_ids,
        COUNT(CASE
            WHEN resolution = 'SOURCE_CONFLICT' AND (
                municipality_code IS NOT NULL OR source_address IS NOT NULL
            ) THEN 1
        END) AS inconsistent_conflict_records
    FROM gold_candidates
    GROUP BY pharmacy_id
)

SELECT
    COALESCE(SUM(e.expected_count), 0) AS selected_rows,
    COALESCE(SUM(c.actual_count), 0) AS candidate_rows,
    COUNT(CASE
        WHEN e.expected_count IS NOT NULL AND (
            e.pharmacy_id IS NULL OR TRIM(e.pharmacy_id) = ''
        ) THEN 1
    END) AS invalid_selected_ids,
    COUNT(CASE
        WHEN c.actual_count IS NOT NULL AND (
            c.pharmacy_id IS NULL OR TRIM(c.pharmacy_id) = ''
        ) THEN 1
    END) AS invalid_candidate_ids,
    COUNT(CASE
        WHEN e.expected_count > 1 THEN 1
    END) AS duplicate_selected_ids,
    COUNT(CASE
        WHEN c.actual_count > 1 THEN 1
    END) AS duplicate_candidate_ids,
    COUNT(CASE
        WHEN e.expected_count IS NOT NULL AND c.actual_count IS NULL THEN 1
    END) AS missing_pharmacy_ids,
    COUNT(CASE
        WHEN e.expected_count IS NULL AND c.actual_count IS NOT NULL THEN 1
    END) AS unexpected_pharmacy_ids,
    COALESCE(SUM(c.invalid_resolutions), 0) AS invalid_resolutions,
    COALESCE(SUM(c.invalid_candidate_counts), 0) AS invalid_candidate_counts,
    COALESCE(SUM(c.inconsistent_candidate_counts), 0)
        AS inconsistent_candidate_counts,
    COALESCE(SUM(c.invalid_access_ids), 0) AS invalid_access_ids,
    COALESCE(SUM(c.inconsistent_conflict_records), 0)
        AS inconsistent_conflict_records,
    COUNT(CASE
        WHEN
            e.expected_count IS NOT NULL
            AND c.actual_count IS NOT NULL
            AND (
                (
                    e.expected_status IN (
                        'SOURCE_CONFLICT',
                        'MISSING_ADDRESS',
                        'UNSUPPORTED_FORMAT'
                    )
                    AND c.actual_status != e.expected_status
                )
                OR (
                    e.expected_status = 'READY_FOR_MATCH'
                    AND c.actual_status IN (
                        'SOURCE_CONFLICT',
                        'MISSING_ADDRESS',
                        'UNSUPPORTED_FORMAT'
                    )
                )
            ) THEN 1
    END) AS inconsistent_pre_match_statuses
FROM expected_groups AS e
FULL OUTER JOIN candidate_groups AS c
    ON e.pharmacy_id = c.pharmacy_id;
