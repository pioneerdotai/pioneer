ALTER TABLE portable_payload_dictionary ALTER COLUMN body SET STORAGE EXTERNAL;
ALTER TABLE execution_observation ALTER COLUMN facts_body SET STORAGE EXTERNAL;
ALTER TABLE execution_observation ADD CONSTRAINT execution_observation_frame CHECK (
    CASE WHEN facts_body IS NULL THEN
        facts_codec IS NULL AND facts_bytes IS NULL AND facts_chars IS NULL
        AND facts_sha256 IS NULL AND provider_source_item_id IS NULL
    ELSE
        facts_json = '{}' AND facts_bytes IS NOT NULL AND facts_bytes BETWEEN 2 AND 65536
        AND facts_chars IS NOT NULL AND facts_chars BETWEEN 2 AND facts_bytes
        AND facts_sha256 IS NOT NULL AND octet_length(facts_sha256) = 32
        AND facts_codec IS NOT NULL
        AND ((facts_codec = 0 AND octet_length(facts_body) = facts_bytes)
          OR (facts_codec = 1 AND octet_length(facts_body) + 2 < facts_bytes))
    END
) NOT VALID;
