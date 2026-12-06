CREATE OR REPLACE FUNCTION "package_component_bound"()
RETURNS trigger LANGUAGE plpgsql
AS $trigger$
DECLARE
    plan jsonb;
    marketplace_replacement boolean;
BEGIN
    SELECT CASE WHEN p.kind = 'app' AND p.state = 'updating' THEN p.pending_json::jsonb END
       INTO plan
      FROM package_installation p WHERE p.id = NEW.package_id FOR NO KEY UPDATE;

    IF EXISTS (
        SELECT 1 FROM package_component c WHERE c.package_id = NEW.package_id
          AND c.kind = NEW.kind AND c.member_key = NEW.member_key
    ) THEN
        RETURN NEW;
    END IF;

    -- During reversible activation only, an obsolete link still owns the
    -- native object for rollback. Count the new release against the original
    -- 256-member limit without releasing those ownership fences early.
    marketplace_replacement := plan->>'kind' = 'update'
      AND jsonb_typeof(plan->'registry_previous') = 'object'
      AND EXISTS (
          SELECT 1 FROM jsonb_array_elements(
              CASE WHEN jsonb_typeof(plan->'children') = 'array'
                   THEN plan->'children' ELSE '[]'::jsonb END
          ) AS child WHERE child->>'kind' = NEW.kind AND child->>'key' = NEW.member_key
      );

    IF (SELECT count(*) FROM package_component c WHERE c.package_id = NEW.package_id
         AND (marketplace_replacement IS NOT TRUE
              OR c.diagnostic IS DISTINCT FROM 'component_retired_from_registry_release')) >= 256 THEN
        RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'package component limit';
    END IF;

    RETURN NEW;
END;
$trigger$;
