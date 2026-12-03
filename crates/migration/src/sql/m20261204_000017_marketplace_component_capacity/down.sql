CREATE OR REPLACE FUNCTION "package_component_bound"()
RETURNS trigger LANGUAGE plpgsql
AS $trigger$
BEGIN
    PERFORM 1 FROM package_installation WHERE id = NEW.package_id FOR NO KEY UPDATE;

    IF (NOT EXISTS (SELECT 1 FROM package_component WHERE package_id=NEW.package_id AND kind=NEW.kind AND member_key=NEW.member_key)
 AND (SELECT count(*) FROM package_component WHERE package_id=NEW.package_id)>=256) IS NOT TRUE THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'package component limit';
END;
$trigger$;
