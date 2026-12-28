DO $guard$
BEGIN
    LOCK TABLE portable_payload_dictionary, execution_observation IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM portable_payload_dictionary)
       OR EXISTS (SELECT FROM execution_observation WHERE facts_body IS NOT NULL)
    THEN
        RAISE EXCEPTION 'Restore the pre-conversion backup before removing payload frame support';
    END IF;
END
$guard$;
