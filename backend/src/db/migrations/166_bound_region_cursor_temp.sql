-- A held regional cursor may spill ordered rows to disk during commit.
-- Keep its per-process temporary files bounded without changing other jobs
-- that share the analytics role or raising a tighter operator limit.
CREATE FUNCTION ops.cap_region_cursor_temp()
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog
AS $function$
DECLARE
  current_cap integer;
BEGIN
  SELECT setting::integer INTO STRICT current_cap
    FROM pg_settings WHERE name = 'temp_file_limit';
  IF current_cap < 0 OR current_cap > 524288 THEN
    PERFORM set_config('temp_file_limit', '512MB', true);
  END IF;
END
$function$;

REVOKE ALL ON FUNCTION ops.cap_region_cursor_temp() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.cap_region_cursor_temp() TO meshcore_worker;
