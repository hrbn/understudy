-- expect: denied_function
SELECT set_config('search_path', 'audit', false)
