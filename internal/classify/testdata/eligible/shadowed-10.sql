-- expect: shadowed
WITH recent AS (SELECT id FROM accounts) SELECT id FROM recent
