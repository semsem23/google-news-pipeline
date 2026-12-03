-- Fails (returns a row) if the four ranking weights don't sum to 1.
select 1 as bad
from (select 1) as _
where abs({{ var('weight_prominence') }} + {{ var('weight_authority') }}
        + {{ var('weight_freshness') }} + {{ var('weight_repetition') }} - 1) > 1e-9
