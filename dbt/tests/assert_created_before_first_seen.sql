-- An account can't act before it exists. Allow 5 minutes for clock differences between
-- the PLC directory and Bluesky's stream. Any row returned means the join or a timestamp is wrong.

select did, created_at, first_seen_at
from {{ ref('dim_accounts') }}
where created_at is not null
  and created_at > first_seen_at + interval 5 minute
