select distinct utility_id_ferc1
from {{ ref('ferc1_utility_crosswalk_status') }}
where outcome in ('matched', 'no_match')
