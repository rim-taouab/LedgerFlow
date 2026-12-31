-- No order may make an impossible status transition. Only real update ('u')
-- transitions are checked; snapshots ('r'), inserts ('c', previous is null) and
-- no-op updates (status unchanged) are allowed. Any rows here fail the test.
select
    order_id,
    previous_status,
    status,
    source_lsn
from {{ ref("int_order_status_history") }}
where previous_status is not null
    and operation = 'u'
    and status <> previous_status
    and not (
        (previous_status = 'pending' and status in ('confirmed', 'cancelled'))
        or (previous_status = 'confirmed' and status in ('shipped', 'cancelled'))
        or (previous_status = 'shipped' and status in ('delivered'))
    )
