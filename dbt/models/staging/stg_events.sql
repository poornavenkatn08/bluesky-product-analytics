-- One row per unique stream event, with derived fields used by every downstream model.
-- FINAL collapses at-least-once duplicates (same seq) that haven't been merged yet.

select
    seq,
    event_time,
    toDate(event_time)                                              as event_date,
    did,
    kind,
    operation,
    collection,
    -- App namespace = first two parts of the collection ID: app.bsky, com.mapdok, sh.tangled ...
    if(collection = '', '',
       arrayStringConcat(arraySlice(splitByChar('.', collection), 1, 2), '.'))
                                                                    as app_namespace,
    multiIf(
        kind != 'commit',                                     'non_commit',
        collection = 'app.bsky.feed.post' and is_reply,       'reply',
        collection = 'app.bsky.feed.post',                    'post',
        collection = 'app.bsky.feed.like',                    'like',
        collection = 'app.bsky.feed.repost',                  'repost',
        collection = 'app.bsky.graph.follow',                 'follow',
        collection = 'app.bsky.graph.block',                  'block',
        startsWith(collection, 'app.bsky.'),                  'other_bsky',
                                                              'third_party'
    )                                                               as action_type,
    -- "Active" definition from PROJECT_PLAN §6: creating a post, like, repost or follow
    operation = 'create'
        and collection in ('app.bsky.feed.post', 'app.bsky.feed.like',
                           'app.bsky.feed.repost', 'app.bsky.graph.follow')
                                                                    as is_active_action,
    subject,
    is_reply,
    embed_type,
    langs,
    record_created_at,
    account_active,
    account_status,
    ingested_at
from {{ source('bluesky', 'raw_events') }} final
