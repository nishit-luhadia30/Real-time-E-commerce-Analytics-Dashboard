import json
import time

from config import (
    STREAM_KEY,
    CONSUMER_GROUP,
    CONSUMER_NAME,
    PRODUCT_POPULARITY_KEY,
    EVENT_COUNTER_KEY,
    USER_ACTIVITY_KEY_PREFIX,
    PUBSUB_CHANNEL,
    HOT_THRESHOLD,
    CACHE_TOP_PRODUCTS_KEY,
    CACHE_RECENT_USERS_KEY,
    CACHE_TTL,
    EVENT_SCORES,
    get_redis_client,
    setup_logging,
)

logger = setup_logging("processor")

def ensure_consumer_group(connexion)  : 
    try :   
        connexion.xgroup_create(STREAM_KEY ,CONSUMER_GROUP ,  id="0", mkstream=True)
        logger.info("Created consumer group '%s' on stream '%s'.", CONSUMER_GROUP, STREAM_KEY)
        
    except Exception as exc:
        if "BUSYGROUP" in str(exc):
            logger.info("Consumer group '%s' already exists.", CONSUMER_GROUP)
        else:
            raise
            
            

def update_product_popularity(r, product_id: str, event_type: str):
    score = EVENT_SCORES.get(event_type, 0)
    r.zincrby(PRODUCT_POPULARITY_KEY, score, product_id)
    logger.debug("ZINCRBY %s +%d for %s", PRODUCT_POPULARITY_KEY, score, product_id)


def increment_event_counter(r, event_type: str):
    r.hincrby(EVENT_COUNTER_KEY, event_type, 1)
    

def store_user_activity(r, user_id: str, event: dict):

    key = f"{USER_ACTIVITY_KEY_PREFIX}{user_id}"
    raw = r.hget(key, "events")

    if raw:
        events_list = json.loads(raw)
    else:
        events_list = []

    events_list.append(event)

    events_list = events_list[-30:]

    r.hset(key, mapping={
        "events": json.dumps(events_list),
        "last_event_type": event.get("event_type", ""),
        "last_product": event.get("product_id", ""),
        "last_seen": event.get("timestamp", ""),
    })
    

def check_hot_product(r, product_id: str):
    score = r.zscore(PRODUCT_POPULARITY_KEY, product_id)
    if score is not None and score >= HOT_THRESHOLD:
        alerted_key = "analytics:alerted_hot"
        if not r.sismember(alerted_key, product_id):
            r.sadd(alerted_key, product_id)
            message = json.dumps({
                "product_id": product_id,
                "score": score,
                "alert": f"{product_id} is HOT with score {score}!",
            })
            r.publish(PUBSUB_CHANNEL, message)
            logger.warning("HOT PRODUCT ALERT → %s (score %.0f)", product_id, score)
            

def refresh_cache(r):
    top = r.zrevrange(PRODUCT_POPULARITY_KEY, 0, 19, withscores=True)
    r.set(CACHE_TOP_PRODUCTS_KEY, json.dumps(top), ex=CACHE_TTL)

    recent_users = []
    cursor = "0"
    while True:
        cursor, keys = r.scan(cursor=cursor, match=f"{USER_ACTIVITY_KEY_PREFIX}*", count=100)
        for key in keys:
            user_id = key.replace(USER_ACTIVITY_KEY_PREFIX, "")
            last_seen = r.hget(key, "last_seen") or ""
            recent_users.append({"user_id": user_id, "last_seen": last_seen})
        if cursor == "0" or cursor == 0:
            break


    recent_users.sort(key=lambda u: u["last_seen"], reverse=True)
    r.set(CACHE_RECENT_USERS_KEY, json.dumps(recent_users[:20]), ex=CACHE_TTL)

    logger.debug("Cache refreshed: %d top products, %d recent users.",
                 len(top), min(len(recent_users), 10))



def process_event(r, event: dict):
    product_id = event.get("product_id", "unknown")
    event_type = event.get("event_type", "unknown")
    user_id    = event.get("user_id"   , "unknown")

    # 1. Update sorted set (product popularity)
    update_product_popularity(r, product_id, event_type)

    # 2. Increment global event counter
    increment_event_counter(r, event_type)

    # 3. Store user activity
    store_user_activity(r, user_id, event)

    # 4. Check for hot-product threshold → Pub/Sub alert
    check_hot_product(r, product_id)
    
    

def main():
    r = get_redis_client()

    ensure_consumer_group(r)

    logger.info("Processor started – waiting for events (Ctrl+C to stop)…")

    cache_refresh_interval = 5  # seconds
    last_cache_refresh = 0
    events_processed = 0

    try:
        while True:
            entries = r.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_KEY: ">"},
                count=10,
                block=2000,
            )

            if entries:
                for stream_name, messages in entries:
                    for msg_id, fields in messages:
                        logger.info("Processing %s → %s", msg_id, fields)
                        process_event(r, fields)
                        # Acknowledge the message
                        r.xack(STREAM_KEY, CONSUMER_GROUP, msg_id)
                        events_processed += 1

            # Periodically refresh the cache layer
            now = time.time()
            if now - last_cache_refresh >= cache_refresh_interval:
                refresh_cache(r)
                last_cache_refresh = now
                logger.info("Total events processed so far: %d", events_processed)

    except KeyboardInterrupt:
        logger.info("Processor stopped by user.  Total events processed: %d", events_processed)
    except Exception as exc:
        logger.error("Unexpected error: %s", exc, exc_info=True)


if __name__ == "__main__":
    main()