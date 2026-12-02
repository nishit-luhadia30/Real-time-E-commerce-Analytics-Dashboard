import redis 
import logging 


LOG_FORMAT = "%(asctime)s | %(name)-18s | %(levelname)-7s | %(message)s"
LOG_LEVEL = logging.INFO

def setup_logging(name) :
    logging.basicConfig(format=LOG_FORMAT, level=LOG_LEVEL)
    logger = logging.getLogger(name)
    logger.setLevel(LOG_LEVEL)
    return logger



REDIS_HOST = "localhost"
REDIS_PORT = 6379 
REDIS_DB = 0 


def get_redis_client() : 
    return redis.Redis(host = REDIS_HOST , 
                       port = REDIS_PORT ,
                       db   = REDIS_DB   ,
                       decode_responses = True)



PRODUCT_POPULARITY_KEY = "analytics:product_popularity"   # Sorted Set
EVENT_COUNTER_KEY = "analytics:event_counts"              # Hash  {event_type: count}
USER_ACTIVITY_KEY_PREFIX = "analytics:user:"              # Hash per user


PUBSUB_CHANNEL = "alerts:hot_products"
HOT_THRESHOLD = 50    # score above which a product is "hot"     

CACHE_TOP_PRODUCTS_KEY = "cache:top_products"
CACHE_RECENT_USERS_KEY = "cache:recent_users"
CACHE_TTL = 120                                # seconds


EVENT_SCORES = {
    "view": 1,
    "add_to_cart": 3,
    "purchase": 10,
}

PRODUCTS = [f"product_{i}" for i in range(1, 101)]   # 20 products
USERS = [f"user_{i}" for i in range(1, 11)]  

STREAM_KEY = "ecommerce:events"              # Redis Stream that holds raw events
CONSUMER_GROUP = "analytics_group"           # Consumer-group name
CONSUMER_NAME = "worker-1"                   # Consumer name inside the group
