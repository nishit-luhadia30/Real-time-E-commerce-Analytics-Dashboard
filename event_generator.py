import random 
import time 
from datetime import datetime , timezone 

from config import setup_logging 
from config import get_redis_client
from config import EVENT_SCORES , PRODUCTS , USERS  , STREAM_KEY

logger = setup_logging("event_generator") 

EVENT_TYPES = list(EVENT_SCORES.keys()) 
EVENT_WEIGHTS = [70 , 20 , 10 ]


def generate_event() -> dict:
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": random.choice(USERS),
        "product_id": random.choice(PRODUCTS),
        "event_type": random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0],
    }

def main() : 
    connexion = get_redis_client() 
    logger.info("Starting event generation (Ctrl+C to stop)…")
    
    try : 
        while True
            event = generate_event()
            connexion.xadd(STREAM_KEY, event)
            logger.info("Published event %s → %s", entry_id, event)
            
            # Sleep  3 seconds
            time.sleep(3)
    
    except KeyboardInterrupt:
        logger.info("Event generator stopped by user.")
    except Exception as exc:
        logger.error("Unexpected error: %s", exc, exc_info=True)

if __name__ == "__main__":
    main()