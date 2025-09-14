# Caching & In-Memory Systems - Deep Dive

Caching is the **performance multiplier** of distributed systems - the art of storing frequently accessed data in **faster storage** to avoid expensive operations. But caching introduces fundamental challenges around **consistency**, **invalidation**, and **memory management** that require deep understanding.

## The Fundamental Caching Problem

### Why Caching Exists

**The Storage Hierarchy:**
```
CPU Registers    : 1 cycle     (1ns)    - 64 bytes
L1 Cache        : 3 cycles     (1ns)    - 32KB  
L2 Cache        : 12 cycles    (4ns)    - 256KB
L3 Cache        : 38 cycles    (12ns)   - 8MB
Main Memory     : 100+ cycles  (100ns)  - GBs
SSD Storage     : 150,000 cycles (150μs) - TBs
Disk Storage    : 30,000,000 cycles (30ms) - TBs
Network Call    : 500,000,000+ cycles (500ms+) - ∞
```

**The Performance Cliff:**
Each level represents **orders of magnitude** performance difference. Caching exploits **locality of reference** - the principle that recently accessed data will likely be accessed again soon.

### The Cache Consistency Challenge

**The Two-System Problem:**
```
Source of Truth (Database) ←→ Cache (Redis)
```

**Core Dilemma:**
- **Cache Hit:** Fast response, but data might be stale
- **Cache Miss:** Slow response, but data is fresh
- **Cache Invalidation:** When and how to update/remove cached data

**Phil Karlton's Famous Quote:**
*"There are only two hard things in Computer Science: cache invalidation and naming things."*

## Caching Patterns and Strategies

### Cache-Aside (Lazy Loading)

**Pattern:** Application manages both cache and database

**Read Flow:**
```python
def get_user(user_id):
    # 1. Try cache first
    user = cache.get(f"user:{user_id}")
    if user is not None:
        return user  # Cache hit
    
    # 2. Cache miss - get from database
    user = database.get_user(user_id)
    if user is not None:
        # 3. Store in cache for next time
        cache.set(f"user:{user_id}", user, ttl=300)
    
    return user
```

**Write Flow:**
```python
def update_user(user_id, user_data):
    # 1. Update database first
    database.update_user(user_id, user_data)
    
    # 2. Invalidate cache (or update it)
    cache.delete(f"user:{user_id}")
    # Alternative: cache.set(f"user:{user_id}", user_data, ttl=300)
```

**Characteristics:**
- **Fault tolerant:** Cache failures don't affect system
- **Data consistency:** Cache misses always fetch fresh data
- **Cache warming:** Only accessed data gets cached
- **Write penalty:** No write performance improvement

### Write-Through Cache

**Pattern:** Cache sits between application and database

**Write Flow:**
```python
class WriteThroughCache:
    def set(self, key, value):
        # 1. Write to cache
        self.cache.set(key, value)
        
        # 2. Write to database synchronously
        self.database.set(key, value)
        
        # Both succeed or both fail
```

**Read Flow:**
```python
def get(self, key):
    # Always read from cache (cache is authoritative)
    return self.cache.get(key)
```

**Characteristics:**
- **Strong consistency:** Cache and database always in sync
- **Write latency:** Every write hits both systems
- **Cache warming:** All written data is cached
- **Single point of read:** Simplified read path

### Write-Behind (Write-Back) Cache

**Pattern:** Cache acknowledges writes immediately, database updated asynchronously

**Write Flow:**
```python
class WriteBehindCache:
    def set(self, key, value):
        # 1. Write to cache immediately
        self.cache.set(key, value)
        
        # 2. Queue for async database write
        self.write_queue.enqueue({
            'key': key,
            'value': value,
            'timestamp': time.now()
        })
        
        return "OK"  # Immediate response
    
    def background_writer(self):
        while True:
            batch = self.write_queue.dequeue_batch(size=100)
            self.database.batch_write(batch)
```

**Characteristics:**
- **Fast writes:** No database latency on writes
- **Risk of data loss:** Cache failures can lose unwritten data
- **Batching opportunity:** Can batch database writes for efficiency
- **Complex consistency:** Cache and database temporarily inconsistent

### Read-Through Cache

**Pattern:** Cache automatically loads data on miss

**Implementation:**
```python
class ReadThroughCache:
    def get(self, key):
        value = self.cache.get(key)
        if value is not None:
            return value
        
        # Cache automatically loads from database
        value = self.database.get(key)
        if value is not None:
            self.cache.set(key, value, ttl=self.default_ttl)
        
        return value
```

**Characteristics:**
- **Transparent caching:** Application doesn't manage cache logic
- **Cache warming:** Accessed data automatically cached
- **Simplified application code:** Cache handles data loading

## Cache Invalidation Strategies

### Time-Based Expiration (TTL)

**Simple TTL:**
```python
cache.set("user:123", user_data, ttl=300)  # 5 minutes
```

**Sliding Window TTL:**
```python
def get_with_sliding_ttl(key, ttl=300):
    value = cache.get(key)
    if value is not None:
        # Reset TTL on access
        cache.expire(key, ttl)
    return value
```

**TTL Considerations:**
- **Cache stampede risk:** Multiple requests hitting database when cache expires
- **Stale data tolerance:** How long can data be stale?
- **TTL selection:** Balance between freshness and performance

### Event-Based Invalidation

**Database Triggers:**
```sql
-- PostgreSQL trigger example
CREATE OR REPLACE FUNCTION invalidate_user_cache()
RETURNS TRIGGER AS $$
BEGIN
    -- Notify application to invalidate cache
    PERFORM pg_notify('cache_invalidate', 'user:' || NEW.id);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER user_cache_invalidation
    AFTER UPDATE ON users
    FOR EACH ROW
    EXECUTE FUNCTION invalidate_user_cache();
```

**Application-Level Invalidation:**
```python
def update_user(user_id, user_data):
    # Update database
    database.update_user(user_id, user_data)
    
    # Invalidate related cache entries
    cache.delete(f"user:{user_id}")
    cache.delete(f"user_profile:{user_id}")
    cache.delete(f"user_permissions:{user_id}")
    
    # Invalidate derived data
    if 'email' in user_data:
        cache.delete(f"user_by_email:{user_data['email']}")
```

**Event-Driven Invalidation:**
```python
# Publisher
def update_user(user_id, user_data):
    database.update_user(user_id, user_data)
    
    # Publish invalidation event
    event_bus.publish('user.updated', {
        'user_id': user_id,
        'changed_fields': user_data.keys()
    })

# Cache invalidation subscriber
@event_bus.subscribe('user.updated')
def invalidate_user_cache(event):
    user_id = event['user_id']
    
    # Smart invalidation based on changed fields
    if 'profile_data' in event['changed_fields']:
        cache.delete(f"user_profile:{user_id}")
    if 'permissions' in event['changed_fields']:
        cache.delete(f"user_permissions:{user_id}")
```

### Tag-Based Invalidation

**Tagging Cache Entries:**
```python
# Associate cache entries with tags
cache.set("user:123", user_data, ttl=300, tags=["user", "profile", "user_123"])
cache.set("user_posts:123", posts_data, ttl=300, tags=["posts", "user_123"])

# Invalidate all entries with specific tag
cache.delete_by_tag("user_123")  # Removes both entries above
```

**Implementation:**
```python
class TaggedCache:
    def set(self, key, value, ttl=None, tags=None):
        # Store the value
        self.cache.set(key, value, ttl=ttl)
        
        # Store tag associations
        if tags:
            for tag in tags:
                self.cache.sadd(f"tag:{tag}", key)
                if ttl:
                    self.cache.expire(f"tag:{tag}", ttl)
    
    def delete_by_tag(self, tag):
        # Get all keys with this tag
        keys = self.cache.smembers(f"tag:{tag}")
        
        # Delete all tagged keys
        if keys:
            self.cache.delete(*keys)
            self.cache.delete(f"tag:{tag}")
```

## Redis: The Swiss Army Knife of Caching

### Redis Data Structures Deep Dive

**Strings (Binary-safe):**
```python
# Simple key-value
redis.set("user:123:name", "Alice")
redis.get("user:123:name")  # Returns "Alice"

# Atomic operations
redis.incr("page_views:123")  # Atomic increment
redis.decr("inventory:item_456")  # Atomic decrement

# Bit operations
redis.setbit("user_login:2023-11-01", 123, 1)  # User 123 logged in
redis.bitcount("user_login:2023-11-01")  # Count of users who logged in
```

**Hashes (Field-value pairs):**
```python
# User profile as hash
redis.hset("user:123", mapping={
    "name": "Alice",
    "email": "alice@example.com",
    "age": 30,
    "last_login": "2023-11-01T10:30:00Z"
})

# Get specific field
name = redis.hget("user:123", "name")

# Get multiple fields
user_data = redis.hmget("user:123", ["name", "email", "age"])

# Increment numeric field
redis.hincrby("user:123", "login_count", 1)
```

**Lists (Ordered sequences):**
```python
# Recent activity feed
redis.lpush("user:123:activity", "logged_in", "viewed_profile", "sent_message")

# Get recent items (most recent first)
recent = redis.lrange("user:123:activity", 0, 9)  # Last 10 items

# Capped list (keep only recent N items)
redis.ltrim("user:123:activity", 0, 99)  # Keep only 100 most recent

# Queue operations
redis.rpush("task_queue", "task_data")  # Add to queue
task = redis.blpop("task_queue", timeout=30)  # Blocking dequeue
```

**Sets (Unique values):**
```python
# User's friend relationships  
redis.sadd("user:123:friends", "456", "789", "101")
redis.sadd("user:456:friends", "123", "789", "202")

# Set operations
mutual_friends = redis.sinter("user:123:friends", "user:456:friends")
all_friends = redis.sunion("user:123:friends", "user:456:friends") 
unique_to_123 = redis.sdiff("user:123:friends", "user:456:friends")

# Random member (for recommendations)
random_friend = redis.srandmember("user:123:friends")
```

**Sorted Sets (Scored unique values):**
```python
# Leaderboard
redis.zadd("game:123:scores", {
    "alice": 1500,
    "bob": 1200, 
    "charlie": 1800
})

# Get top players
top_players = redis.zrevrange("game:123:scores", 0, 9, withscores=True)

# Get rank of specific player
alice_rank = redis.zrevrank("game:123:scores", "alice")  # 1 (0-indexed)

# Range queries
high_scorers = redis.zrangebyscore("game:123:scores", 1400, "+inf", withscores=True)
```

### Redis Memory Management

**Memory Optimization:**
```python
# Use hashes for small objects (memory efficient)
# Instead of:
redis.set("user:123:name", "Alice")
redis.set("user:123:email", "alice@example.com")  
redis.set("user:123:age", "30")

# Use:
redis.hset("user:123", mapping={
    "name": "Alice",
    "email": "alice@example.com", 
    "age": "30"
})
# Saves ~50% memory for small objects
```

**Expiration Strategies:**
```python
# Lazy expiration (checked on access)
redis.set("key", "value", ex=300)

# Active expiration (periodic cleanup)
# Redis automatically expires ~20 random keys/second

# Memory pressure expiration policies
redis.config_set("maxmemory-policy", "allkeys-lru")
# Options: noeviction, allkeys-lru, allkeys-lfu, allkeys-random, 
#          volatile-lru, volatile-lfu, volatile-random, volatile-ttl
```

**Memory Analysis:**
```python
# Memory usage of specific key
memory_usage = redis.memory_usage("user:123")

# Redis memory stats
info = redis.info("memory")
used_memory = info["used_memory_human"]
max_memory = info["maxmemory_human"]
```

### Redis Persistence Strategies

**RDB Snapshots:**
```conf
# redis.conf
save 900 1      # Save if at least 1 key changed in 900 seconds
save 300 10     # Save if at least 10 keys changed in 300 seconds  
save 60 10000   # Save if at least 10000 keys changed in 60 seconds

rdbcompression yes
rdbchecksum yes
dbfilename dump.rdb
```

**Characteristics:**
- **Point-in-time snapshots**
- **Compact format** - good for backups
- **Fork overhead** - can cause latency spikes
- **Data loss window** - lose data since last snapshot

**AOF (Append-Only File):**
```conf
# redis.conf
appendonly yes
appendfilename "appendonly.aof"

# Sync policy
appendfsync everysec  # Balance of performance and durability
# Options: always (slow, safest), everysec (good default), no (fast, risky)

# AOF rewrite (compaction)
auto-aof-rewrite-percentage 100
auto-aof-rewrite-min-size 64mb
```

**Characteristics:**
- **Durability** - minimal data loss
- **Larger files** - every write command logged
- **Replay for recovery** - reconstructs data by replaying commands
- **AOF rewrite** - compacts log file periodically

### Redis Clustering and High Availability

**Redis Sentinel (HA for single instance):**
```python
from redis.sentinel import Sentinel

# Connect to sentinel cluster
sentinel = Sentinel([
    ('sentinel1', 26379),
    ('sentinel2', 26379), 
    ('sentinel3', 26379)
])

# Get master connection (automatic failover)
master = sentinel.master_for('mymaster', socket_timeout=0.1)
master.set('key', 'value')

# Get slave connection (read scaling)
slave = sentinel.slave_for('mymaster', socket_timeout=0.1)
value = slave.get('key')
```

**Redis Cluster (Horizontal scaling):**
```python
from rediscluster import RedisCluster

# Connect to cluster
cluster = RedisCluster(startup_nodes=[
    {"host": "127.0.0.1", "port": "7000"},
    {"host": "127.0.0.1", "port": "7001"},
    {"host": "127.0.0.1", "port": "7002"}
])

# Cluster automatically handles sharding
cluster.set("user:123", user_data)  # Routed to appropriate node
user_data = cluster.get("user:123")
```

**Hash Slot Distribution:**
```
Redis Cluster uses 16,384 hash slots
Key "user:123" → CRC16("user:123") % 16384 → Slot 12539 → Node B

Node A: Slots 0-5460
Node B: Slots 5461-10922  ← "user:123" goes here
Node C: Slots 10923-16383
```

## Multi-Level Caching Architecture

### Application-Level Cache Hierarchy

**L1 Cache (In-Process):**
```python
from functools import lru_cache
import time

class L1Cache:
    def __init__(self, max_size=1000, ttl=60):
        self.cache = {}
        self.timestamps = {}
        self.max_size = max_size
        self.ttl = ttl
    
    def get(self, key):
        if key in self.cache:
            if time.time() - self.timestamps[key] < self.ttl:
                return self.cache[key]
            else:
                # Expired
                del self.cache[key]
                del self.timestamps[key]
        return None
    
    def set(self, key, value):
        if len(self.cache) >= self.max_size:
            # Simple LRU eviction
            oldest_key = min(self.timestamps.keys(), 
                           key=lambda k: self.timestamps[k])
            del self.cache[oldest_key]
            del self.timestamps[oldest_key]
        
        self.cache[key] = value
        self.timestamps[key] = time.time()

# Decorator for method-level caching
@lru_cache(maxsize=128)
def expensive_calculation(param):
    # Expensive operation
    return result
```

**L2 Cache (Shared Redis):**
```python
class MultiLevelCache:
    def __init__(self):
        self.l1 = L1Cache(max_size=1000, ttl=60)
        self.l2 = redis.Redis(host='redis-server')
    
    def get(self, key):
        # Try L1 first
        value = self.l1.get(key)
        if value is not None:
            return value
        
        # Try L2
        value = self.l2.get(key)
        if value is not None:
            # Promote to L1
            self.l1.set(key, value)
            return value
        
        return None
    
    def set(self, key, value, ttl=300):
        # Write to both levels
        self.l1.set(key, value)
        self.l2.set(key, value, ex=ttl)
    
    def invalidate(self, key):
        # Invalidate both levels
        self.l1.cache.pop(key, None)
        self.l2.delete(key)
```

### CDN and Edge Caching

**CDN Cache Headers:**
```python
from flask import Flask, make_response

app = Flask(__name__)

@app.route('/api/public/config')
def public_config():
    config = get_public_configuration()
    response = make_response(jsonify(config))
    
    # Cache at CDN for 1 hour
    response.headers['Cache-Control'] = 'public, max-age=3600'
    response.headers['ETag'] = generate_etag(config)
    
    return response

@app.route('/api/user/profile')  
def user_profile():
    profile = get_user_profile(session['user_id'])
    response = make_response(jsonify(profile))
    
    # Private cache only, 5 minutes
    response.headers['Cache-Control'] = 'private, max-age=300'
    
    return response
```

**Edge Cache Invalidation:**
```python
# Cloudflare API example
def invalidate_cdn_cache(urls):
    headers = {
        'X-Auth-Email': 'your-email@example.com',
        'X-Auth-Key': 'your-api-key',
        'Content-Type': 'application/json'
    }
    
    data = {
        'files': urls
    }
    
    response = requests.post(
        f'https://api.cloudflare.com/client/v4/zones/{zone_id}/purge_cache',
        headers=headers,
        json=data
    )
    
    return response.json()

# Usage
invalidate_cdn_cache([
    'https://example.com/api/public/config',
    'https://example.com/static/css/main.css'
])
```

## Cache Performance Patterns

### Cache Warming Strategies

**Predictive Pre-loading:**
```python
def warm_user_cache(user_id):
    """Pre-load commonly accessed user data"""
    
    # Load core user data
    user = database.get_user(user_id)
    cache.set(f"user:{user_id}", user, ttl=3600)
    
    # Load user's recent activity
    activity = database.get_user_activity(user_id, limit=50)
    cache.set(f"user_activity:{user_id}", activity, ttl=1800)
    
    # Load user's friends (for social features)
    friends = database.get_user_friends(user_id)
    cache.set(f"user_friends:{user_id}", friends, ttl=3600)

# Warm cache on user login
@app.route('/login', methods=['POST'])
def login():
    user = authenticate_user(request.form)
    if user:
        # Async cache warming (don't block login)
        background_task.delay(warm_user_cache, user.id)
        return redirect('/dashboard')
```

**Scheduled Cache Warming:**
```python
from celery import Celery
from celery.schedules import crontab

@celery.task
def warm_popular_content():
    """Pre-load popular content into cache"""
    
    # Get popular posts from last 24 hours
    popular_posts = database.get_popular_posts(hours=24, limit=100)
    
    for post in popular_posts:
        # Pre-load post data
        cache.set(f"post:{post.id}", post, ttl=3600)
        
        # Pre-load post comments
        comments = database.get_post_comments(post.id, limit=50)
        cache.set(f"post_comments:{post.id}", comments, ttl=1800)

# Schedule warming every hour
celery.conf.beat_schedule = {
    'warm-popular-content': {
        'task': 'warm_popular_content',
        'schedule': crontab(minute=0),  # Every hour
    },
}
```

### Cache Stampede Prevention

**The Problem:**
```
Cache expires at 12:00:00
12:00:01 - 1000 requests hit cache miss
12:00:01 - All 1000 requests query database
Database overload!
```

**Solution 1: Lock-Based Protection:**
```python
import threading
from contextlib import contextmanager

class StampedeProtectedCache:
    def __init__(self):
        self.cache = redis.Redis()
        self.locks = {}
        self.lock_mutex = threading.Lock()
    
    @contextmanager
    def get_lock(self, key):
        with self.lock_mutex:
            if key not in self.locks:
                self.locks[key] = threading.Lock()
            lock = self.locks[key]
        
        with lock:
            yield
    
    def get(self, key, loader_func, ttl=300):
        # Try cache first
        value = self.cache.get(key)
        if value is not None:
            return json.loads(value)
        
        # Only one thread loads data for this key
        with self.get_lock(key):
            # Double-check pattern
            value = self.cache.get(key)
            if value is not None:
                return json.loads(value)
            
            # Load data
            data = loader_func()
            self.cache.set(key, json.dumps(data), ex=ttl)
            return data
```

**Solution 2: Probabilistic Early Expiration:**
```python
import random
import time

def get_with_early_expiration(key, loader_func, ttl=300, beta=1.0):
    """
    Probabilistically refresh cache before expiration
    Based on research paper: "Optimal Probabilistic Cache Stampede Prevention"
    """
    
    cached_data = cache.get(key)
    if cached_data is None:
        # Cache miss - load and store
        data = loader_func()
        cache.set(key, data, ex=ttl)
        return data
    
    # Parse cached data with timestamp
    value, stored_time = cached_data['value'], cached_data['stored_time']
    age = time.time() - stored_time
    
    # Probabilistic early expiration
    # Higher beta = more aggressive early refresh
    if age > ttl * beta * random.random():
        # Refresh cache in background
        background_task.delay(refresh_cache_entry, key, loader_func, ttl)
    
    return value
```

**Solution 3: Stale-While-Revalidate:**
```python
def get_with_stale_while_revalidate(key, loader_func, ttl=300, stale_ttl=3600):
    """
    Serve stale data while refreshing in background
    """
    
    cached_data = cache.get(key)
    if cached_data is None:
        # Cache miss - load synchronously
        data = loader_func()
        cache.set(key, {
            'value': data,
            'stored_time': time.time(),
            'fresh': True
        }, ex=stale_ttl)
        return data
    
    age = time.time() - cached_data['stored_time']
    
    if age < ttl:
        # Data is fresh
        return cached_data['value']
    elif age < stale_ttl:
        # Data is stale but usable - refresh in background
        if cached_data.get('fresh', True):
            # Mark as stale and trigger refresh
            cached_data['fresh'] = False
            cache.set(key, cached_data, ex=stale_ttl - age)
            background_task.delay(refresh_cache_entry, key, loader_func, ttl)
        
        return cached_data['value']
    else:
        # Data too old - load synchronously
        data = loader_func()
        cache.set(key, {
            'value': data,
            'stored_time': time.time(),
            'fresh': True
        }, ex=stale_ttl)
        return data
```

## Advanced Caching Patterns

### Cache Partitioning

**Functional Partitioning:**
```python
class PartitionedCache:
    def __init__(self):
        # Different cache instances for different data types
        self.user_cache = redis.Redis(host='redis-users', db=0)
        self.content_cache = redis.Redis(host='redis-content', db=0)
        self.session_cache = redis.Redis(host='redis-sessions', db=0)
    
    def get_user(self, user_id):
        return self.user_cache.hgetall(f"user:{user_id}")
    
    def get_post(self, post_id):
        return self.content_cache.get(f"post:{post_id}")
    
    def get_session(self, session_id):
        return self.session_cache.get(f"session:{session_id}")
```

**Hash-Based Partitioning:**
```python
class ConsistentHashCache:
    def __init__(self, nodes):
        self.nodes = {}
        self.ring = {}
        for node in nodes:
            self.add_node(node)
    
    def hash(self, key):
        return hashlib.md5(key.encode()).hexdigest()
    
    def add_node(self, node):
        redis_client = redis.Redis(host=node['host'], port=node['port'])
        self.nodes[node['id']] = redis_client
        
        # Add multiple points on hash ring for better distribution
        for i in range(100):
            virtual_key = f"{node['id']}:{i}"
            hash_value = self.hash(virtual_key)
            self.ring[hash_value] = node['id']
    
    def get_node(self, key):
        hash_value = self.hash(key)
        # Find first node clockwise on ring
        for ring_key in sorted(self.ring.keys()):
            if ring_key >= hash_value:
                return self.nodes[self.ring[ring_key]]
        # Wrap around to first node
        return self.nodes[self.ring[sorted(self.ring.keys())[0]]]
    
    def get(self, key):
        node = self.get_node(key)
        return node.get(key)
    
    def set(self, key, value, **kwargs):
        node = self.get_node(key)
        return node.set(key, value, **kwargs)
```

### Write-Heavy Cache Optimization

**Write Buffering:**
```python
class BufferedCache:
    def __init__(self, flush_interval=1.0, buffer_size=1000):
        self.cache = redis.Redis()
        self.write_buffer = {}
        self.flush_interval = flush_interval
        self.buffer_size = buffer_size
        self.last_flush = time.time()
        self.buffer_lock = threading.Lock()
        
        # Start background flush thread
        threading.Thread(target=self._flush_worker, daemon=True).start()
    
    def set(self, key, value, **kwargs):
        with self.buffer_lock:
            self.write_buffer[key] = (value, kwargs, time.time())
            
            # Immediate flush if buffer full
            if len(self.write_buffer) >= self.buffer_size:
                self._flush_buffer()
    
    def _flush_worker(self):
        while True:
            time.sleep(self.flush_interval)
            if time.time() - self.last_flush > self.flush_interval:
                with self.buffer_lock:
                    if self.write_buffer:
                        self._flush_buffer()
    
    def _flush_buffer(self):
        if not self.write_buffer:
            return
        
        # Batch write to Redis
        pipe = self.cache.pipeline()
        for key, (value, kwargs, timestamp) in self.write_buffer.items():
            pipe.set(key, value, **kwargs)
        pipe.execute()
        
        self.write_buffer.clear()
        self.last_flush = time.time()
```

## When to Choose Different Caching Solutions

### Redis vs Memcached

**Choose Redis when:**
- **Rich data structures needed** (sets, sorted sets, lists)
- **Persistence required** (survive restarts)
- **Pub/sub functionality** needed
- **Lua scripting** required for atomic operations
- **Single-threaded simplicity** acceptable

**Choose Memcached when:**
- **Simple key-value caching** sufficient
- **Multi-threaded performance** needed
- **Lower memory overhead** critical
- **Distributed caching** with client-side sharding
- **Maximum throughput** for simple operations

### In-Memory vs Distributed Cache

**In-Memory (Application Cache) when:**
- **Ultra-low latency** required (<1ms)
- **Simple single-instance** applications
- **Memory usage controllable**
- **Cache coherency** not critical
**Distributed Cache when:** (continued)
- **Cache persistence** required
- **High availability** needed
- **Centralized cache management** beneficial

### Cache vs Database for Different Access Patterns

**Use Cache for:**
```
Access Pattern          Cache Type      Example
────────────────────────────────────────────────────────────
Read-heavy, static      CDN/Redis      Product catalogs
Read-heavy, dynamic     Redis/Memcached User profiles  
Computed results        Redis          Analytics dashboards
Session data           Redis/Memcached User sessions
Real-time counters     Redis          Page views, likes
Temporary data         Redis TTL      Email tokens
```

**Stay with Database for:**
```
Access Pattern          Reason              Example
──────────────────────────────────────────────────────────────
Write-heavy            Cache overhead      Transaction logs
Complex queries        Query optimization  Reporting queries
Strong consistency     ACID guarantees     Financial data
Audit requirements     Durability needs    Compliance data
Large datasets         Memory constraints  Historical archives
```

## Cache Performance Monitoring

### Key Metrics to Track

**Hit Rate Metrics:**
```python
class CacheMetrics:
    def __init__(self):
        self.hits = 0
        self.misses = 0
        self.start_time = time.time()
    
    def record_hit(self):
        self.hits += 1
    
    def record_miss(self):
        self.misses += 1
    
    def get_hit_rate(self):
        total = self.hits + self.misses
        return self.hits / total if total > 0 else 0
    
    def get_throughput(self):
        elapsed = time.time() - self.start_time
        total = self.hits + self.misses
        return total / elapsed if elapsed > 0 else 0

# Usage
metrics = CacheMetrics()

def cached_get(key, loader_func):
    value = cache.get(key)
    if value is not None:
        metrics.record_hit()
        return value
    
    metrics.record_miss()
    value = loader_func()
    cache.set(key, value)
    return value
```

**Latency Distribution:**
```python
import time
from collections import defaultdict, deque

class LatencyTracker:
    def __init__(self, window_size=1000):
        self.latencies = deque(maxlen=window_size)
        self.buckets = defaultdict(int)  # Histogram buckets
    
    def record_latency(self, latency_ms):
        self.latencies.append(latency_ms)
        
        # Update histogram
        if latency_ms < 1:
            self.buckets['<1ms'] += 1
        elif latency_ms < 5:
            self.buckets['1-5ms'] += 1
        elif latency_ms < 10:
            self.buckets['5-10ms'] += 1
        else:
            self.buckets['>10ms'] += 1
    
    def get_percentiles(self):
        if not self.latencies:
            return {}
        
        sorted_latencies = sorted(self.latencies)
        return {
            'p50': sorted_latencies[int(len(sorted_latencies) * 0.5)],
            'p95': sorted_latencies[int(len(sorted_latencies) * 0.95)],
            'p99': sorted_latencies[int(len(sorted_latencies) * 0.99)]
        }

# Context manager for automatic latency tracking
@contextmanager
def track_cache_latency(tracker):
    start_time = time.time()
    try:
        yield
    finally:
        latency_ms = (time.time() - start_time) * 1000
        tracker.record_latency(latency_ms)

# Usage
latency_tracker = LatencyTracker()

def cached_operation(key):
    with track_cache_latency(latency_tracker):
        return cache.get(key)
```

**Memory Usage Monitoring:**
```python
def get_redis_memory_stats():
    info = redis.info('memory')
    return {
        'used_memory': info['used_memory'],
        'used_memory_human': info['used_memory_human'],
        'used_memory_peak': info['used_memory_peak'],
        'used_memory_peak_human': info['used_memory_peak_human'],
        'memory_fragmentation_ratio': info.get('mem_fragmentation_ratio', 0),
        'maxmemory': info.get('maxmemory', 0),
        'maxmemory_human': info.get('maxmemory_human', 'unlimited')
    }

def analyze_key_memory_usage(pattern="*"):
    """Analyze memory usage by key pattern"""
    keys = redis.keys(pattern)
    memory_usage = {}
    
    for key in keys[:100]:  # Sample first 100 keys
        try:
            memory_usage[key] = redis.memory_usage(key)
        except:
            memory_usage[key] = 0  # Fallback for Redis versions without MEMORY command
    
    # Sort by memory usage
    return sorted(memory_usage.items(), key=lambda x: x[1], reverse=True)
```

## Cache Anti-Patterns and Pitfalls

### Common Anti-Patterns

**1. Cache Everything:**
```python
# ANTI-PATTERN: Caching data that's never accessed again
def cache_everything_antipattern():
    all_users = database.get_all_users()  # 1 million users
    for user in all_users:
        cache.set(f"user:{user.id}", user, ttl=3600)  # Waste of memory

# BETTER: Cache on demand
def cache_on_demand():
    def get_user(user_id):
        user = cache.get(f"user:{user_id}")
        if user is None:
            user = database.get_user(user_id)
            if user:
                cache.set(f"user:{user_id}", user, ttl=3600)
        return user
```

**2. Inconsistent TTLs:**
```python
# ANTI-PATTERN: Related data with different TTLs
cache.set("user:123", user_data, ttl=3600)       # 1 hour
cache.set("user:123:profile", profile, ttl=1800) # 30 minutes
# Profile expires before user, causing inconsistency

# BETTER: Consistent TTLs for related data
def cache_user_data(user_id, user_data, profile):
    ttl = 3600  # Consistent TTL
    cache.set(f"user:{user_id}", user_data, ttl=ttl)
    cache.set(f"user:{user_id}:profile", profile, ttl=ttl)
```

**3. Large Object Caching:**
```python
# ANTI-PATTERN: Caching huge objects
def cache_large_object_antipattern():
    large_report = generate_report()  # 10MB object
    cache.set("monthly_report", large_report)  # Network/memory overhead

# BETTER: Cache references or summaries
def cache_reference():
    report_id = generate_and_store_report()  # Store in file/S3
    cache.set("monthly_report_id", report_id, ttl=3600)
    
    # Or cache summary
    summary = generate_report_summary()  # Small object
    cache.set("monthly_report_summary", summary, ttl=3600)
```

**4. Cache Key Collisions:**
```python
# ANTI-PATTERN: Ambiguous cache keys
cache.set("user_123", data)     # user ID 123?
cache.set("post_123", data)     # post ID 123? Collision!

# BETTER: Namespaced keys
cache.set("user:123", user_data)
cache.set("post:123", post_data)
cache.set("session:123", session_data)
```

### Cache Poisoning Prevention

**Input Validation:**
```python
def safe_cache_key(user_input):
    """Sanitize user input for cache keys"""
    # Remove dangerous characters
    safe_input = re.sub(r'[^a-zA-Z0-9_:-]', '', str(user_input))
    
    # Limit length
    if len(safe_input) > 250:  # Redis key limit
        # Use hash for long keys
        safe_input = hashlib.sha256(safe_input.encode()).hexdigest()
    
    return safe_input

def get_user_posts(user_id, category):
    # Sanitize inputs
    safe_user_id = safe_cache_key(user_id)
    safe_category = safe_cache_key(category)
    
    cache_key = f"user_posts:{safe_user_id}:{safe_category}"
    return cache.get(cache_key)
```

**Content Validation:**
```python
def validate_cached_content(data, expected_schema):
    """Validate cached data hasn't been corrupted"""
    try:
        # Schema validation
        jsonschema.validate(data, expected_schema)
        
        # Checksum validation
        computed_checksum = hashlib.md5(json.dumps(data, sort_keys=True).encode()).hexdigest()
        if data.get('_checksum') != computed_checksum:
            raise ValueError("Checksum mismatch - data corruption detected")
        
        return True
    except (jsonschema.ValidationError, ValueError):
        return False

def secure_cache_get(key, expected_schema):
    data = cache.get(key)
    if data and validate_cached_content(data, expected_schema):
        return data
    
    # Invalid data - remove from cache
    cache.delete(key)
    return None
```

## Advanced Cache Warming Strategies

### Intelligent Pre-loading

**Machine Learning-Based Prediction:**
```python
import numpy as np
from sklearn.ensemble import RandomForestClassifier

class PredictiveCacheWarmer:
    def __init__(self):
        self.access_predictor = RandomForestClassifier()
        self.access_history = []
        self.trained = False
    
    def record_access(self, user_id, content_id, timestamp, context):
        """Record access for training"""
        self.access_history.append({
            'user_id': user_id,
            'content_id': content_id,
            'hour': timestamp.hour,
            'day_of_week': timestamp.weekday(),
            'context': context
        })
    
    def train_predictor(self):
        """Train ML model on access patterns"""
        if len(self.access_history) < 1000:
            return  # Need sufficient data
        
        # Feature engineering
        features = []
        labels = []
        
        for i, access in enumerate(self.access_history[:-1]):
            next_access = self.access_history[i + 1]
            
            feature_vector = [
                access['hour'],
                access['day_of_week'],
                hash(access['user_id']) % 1000,  # User category
                hash(access['content_id']) % 100  # Content category
            ]
            
            # Will this content be accessed again soon?
            time_diff = (next_access['timestamp'] - access['timestamp']).seconds
            will_access_soon = time_diff < 3600  # Within 1 hour
            
            features.append(feature_vector)
            labels.append(will_access_soon)
        
        self.access_predictor.fit(features, labels)
        self.trained = True
    
    def predict_cache_candidates(self, current_time):
        """Predict what should be cached"""
        if not self.trained:
            return []
        
        candidates = []
        
        # Generate predictions for potential cache candidates
        for user_id in self.get_active_users():
            for content_id in self.get_popular_content():
                feature_vector = [
                    current_time.hour,
                    current_time.weekday(),
                    hash(user_id) % 1000,
                    hash(content_id) % 100
                ]
                
                probability = self.access_predictor.predict_proba([feature_vector])[0][1]
                if probability > 0.7:  # High probability threshold
                    candidates.append((user_id, content_id, probability))
        
        return sorted(candidates, key=lambda x: x[2], reverse=True)[:100]

# Background task for predictive warming
@celery.task
def predictive_cache_warming():
    warmer = PredictiveCacheWarmer()
    candidates = warmer.predict_cache_candidates(datetime.now())
    
    for user_id, content_id, probability in candidates:
        cache_key = f"content:{user_id}:{content_id}"
        if not cache.exists(cache_key):
            # Load and cache content
            content = database.get_user_content(user_id, content_id)
            if content:
                cache.set(cache_key, content, ttl=3600)
```

**Collaborative Filtering for Cache Warming:**
```python
class CollaborativeCacheWarmer:
    def __init__(self):
        self.user_similarity = {}
        self.content_similarity = {}
    
    def build_similarity_matrix(self):
        """Build user and content similarity matrices"""
        # User-based collaborative filtering
        user_access_matrix = self.build_user_access_matrix()
        
        for user_a in user_access_matrix:
            for user_b in user_access_matrix:
                if user_a != user_b:
                    similarity = self.cosine_similarity(
                        user_access_matrix[user_a],
                        user_access_matrix[user_b]
                    )
                    self.user_similarity[user_a, user_b] = similarity
    
    def recommend_cache_content(self, user_id, top_k=10):
        """Recommend content to pre-cache for user"""
        similar_users = self.get_similar_users(user_id, top_k=5)
        
        recommended_content = {}
        for similar_user, similarity in similar_users:
            user_content = self.get_user_recent_access(similar_user)
            
            for content_id, access_count in user_content.items():
                if content_id not in recommended_content:
                    recommended_content[content_id] = 0
                recommended_content[content_id] += similarity * access_count
        
        # Sort by recommendation score
        return sorted(recommended_content.items(), key=lambda x: x[1], reverse=True)[:top_k]
```

## Cache Security Considerations

### Access Control and Authentication

**Redis AUTH and ACLs:**
```bash
# Redis 6.0+ ACL configuration
redis-cli ACL SETUSER cache_reader on >read_password ~cache:* +get +mget
redis-cli ACL SETUSER cache_writer on >write_password ~cache:* +get +set +del +expire
redis-cli ACL SETUSER admin on >admin_password ~* +@all
```

**Application-Level Access Control:**
```python
class SecureCache:
    def __init__(self, redis_client, user_context):
        self.redis = redis_client
        self.user = user_context
    
    def _check_access(self, key, operation):
        """Check if user can perform operation on key"""
        # Parse namespace from key
        namespace = key.split(':')[0]
        
        permissions = {
            'user': ['read', 'write'] if self.user.id == key.split(':')[1] else ['read'],
            'public': ['read'],
            'admin': ['read', 'write'] if self.user.is_admin else []
        }
        
        allowed_ops = permissions.get(namespace, [])
        if operation not in allowed_ops:
            raise PermissionError(f"User {self.user.id} cannot {operation} {namespace} data")
    
    def get(self, key):
        self._check_access(key, 'read')
        return self.redis.get(key)
    
    def set(self, key, value, **kwargs):
        self._check_access(key, 'write')
        return self.redis.set(key, value, **kwargs)
```

### Data Encryption at Rest

**Transparent Encryption:**
```python
import cryptography.fernet

class EncryptedCache:
    def __init__(self, redis_client, encryption_key):
        self.redis = redis_client
        self.cipher = Fernet(encryption_key)
    
    def set(self, key, value, **kwargs):
        # Encrypt sensitive data
        if self._is_sensitive(key):
            encrypted_value = self.cipher.encrypt(json.dumps(value).encode())
            value = encrypted_value.decode()
        
        return self.redis.set(key, value, **kwargs)
    
    def get(self, key):
        value = self.redis.get(key)
        if value is None:
            return None
        
        # Decrypt sensitive data
        if self._is_sensitive(key):
            try:
                decrypted_value = self.cipher.decrypt(value.encode())
                return json.loads(decrypted_value.decode())
            except:
                return None  # Decryption failed
        
        return value
    
    def _is_sensitive(self, key):
        sensitive_namespaces = ['user_pii', 'payment', 'session']
        namespace = key.split(':')[0]
        return namespace in sensitive_namespaces
```

---

**The Key Insight:** Caching is fundamentally about **trading consistency for performance**. The art lies in understanding your application's tolerance for stale data and designing cache strategies that optimize for your specific **consistency**, **performance**, and **reliability** requirements.

**Success Patterns:**
- **Start simple** - Basic TTL-based caching covers 80% of use cases
- **Monitor religiously** - Hit rates, latency, memory usage
- **Invalidate conservatively** - It's better to over-invalidate than serve stale data
- **Plan for failures** - Cache should enhance performance, not become a dependency

**What would you like to explore next?** We could dive deep into:
- **Databases & Storage Systems** - How data is actually stored and retrieved
- **System Architecture Patterns** - Microservices, event-driven architecture
- **Observability & Monitoring** - Metrics, logging, tracing
- **Container Orchestration** - Kubernetes, Docker, service mesh