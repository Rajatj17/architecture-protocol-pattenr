# Server-Sent Events (SSE): HTTP-Based Real-Time Streaming - Deep Dive

SSE represents an elegant solution to the "server-initiated communication" problem by staying within the HTTP model. Instead of upgrading the protocol like WebSockets, SSE uses **persistent HTTP connections** with a **standardized streaming format**.

## The SSE Philosophy

### HTTP-Native Real-Time Communication

**Core Concept:** Use HTTP's persistent connection capability with a specialized content type that browsers can interpret as a real-time event stream.

**Key Insight:** You don't need to abandon HTTP to get server-initiated communication - you just need to keep the HTTP response "open" and stream data through it.

**The SSE Trade-off:**
- **Gain:** Simplicity, HTTP ecosystem compatibility, automatic reconnection
- **Lose:** Bidirectional communication, binary data support, custom framing

## Protocol Mechanics

### HTTP Foundation

**SSE Request (Client):**
```http
GET /events HTTP/1.1
Host: api.example.com
Accept: text/event-stream
Cache-Control: no-cache
Connection: keep-alive
Last-Event-ID: 1234
```

**SSE Response (Server):**
```http
HTTP/1.1 200 OK
Content-Type: text/event-stream
Cache-Control: no-cache
Connection: keep-alive
Access-Control-Allow-Origin: *
```

**Critical Headers:**
- **text/event-stream:** MIME type that triggers SSE parsing in browsers
- **Cache-Control: no-cache:** Prevents intermediary caching
- **Connection: keep-alive:** Maintains persistent connection

### Event Stream Format

**Basic Event Structure:**
```
field: value\n
field: value\n
\n
```

**Standard Field Types:**
- **data:** The event payload (can appear multiple lines for multiline data)
- **event:** Event type name (default is "message")  
- **id:** Unique event identifier (used for reconnection)
- **retry:** Reconnection timeout in milliseconds

**Event Examples:**
```
data: Hello World\n\n

data: {"user": "john", "message": "Hello"}\n
data: {"timestamp": 1635789123}\n\n

event: userJoin\n
data: {"user": "alice"}\n
id: 1001\n\n

event: heartbeat\n
data: ping\n
retry: 30000\n\n
```

### Multiline Data Handling

**Single Field, Multiple Lines:**
```
data: {\n
data:   "user": "john",\n
data:   "message": "Hello World"\n
data: }\n\n
```

**Browser Reconstruction:**
The browser joins multiple `data:` lines with `\n` characters:
```json
{
  "user": "john", 
  "message": "Hello World"
}
```

## Client-Side Mechanics

### EventSource API

**Connection Management:**
```javascript
const eventSource = new EventSource('/events');

// Connection states
eventSource.readyState === EventSource.CONNECTING  // 0
eventSource.readyState === EventSource.OPEN        // 1  
eventSource.readyState === EventSource.CLOSED      // 2
```

**Event Handling:**
```javascript
// Default message events
eventSource.onmessage = function(event) {
    const data = JSON.parse(event.data);
    console.log('Received:', data);
    console.log('Event ID:', event.lastEventId);
};

// Custom event types
eventSource.addEventListener('userJoin', function(event) {
    const user = JSON.parse(event.data);
    displayUserJoined(user);
});

// Connection lifecycle
eventSource.onopen = function(event) {
    console.log('Connection opened');
};

eventSource.onerror = function(event) {
    console.log('Connection error, state:', eventSource.readyState);
};
```

### Automatic Reconnection

**Built-in Reconnection Logic:**
1. **Connection lost** → Browser automatically attempts reconnection
2. **Exponential backoff** → 1s, 3s, 7s, 15s, 31s... (capped at ~3 minutes)
3. **Last-Event-ID header** → Sent on reconnection for event replay
4. **retry field** → Server can override reconnection timeout

**Reconnection Flow:**
```
Client                    Server
  |                         |
  |----GET /events--------> |
  |                         |
  |<---event stream-------- |
  |<---id: 100------------- |
  |<---id: 101------------- |
  |                         |
  X [connection lost]       |
  |                         |  
  |----GET /events--------> | (with Last-Event-ID: 101)
  |                         |
  |<---event replay-------- | (events after 101)
  |<---id: 102------------- |
```

**Server-Side Event Replay:**
```javascript
// Server tracks last sent event ID per client
app.get('/events', (req, res) => {
    const lastEventId = req.headers['last-event-id'];
    
    // Replay missed events
    if (lastEventId) {
        const missedEvents = getEventsSince(parseInt(lastEventId));
        missedEvents.forEach(event => {
            res.write(`id: ${event.id}\n`);
            res.write(`data: ${JSON.stringify(event.data)}\n\n`);
        });
    }
    
    // Continue with live events...
});
```

## Server-Side Implementation Patterns

### Connection Management

**Persistent Connection Handling:**
The key challenge is maintaining long-lived HTTP responses without timing out.

**Critical Server Configuration:**
- **Disable response buffering** - events must be sent immediately
- **Keep-alive timeouts** - longer than client retry intervals  
- **Proxy timeouts** - configure intermediaries for long connections
- **Memory management** - track and clean up abandoned connections

**Connection Cleanup:**
```javascript
const connections = new Set();

app.get('/events', (req, res) => {
    // SSE headers
    res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache', 
        'Connection': 'keep-alive',
        'Access-Control-Allow-Origin': '*'
    });
    
    // Track connection
    connections.add(res);
    
    // Cleanup on disconnect
    req.on('close', () => {
        connections.delete(res);
    });
    
    req.on('aborted', () => {
        connections.delete(res);
    });
});

// Broadcast to all connections
function broadcast(data) {
    const deadConnections = [];
    
    for (const res of connections) {
        try {
            res.write(`data: ${JSON.stringify(data)}\n\n`);
        } catch (error) {
            // Connection died
            deadConnections.push(res);
        }
    }
    
    // Clean up dead connections
    deadConnections.forEach(res => connections.delete(res));
}
```

### Event Buffering and Replay

**Event Store Pattern:**
```javascript
class EventStore {
    constructor(maxEvents = 1000) {
        this.events = [];
        this.maxEvents = maxEvents;
        this.currentId = 0;
    }
    
    addEvent(data, eventType = 'message') {
        const event = {
            id: ++this.currentId,
            type: eventType,
            data: data,
            timestamp: Date.now()
        };
        
        this.events.push(event);
        
        // Maintain buffer size
        if (this.events.length > this.maxEvents) {
            this.events.shift();
        }
        
        return event;
    }
    
    getEventsSince(lastId) {
        return this.events.filter(event => event.id > lastId);
    }
    
    formatEvent(event) {
        let formatted = '';
        if (event.type !== 'message') {
            formatted += `event: ${event.type}\n`;
        }
        formatted += `id: ${event.id}\n`;
        formatted += `data: ${JSON.stringify(event.data)}\n\n`;
        return formatted;
    }
}
```

## Advanced SSE Features

### Custom Event Types

**Semantic Event Organization:**
```
event: stockPrice\n
data: {"symbol": "AAPL", "price": 150.25}\n\n

event: stockVolume\n  
data: {"symbol": "AAPL", "volume": 1000000}\n\n

event: marketClose\n
data: {"timestamp": 1635789600}\n\n
```

**Client-Side Event Routing:**
```javascript
eventSource.addEventListener('stockPrice', handlePriceUpdate);
eventSource.addEventListener('stockVolume', handleVolumeUpdate);  
eventSource.addEventListener('marketClose', handleMarketClose);

function handlePriceUpdate(event) {
    const priceData = JSON.parse(event.data);
    updatePriceDisplay(priceData.symbol, priceData.price);
}
```

### Cross-Origin Considerations

**CORS Headers for SSE:**
```javascript
res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'Access-Control-Allow-Origin': 'https://example.com',
    'Access-Control-Allow-Credentials': 'true',
    'Access-Control-Expose-Headers': 'Last-Event-ID'
});
```

**Credential Handling:**
```javascript
// Include cookies/auth headers
const eventSource = new EventSource('/events', {
    withCredentials: true
});
```

### Compression and Efficiency

**gzip Compression:**
SSE streams can be compressed, but with considerations:
- **Flush frequently** - ensure events aren't buffered in compression
- **Small messages** - compression overhead may not be worth it
- **Proxy behavior** - some proxies buffer compressed streams

## Performance Characteristics

### Connection Overhead

**Per-Connection Resources:**
- **HTTP connection state:** ~4-8KB
- **Response buffer:** ~8-64KB  
- **Application state:** Variable (event history, subscriptions)
- **Keep-alive timers:** Minimal CPU overhead

**Scaling Limits:**
- **Memory-bound:** Event buffers and connection tracking
- **File descriptor limits:** OS limits on open connections
- **Proxy timeouts:** Intermediary connection limits

### Latency Analysis

**Message Delivery Path:**
```
Event Generated → Server Buffer → Network → Browser Processing → Application

Typical Latency:
├─ Server processing: 0.1-1ms
├─ Network RTT: 1-100ms (dominant)  
├─ Browser parsing: 0.1-1ms
└─ Event dispatch: 0.1ms
```

**Compared to Polling:**
- **SSE:** ~1-5ms after event generation
- **Short polling:** 0-polling_interval (average: interval/2)
- **Long polling:** ~1-5ms (similar to SSE) but with connection overhead

## SSE vs WebSockets vs Polling

### Capability Matrix

```
Feature              SSE    WebSocket   Short Poll   Long Poll
─────────────────────────────────────────────────────────────
Server→Client        ✓      ✓          ✓           ✓
Client→Server        ✗      ✓          ✓           ✓  
Reconnection         Auto   Manual     N/A         Manual
Binary Data          ✗      ✓          ✓           ✓
HTTP Caching         ✓      ✗          ✓           ✗
Proxy Friendly       ✓      ±          ✓           ±
Connection Overhead  Low    Low        High        Medium
Latency             Low    Low        High        Low
```

### Decision Framework

**Choose SSE when:**
- **Server→Client only** - no need for bidirectional communication
- **HTTP ecosystem** - want to leverage HTTP infrastructure
- **Automatic reconnection** - don't want to implement reconnection logic
- **Simple deployment** - fewer proxy/firewall configuration issues
- **Text data only** - JSON, HTML, or other text formats

**Choose WebSockets when:**
- **Bidirectional required** - client needs to send frequent updates
- **Binary data** - media, files, or custom binary protocols
- **Custom protocols** - need application-specific framing
- **High frequency** - thousands of messages per second
- **Low latency critical** - every millisecond matters

**Choose HTTP Polling when:**
- **Infrequent updates** - long periods between data changes
- **Simple architecture** - want stateless server design
- **Caching beneficial** - responses can be cached effectively
- **High reliability** - can't afford connection state issues

## Real-World Use Cases

### Live Dashboard Updates

**Stock Price Feeds:**
```
event: price\n
data: {"AAPL": 150.25, "GOOGL": 2800.50}\n
id: 1001\n\n

event: volume\n  
data: {"AAPL": 1000000, "GOOGL": 500000}\n
id: 1002\n\n
```

**System Monitoring:**
```
event: cpu\n
data: {"usage": 75.2, "cores": [70, 80, 75, 72]}\n\n

event: memory\n
data: {"total": 16384, "used": 12288, "available": 4096}\n\n
```

### Live Content Updates

**News Feeds:** New articles pushed as they're published
**Sports Scores:** Real-time game updates and statistics  
**Social Media:** Live activity feeds and notifications

### Collaborative Applications

**Document Editing:** Real-time cursor positions and text changes (receive-only)
**Comment Systems:** New comments appear immediately
**Notification Systems:** Push alerts and system messages

## Limitations and Considerations

### Browser Limitations

**Connection Limits:**
- **6 connections per domain** (HTTP/1.1)
- **Shared with other HTTP requests** 
- **Solution:** Use subdomains or HTTP/2

**Memory Usage:**
- **Event history buffered** in browser
- **Large payloads accumulate** over time
- **Mitigation:** Periodic reconnection to clear buffer

### Network Considerations

**Proxy Timeouts:**
Many proxies terminate idle connections after 60-300 seconds.

**Solution Strategies:**
- **Heartbeat events** - send periodic keep-alive messages
- **Proxy configuration** - increase timeout values
- **CDN settings** - configure edge nodes for streaming

**Mobile Networks:**
- **Connection drops** during network switches
- **Battery optimization** may suspend connections
- **Automatic reconnection helps** but increases battery usage

---

**The Key Insight:** SSE provides **80% of WebSocket benefits** with **20% of the complexity**. It's the pragmatic choice when you need server-initiated communication but can live within HTTP's constraints.

Ready to complete our protocol tour? We've covered the spectrum from **simple request-response** (HTTP) to **full-duplex streaming** (WebSockets) to **server-initiated streaming** (SSE). Each solves different communication patterns in the modern web architecture.