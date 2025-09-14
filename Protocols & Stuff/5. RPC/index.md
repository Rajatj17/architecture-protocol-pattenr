# RPC: Remote Procedure Call - Deep Dive

RPC is one of the most fundamental concepts in distributed systems - the idea that you can call a function on a remote machine as if it were local. While seemingly simple, RPC involves complex challenges around **network failures**, **data serialization**, **service discovery**, and **distributed system semantics**.

## The Core RPC Concept

### Local vs Remote Procedure Calls

**Local Function Call:**
```python
def calculate_tax(price, rate):
    return price * rate

# Direct memory access, deterministic
result = calculate_tax(100.0, 0.08)  # Always returns 8.0
```

**Remote Procedure Call:**
```python
# Client perspective - looks identical!
result = tax_service.calculate_tax(100.0, 0.08)

# But underneath:
# 1. Serialize parameters
# 2. Send over network
# 3. Remote execution
# 4. Serialize result
# 5. Return over network
# 6. Deserialize result
```

### The RPC Illusion vs Reality

**The Illusion:** Remote calls work just like local calls
**The Reality:** Network introduces fundamental differences

**Failure Modes that don't exist locally:**
- **Network partitions:** Can't reach the server
- **Timeouts:** Call takes too long
- **Partial failures:** Request sent but response lost
- **Server failures:** Remote process crashes mid-execution

## RPC Architecture Components

### Core Components Stack

```
┌─────────────────────────────────────────────────┐
│               Application Layer                 │
│  (Business Logic - Client & Server)           │
├─────────────────────────────────────────────────┤
│               RPC Framework                     │
│  (Stub Generation, Error Handling, Routing)   │
├─────────────────────────────────────────────────┤
│            Serialization Layer                  │
│  (Protocol Buffers, JSON, XML, Binary)        │
├─────────────────────────────────────────────────┤
│            Transport Protocol                   │
│        (HTTP, TCP, UDP, QUIC)                  │
├─────────────────────────────────────────────────┤
│              Network Layer                      │
│           (IP, Routing, DNS)                   │
└─────────────────────────────────────────────────┘
```

### Client-Side Components

**Stub/Proxy Generation:**
```python
# Generated client stub
class TaxServiceStub:
    def __init__(self, transport):
        self.transport = transport
    
    def calculate_tax(self, price, rate):
        # Serialize request
        request = self._serialize_request('calculate_tax', {
            'price': price,
            'rate': rate
        })
        
        # Send over transport
        response = self.transport.send(request)
        
        # Handle errors
        if response.has_error():
            raise RPCException(response.error)
        
        # Deserialize and return
        return self._deserialize_response(response)
```

**Service Discovery:**
```python
class ServiceRegistry:
    def resolve(self, service_name):
        # Static configuration
        # DNS-based discovery  
        # Service mesh registry
        # Consul/etcd lookup
        return ServiceEndpoint(host, port, protocol)

# Usage
registry = ServiceRegistry()
endpoint = registry.resolve("tax-service")
stub = TaxServiceStub(endpoint)
```

### Server-Side Components

**Service Implementation:**
```python
class TaxServiceImpl:
    def calculate_tax(self, price, rate):
        if price < 0 or rate < 0:
            raise ValueError("Price and rate must be non-negative")
        return price * rate

# Server framework
class RPCServer:
    def __init__(self):
        self.services = {}
    
    def register_service(self, service_name, implementation):
        self.services[service_name] = implementation
    
    def handle_request(self, request):
        try:
            # Deserialize request
            service_name, method_name, params = self._parse_request(request)
            
            # Route to service
            service = self.services[service_name]
            method = getattr(service, method_name)
            
            # Execute
            result = method(**params)
            
            # Serialize response
            return self._serialize_response(result)
            
        except Exception as e:
            return self._serialize_error(e)
```

## Serialization Deep Dive

### Binary Serialization

**Protocol Buffers (protobuf):**
```protobuf
syntax = "proto3";

message TaxRequest {
  double price = 1;
  double rate = 2;
}

message TaxResponse {
  double tax_amount = 1;
}

service TaxService {
  rpc CalculateTax(TaxRequest) returns (TaxResponse);
}
```

**Binary Encoding:**
```
TaxRequest{price: 100.0, rate: 0.08}

Wire format:
09 00 00 00 00 00 00 59 40  // field 1: double 100.0
11 47 AE 14 7A E1 47 A4 3F  // field 2: double 0.08
```

**Advantages:**
- **Compact:** ~50% smaller than JSON
- **Fast:** No parsing overhead
- **Schema evolution:** Backward/forward compatibility
- **Type safety:** Compile-time validation

**Apache Avro:**
```json
{
  "type": "record",
  "name": "TaxRequest",
  "fields": [
    {"name": "price", "type": "double"},
    {"name": "rate", "type": "double"}
  ]
}
```

**Schema Evolution:**
```json
{
  "type": "record",
  "name": "TaxRequest", 
  "fields": [
    {"name": "price", "type": "double"},
    {"name": "rate", "type": "double"},
    {"name": "jurisdiction", "type": ["null", "string"], "default": null}
  ]
}
```

### Text-Based Serialization

**JSON-RPC 2.0:**
```json
// Request
{
  "jsonrpc": "2.0",
  "method": "calculate_tax",
  "params": {
    "price": 100.0,
    "rate": 0.08
  },
  "id": "1"
}

// Response
{
  "jsonrpc": "2.0", 
  "result": 8.0,
  "id": "1"
}

// Error Response
{
  "jsonrpc": "2.0",
  "error": {
    "code": -32602,
    "message": "Invalid params",
    "data": "Rate must be between 0 and 1"
  },
  "id": "1"
}
```

**XML-RPC:**
```xml
<!-- Request -->
<methodCall>
  <methodName>calculate_tax</methodName>
  <params>
    <param><value><double>100.0</double></value></param>
    <param><value><double>0.08</double></value></param>
  </params>
</methodCall>

<!-- Response -->
<methodResponse>
  <params>
    <param><value><double>8.0</double></value></param>
  </params>
</methodResponse>
```

## Transport Protocols

### HTTP-Based RPC

**JSON-RPC over HTTP:**
```http
POST /api/tax HTTP/1.1
Host: service.example.com
Content-Type: application/json
Content-Length: 98

{
  "jsonrpc": "2.0",
  "method": "calculate_tax", 
  "params": {"price": 100.0, "rate": 0.08},
  "id": "1"
}
```

**Advantages:**
- **Firewall friendly:** Uses standard HTTP ports
- **Tooling:** Existing HTTP infrastructure (proxies, load balancers)
- **Debugging:** Human-readable protocols
- **Caching:** HTTP caching for idempotent operations

**Disadvantages:**
- **Overhead:** HTTP headers add ~500 bytes per request
- **Connection overhead:** TCP handshake per request (HTTP/1.1 without keep-alive)
- **Head-of-line blocking:** HTTP/1.1 sequential processing

### TCP-Based RPC

**Custom Binary Protocol:**
```
┌─────────────────────────────────────────────────────────┐
│                    Frame Header                         │
├──────────────┬─────────────┬──────────────┬─────────────┤
│   Magic      │   Version   │  Message ID  │   Length    │
│  (4 bytes)   │  (2 bytes)  │  (4 bytes)   │ (4 bytes)   │
├──────────────┴─────────────┴──────────────┴─────────────┤
│                     Method Name                         │
│                  (variable length)                      │
├─────────────────────────────────────────────────────────┤
│                     Parameters                          │
│                 (serialized payload)                    │
└─────────────────────────────────────────────────────────┘
```

**Connection Management:**
```python
class RPCConnection:
    def __init__(self, host, port):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.connect((host, port))
        self.message_id = 0
        self.pending_requests = {}  # Track outstanding requests
    
    def call(self, method, params):
        msg_id = self._next_message_id()
        
        # Send request
        request = self._serialize_request(msg_id, method, params)
        self.socket.sendall(request)
        
        # Wait for response (could be async)
        response = self._read_response()
        
        if response.message_id != msg_id:
            raise RPCException("Message ID mismatch")
            
        return response.result
```

### UDP-Based RPC

**Sun RPC (ONC RPC):**
```c
// XDR (External Data Representation)
struct tax_request {
    double price;
    double rate;
};

struct tax_response {
    double tax_amount;
};

program TAX_PROG {
    version TAX_VERS {
        tax_response CALCULATE_TAX(tax_request) = 1;
    } = 1;
} = 0x20000001;
```

**Characteristics:**
- **Connectionless:** No connection setup overhead
- **Fast:** Single packet request/response for small messages
- **Unreliable:** Must handle packet loss at application layer
- **Stateless:** Each request is independent

## Error Handling and Semantics

### RPC Failure Modes

**Network Failures:**
```python
class NetworkError(RPCException):
    """Connection failed, host unreachable, etc."""
    pass

class TimeoutError(RPCException):
    """Request timed out - unknown if executed"""
    pass

class ServiceUnavailableError(RPCException):
    """Service temporarily unavailable"""
    pass
```

**Application Failures:**
```python
class ApplicationError(RPCException):
    """Server processed request but returned error"""
    def __init__(self, code, message, details=None):
        self.code = code
        self.message = message
        self.details = details
```

### Call Semantics

**At-Most-Once Semantics:**
```python
def at_most_once_call(stub, method, params, timeout=30):
    """
    Call is executed 0 or 1 times.
    Safe for non-idempotent operations.
    """
    try:
        return stub.call(method, params, timeout=timeout)
    except TimeoutError:
        # Unknown if call executed - don't retry
        raise
    except NetworkError:
        # Call definitely not executed - safe to retry
        return stub.call(method, params, timeout=timeout)
```

**At-Least-Once Semantics:**
```python
def at_least_once_call(stub, method, params, max_retries=3):
    """
    Call is executed 1 or more times.
    Only safe for idempotent operations.
    """
    for attempt in range(max_retries):
        try:
            return stub.call(method, params)
        except (TimeoutError, NetworkError) as e:
            if attempt == max_retries - 1:
                raise
            time.sleep(2 ** attempt)  # Exponential backoff
```

**Exactly-Once Semantics:**
```python
class ExactlyOnceRPCService:
    def __init__(self):
        self.executed_requests = {}  # request_id -> result cache
        self.request_locks = {}      # request_id -> lock
    
    def handle_request(self, request_id, method, params):
        # Check if already executed
        if request_id in self.executed_requests:
            return self.executed_requests[request_id]
        
        # Acquire lock to prevent duplicate execution
        with self._get_lock(request_id):
            # Double-check after acquiring lock
            if request_id in self.executed_requests:
                return self.executed_requests[request_id]
            
            # Execute and cache result
            result = self._execute_method(method, params)
            self.executed_requests[request_id] = result
            return result
```

## Advanced RPC Patterns

### Asynchronous RPC

**Callback-Based:**
```python
class AsyncRPCStub:
    def calculate_tax_async(self, price, rate, callback):
        def response_handler(response):
            if response.has_error():
                callback(None, response.error)
            else:
                callback(response.result, None)
        
        self._send_async_request('calculate_tax', {
            'price': price, 
            'rate': rate
        }, response_handler)

# Usage
def on_tax_calculated(result, error):
    if error:
        print(f"Error: {error}")
    else:
        print(f"Tax: ${result}")

stub.calculate_tax_async(100.0, 0.08, on_tax_calculated)
```

**Future/Promise-Based:**
```python
import asyncio

class AsyncRPCStub:
    async def calculate_tax(self, price, rate):
        request_id = self._generate_request_id()
        
        # Create future for this request
        future = asyncio.Future()
        self.pending_futures[request_id] = future
        
        # Send request
        await self._send_request(request_id, 'calculate_tax', {
            'price': price,
            'rate': rate
        })
        
        # Wait for response
        return await future

# Usage
async def main():
    result = await stub.calculate_tax(100.0, 0.08)
    print(f"Tax: ${result}")
```

### Streaming RPC

**Server Streaming:**
```python
class StreamingTaxService:
    def calculate_taxes_for_items(self, items):
        """Generator that yields tax calculations"""
        for item in items:
            tax = item.price * item.tax_rate
            yield TaxCalculation(
                item_id=item.id,
                tax_amount=tax,
                total=item.price + tax
            )

# Client usage  
for tax_calc in stub.calculate_taxes_for_items(shopping_cart):
    print(f"Item {tax_calc.item_id}: ${tax_calc.tax_amount} tax")
```

**Bidirectional Streaming:**
```python
class InteractiveTaxService:
    def interactive_tax_session(self, request_stream):
        """Process tax calculations interactively"""
        for request in request_stream:
            if request.command == "CALCULATE":
                result = request.price * request.rate
                yield TaxResponse(result=result)
            elif request.command == "SET_RATE":
                self.default_rate = request.rate
                yield TaxResponse(message="Rate updated")
            elif request.command == "END":
                break
```

### Batch RPC

**Request Batching:**
```python
class BatchRPCStub:
    def __init__(self):
        self.batch_queue = []
        self.batch_timer = None
    
    def calculate_tax(self, price, rate, callback):
        # Add to batch
        self.batch_queue.append({
            'method': 'calculate_tax',
            'params': {'price': price, 'rate': rate},
            'callback': callback
        })
        
        # Schedule batch send if not already scheduled
        if not self.batch_timer:
            self.batch_timer = Timer(0.1, self._send_batch)
            self.batch_timer.start()
    
    def _send_batch(self):
        if not self.batch_queue:
            return
            
        # Send all requests in single RPC call
        batch_request = {
            'method': 'batch_calculate_tax',
            'params': [req['params'] for req in self.batch_queue]
        }
        
        results = self.transport.send(batch_request)
        
        # Distribute results to callbacks
        for request, result in zip(self.batch_queue, results):
            request['callback'](result)
        
        self.batch_queue.clear()
        self.batch_timer = None
```

## Service Discovery and Load Balancing

### Service Discovery Patterns

**Static Configuration:**
```yaml
services:
  tax-service:
    endpoints:
      - host: tax1.example.com
        port: 8080
        weight: 100
      - host: tax2.example.com  
        port: 8080
        weight: 100
```

**DNS-Based Discovery:**
```python
import dns.resolver

class DNSServiceDiscovery:
    def resolve_service(self, service_name):
        try:
            # SRV record: _service._tcp.domain.com
            srv_records = dns.resolver.resolve(f'_{service_name}._tcp.company.com', 'SRV')
            
            endpoints = []
            for record in srv_records:
                endpoints.append(ServiceEndpoint(
                    host=str(record.target),
                    port=record.port,
                    weight=record.weight,
                    priority=record.priority
                ))
            
            return sorted(endpoints, key=lambda x: x.priority)
        except dns.resolver.NXDOMAIN:
            raise ServiceNotFoundError(f"Service {service_name} not found")
```

**Registry-Based Discovery (Consul):**
```python
import consul

class ConsulServiceDiscovery:
    def __init__(self):
        self.consul = consul.Consul()
    
    def register_service(self, service_name, host, port, health_check_url):
        self.consul.agent.service.register(
            name=service_name,
            service_id=f"{service_name}-{host}-{port}",
            address=host,
            port=port,
            check=consul.Check.http(health_check_url, interval="10s")
        )
    
    def discover_services(self, service_name):
        _, services = self.consul.health.service(service_name, passing=True)
        
        endpoints = []
        for service in services:
            endpoints.append(ServiceEndpoint(
                host=service['Service']['Address'],
                port=service['Service']['Port']
            ))
        
        return endpoints
```

### Load Balancing Strategies

**Round Robin:**
```python
class RoundRobinLoadBalancer:
    def __init__(self, endpoints):
        self.endpoints = endpoints
        self.current = 0
    
    def choose_endpoint(self):
        if not self.endpoints:
            raise NoEndpointsAvailableError()
        
        endpoint = self.endpoints[self.current]
        self.current = (self.current + 1) % len(self.endpoints)
        return endpoint
```

**Weighted Round Robin:**
```python
class WeightedRoundRobinLoadBalancer:
    def __init__(self, endpoints):
        # Create weighted list: endpoint with weight 3 appears 3 times
        self.weighted_endpoints = []
        for endpoint in endpoints:
            for _ in range(endpoint.weight):
                self.weighted_endpoints.append(endpoint)
        
        self.current = 0
    
    def choose_endpoint(self):
        endpoint = self.weighted_endpoints[self.current]
        self.current = (self.current + 1) % len(self.weighted_endpoints)
        return endpoint
```

**Least Connections:**
```python
class LeastConnectionsLoadBalancer:
    def __init__(self, endpoints):
        self.endpoint_stats = {
            endpoint: {'active_connections': 0}
            for endpoint in endpoints
        }
    
    def choose_endpoint(self):
        # Choose endpoint with fewest active connections
        return min(self.endpoint_stats.keys(), 
                  key=lambda ep: self.endpoint_stats[ep]['active_connections'])
    
    def on_request_start(self, endpoint):
        self.endpoint_stats[endpoint]['active_connections'] += 1
    
    def on_request_end(self, endpoint):
        self.endpoint_stats[endpoint]['active_connections'] -= 1
```

## RPC Framework Evolution

### First Generation: Sun RPC (1984)

**Characteristics:**
- **XDR serialization:** Platform-neutral data representation
- **UDP-based:** Lightweight, connectionless
- **Code generation:** rpcgen tool
- **NFS foundation:** Network File System built on Sun RPC

**Example:**
```c
// tax.x (RPC interface definition)
struct tax_request {
    double price;
    double rate;
};

struct tax_response {
    double tax_amount;
};

program TAX_PROGRAM {
    version TAX_VERSION {
        tax_response CALCULATE_TAX(tax_request) = 1;
    } = 1;
} = 100001;
```

### Second Generation: CORBA (1991)

**Characteristics:**
- **Language independent:** IDL (Interface Definition Language)
- **Object-oriented:** Remote object invocation
- **Rich features:** Transactions, security, naming service
- **Complex:** High learning curve, heavy runtime

**IDL Example:**
```idl
// tax.idl
module TaxService {
    interface TaxCalculator {
        double calculate_tax(in double price, in double rate)
            raises (InvalidArgumentException);
    };
};
```

### Third Generation: Web Services (2000s)

**SOAP (Simple Object Access Protocol):**
```xml
<!-- WSDL Definition -->
<definitions targetNamespace="http://example.com/tax">
  <types>
    <xsd:schema>
      <xsd:element name="CalculateTaxRequest">
        <xsd:complexType>
          <xsd:sequence>
            <xsd:element name="price" type="xsd:double"/>
            <xsd:element name="rate" type="xsd:double"/>
          </xsd:sequence>
        </xsd:complexType>
      </xsd:element>
    </xsd:schema>
  </types>
  
  <portType name="TaxServicePortType">
    <operation name="CalculateTax">
      <input message="CalculateTaxRequest"/>
      <output message="CalculateTaxResponse"/>
    </operation>
  </portType>
</definitions>
```

### Fourth Generation: Modern RPC (2010s+)

**Characteristics:**
- **HTTP/2 based:** Multiplexing, streaming, efficiency
- **Binary serialization:** Protocol Buffers, Avro
- **Multi-language:** Strong code generation
- **Cloud-native:** Service mesh integration

**Examples:**
- **gRPC:** Google's high-performance RPC framework
- **Apache Thrift:** Facebook's scalable cross-language services
- **Apache Avro RPC:** Schema evolution support

## Performance Considerations

### Latency Components

**RPC Call Latency Breakdown:**
```
Total Latency = Serialization + Network + Deserialization + Processing

Typical breakdown:
├─ Serialization: 0.1-1ms
├─ Network RTT: 1-100ms (dominant factor)
├─ Deserialization: 0.1-1ms  
└─ Processing: 0.1-1000ms (application dependent)
```

### Optimization Strategies

**Connection Pooling:**
```python
class ConnectionPool:
    def __init__(self, host, port, pool_size=10):
        self.pool = Queue(maxsize=pool_size)
        for _ in range(pool_size):
            conn = self._create_connection(host, port)
            self.pool.put(conn)
    
    def get_connection(self):
        return self.pool.get(timeout=5.0)
    
    def return_connection(self, conn):
        if conn.is_healthy():
            self.pool.put(conn)
        else:
            # Replace unhealthy connection
            new_conn = self._create_connection()
            self.pool.put(new_conn)
```

**Request Pipelining:**
```python
class PipelinedRPCClient:
    def __init__(self, connection):
        self.connection = connection
        self.pending_requests = {}
        self.request_queue = Queue()
        self.response_thread = Thread(target=self._response_handler)
        
    def call_async(self, method, params):
        request_id = self._generate_id()
        future = Future()
        
        self.pending_requests[request_id] = future
        self.request_queue.put((request_id, method, params))
        
        return future
    
    def _response_handler(self):
        while True:
            response = self.connection.read_response()
            future = self.pending_requests.pop(response.id)
            future.set_result(response.result)
```

**Caching:**
```python
from functools import lru_cache

class CachingRPCStub:
    def __init__(self, stub):
        self.stub = stub
    
    @lru_cache(maxsize=1000)
    def get_tax_rate(self, jurisdiction):
        """Cache tax rates as they change infrequently"""
        return self.stub.get_tax_rate(jurisdiction)
    
    def calculate_tax(self, price, jurisdiction):
        """Use cached rate for calculation"""
        rate = self.get_tax_rate(jurisdiction)
        return price * rate
```

## When to Choose RPC

**RPC excels when:**
- **Type safety matters:** Compile-time interface validation
- **Performance critical:** Binary serialization, efficient transport
- **Multi-language support:** Consistent client generation
- **Function-oriented APIs:** Natural mapping to business operations
- **Internal services:** Control over both client and server

**Consider REST when:**
- **Web clients:** Browser compatibility, HTTP ecosystem
- **Resource-oriented:** CRUD operations on entities
- **Caching important:** HTTP caching infrastructure
- **Third-party integration:** Universal HTTP support
- **Simpler tooling:** Wide availability of HTTP tools

**Consider Message Queues when:**
- **Decoupling required:** Async, fire-and-forget messaging
- **Reliability critical:** Persistent queues, guaranteed delivery
- **Variable load:** Queue buffering handles traffic spikes
- **Event-driven architecture:** Publishing events to multiple consumers

---

RPC bridges the gap between **local programming** and **distributed systems**, making remote calls feel natural while handling the complexity of network communication. The evolution from Sun RPC to modern gRPC shows how the core concept remains valuable while adapting to new performance and scalability requirements.

Ready to dive into **WebSockets** next? This will show us a completely different approach - **persistent, bidirectional communication** that breaks away from the traditional request-response pattern.