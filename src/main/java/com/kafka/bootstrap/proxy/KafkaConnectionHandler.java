package com.kafka.bootstrap.proxy;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
public class KafkaConnectionHandler implements Runnable {
    
    private final Socket clientSocket;
    private final String targetHost;
    private final int targetPort;
    private final int proxyPort;
    private final String proxyHost;
    
    // Track correlation IDs of metadata requests
    private final Set<Integer> metadataRequestCorrelationIds = ConcurrentHashMap.newKeySet();
    
    public KafkaConnectionHandler(Socket clientSocket, String targetHost, int targetPort, String proxyHost, int proxyPort) {
        this.clientSocket = clientSocket;
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        this.proxyHost = proxyHost;
        this.proxyPort = proxyPort;
    }
    
    @Override
    public void run() {
        Socket brokerSocket = null;
        try {
            // Connect to the real Kafka broker
            brokerSocket = new Socket(targetHost, targetPort);
            log.info("Connected to broker {}:{}", targetHost, targetPort);
            
            // Get streams
            InputStream clientIn = clientSocket.getInputStream();
            OutputStream clientOut = clientSocket.getOutputStream();
            InputStream brokerIn = brokerSocket.getInputStream();
            OutputStream brokerOut = brokerSocket.getOutputStream();
            
            // Create threads for bidirectional forwarding
            Thread clientToBroker = new Thread(() -> forwardData(clientIn, brokerOut, "Client -> Broker", false));
            Thread brokerToClient = new Thread(() -> forwardData(brokerIn, clientOut, "Broker -> Client", true));
            
            clientToBroker.start();
            brokerToClient.start();
            
            // Wait for both threads to complete
            clientToBroker.join();
            brokerToClient.join();
            
        } catch (Exception e) {
            log.error("Error handling connection from {}: {}", 
                clientSocket.getRemoteSocketAddress(), e.getMessage());
        } finally {
            closeQuietly(clientSocket);
            closeQuietly(brokerSocket);
            log.info("Connection closed for {}", clientSocket.getRemoteSocketAddress());
        }
    }
    
    private void forwardData(InputStream in, OutputStream out, String direction, boolean isResponse) {
        byte[] buffer = new byte[8192];
        int bytesRead;
        
        try {
            while ((bytesRead = in.read(buffer)) != -1) {
                byte[] dataToSend = buffer;
                int lengthToSend = bytesRead;
                
                // Intercept metadata requests and responses
                if (bytesRead >= 8) {
                    if (!isResponse) {
                        // Track metadata requests (API key = 3)
                        trackMetadataRequest(buffer, bytesRead);
                    } else {
                        // Only rewrite responses that correspond to metadata requests
                        byte[] modifiedData = rewriteMetadataResponseIfNeeded(buffer, bytesRead);
                        if (modifiedData != null) {
                            dataToSend = modifiedData;
                            lengthToSend = modifiedData.length;
                            log.info("✓ Metadata response rewritten: brokers updated to {}:{}", proxyHost, proxyPort);
                        }
                    }
                }
                
                // Log the data being forwarded
                logKafkaProtocol(dataToSend, lengthToSend, direction);
                
                // Forward to destination
                out.write(dataToSend, 0, lengthToSend);
                out.flush();
            }
        } catch (IOException e) {
            log.debug("Connection closed for {}: {}", direction, e.getMessage());
        }
    }
    
    private void trackMetadataRequest(byte[] data, int length) {
        try {
            if (length < 12) return;
            
            ByteBuffer buffer = ByteBuffer.wrap(data);
            int messageSize = buffer.getInt();
            short apiKey = buffer.getShort();
            short apiVersion = buffer.getShort();
            int correlationId = buffer.getInt();
            
            // Track metadata requests (API key = 3)
            if (apiKey == 3) {
                metadataRequestCorrelationIds.add(correlationId);
                log.info("→ Tracked Metadata Request (API Key: 3, Correlation ID: {})", correlationId);
            }
            
        } catch (Exception e) {
            log.debug("Error tracking request: {}", e.getMessage());
        }
    }
    
    private byte[] rewriteMetadataResponseIfNeeded(byte[] data, int length) {
        try {
            if (length < 12) return null;
            
            ByteBuffer buffer = ByteBuffer.wrap(data);
            int messageSize = buffer.getInt();
            int correlationId = buffer.getInt();
            
            // Only process if this correlation ID corresponds to a metadata request
            if (!metadataRequestCorrelationIds.remove(correlationId)) {
                return null; // Not a metadata response
            }
            
            log.info("← Processing Metadata Response (Correlation ID: {})", correlationId);
            
            // Now parse and rewrite the metadata response
            return rewriteMetadataResponse(data, length, correlationId);
            
        } catch (Exception e) {
            log.debug("Error checking metadata response: {}", e.getMessage());
            return null;
        }
    }
    
    private byte[] rewriteMetadataResponse(byte[] data, int length, int correlationId) {
        try {
            ByteBuffer buffer = ByteBuffer.wrap(data);
            buffer.position(8); // Skip message size and correlation ID
            
            // Try to parse as metadata response
            if (buffer.remaining() < 8) return null;
            
            int throttleTime = buffer.getInt();
            int brokerCount = buffer.getInt();
            
            // Validate broker count (reasonable range)
            if (brokerCount < 0 || brokerCount > 100) {
                log.warn("Invalid broker count: {}, skipping rewrite", brokerCount);
                return null;
            }
            
            log.info("╔════════════════════════════════════════════════════════════════╗");
            log.info("║  REWRITING METADATA RESPONSE                                    ║");
            log.info("║  Correlation ID: {}                                             ", String.format("%-42d║", correlationId));
            log.info("║  Broker Count: {}                                               ", String.format("%-44d║", brokerCount));
            
            // Create a new buffer for the modified response
            ByteBuffer newBuffer = ByteBuffer.allocate(8192);
            newBuffer.putInt(0); // Placeholder for message size
            newBuffer.putInt(correlationId);
            newBuffer.putInt(throttleTime);
            newBuffer.putInt(brokerCount); // Same broker count
            
            // Rewrite each broker with proxy address
            for (int i = 0; i < brokerCount && buffer.remaining() >= 4; i++) {
                int nodeId = buffer.getInt();
                
                // Original host
                short hostLength = buffer.getShort();
                if (hostLength < 0 || hostLength > 256 || buffer.remaining() < hostLength) {
                    log.warn("Invalid host length: {}, aborting rewrite", hostLength);
                    return null;
                }
                
                byte[] originalHost = new byte[hostLength];
                buffer.get(originalHost);
                String origHostStr = new String(originalHost, StandardCharsets.UTF_8);
                
                int originalPort = buffer.getInt();
                
                log.info("║  Broker #{}: [Node {}] {}:{} → {}:{}                           ", 
                         i + 1, nodeId, origHostStr, originalPort, proxyHost, String.format("%-11d║", proxyPort));
                
                // Rack (nullable string)
                short rackLength = buffer.getShort();
                byte[] rack = null;
                if (rackLength >= 0 && buffer.remaining() >= rackLength) {
                    rack = new byte[rackLength];
                    buffer.get(rack);
                }
                
                // Write modified broker info
                newBuffer.putInt(nodeId);
                byte[] newHostBytes = proxyHost.getBytes(StandardCharsets.UTF_8);
                newBuffer.putShort((short) newHostBytes.length);
                newBuffer.put(newHostBytes);
                newBuffer.putInt(proxyPort); // Replace with proxy port
                
                // Copy rack info
                if (rack != null) {
                    newBuffer.putShort((short) rack.length);
                    newBuffer.put(rack);
                } else {
                    newBuffer.putShort((short) -1);
                }
            }
            
            // Copy the rest of the response (cluster ID, controller, topics, etc.)
            int remainingBytes = buffer.remaining();
            if (remainingBytes > 0) {
                byte[] remaining = new byte[remainingBytes];
                buffer.get(remaining);
                newBuffer.put(remaining);
            }
            
            // Update message size
            int newMessageSize = newBuffer.position() - 4;
            newBuffer.putInt(0, newMessageSize);
            
            log.info("║  Message size: {} bytes                                         ", String.format("%-42d║", newMessageSize));
            log.info("╚════════════════════════════════════════════════════════════════╝");
            
            byte[] result = new byte[newBuffer.position()];
            System.arraycopy(newBuffer.array(), 0, result, 0, newBuffer.position());
            return result;
            
        } catch (Exception e) {
            log.error("Error rewriting metadata response: {}", e.getMessage());
            return null;
        }
    }
    
    private void logKafkaProtocol(byte[] data, int length, String direction) {
        try {
            boolean isResponse = direction.contains("Broker -> Client");
            
            log.info("");
            log.info("╔════════════════════════════════════════════════════════════════╗");
            log.info("║  {} ", String.format("%-60s", direction) + "║");
            log.info("╠════════════════════════════════════════════════════════════════╣");
            log.info("║  Total Bytes: {}", String.format("%-49d", length) + "║");
            
            if (length >= 4) {
                // First 4 bytes are the message size in Kafka protocol
                ByteBuffer buffer = ByteBuffer.wrap(data, 0, 4);
                int messageSize = buffer.getInt();
                log.info("║  Kafka Message Size: {}", String.format("%-42d", messageSize) + "║");
            }
            
            if (isResponse) {
                // Parse response
                parseResponse(data, length);
            } else if (length >= 8) {
                // Parse request
                ByteBuffer buffer = ByteBuffer.wrap(data, 4, 4);
                short apiKey = buffer.getShort();
                short apiVersion = buffer.getShort();
                String apiName = getApiKeyName(apiKey);
                log.info("╠════════════════════════════════════════════════════════════════╣");
                log.info("║  API Call: {}", String.format("%-52s", apiName) + "║");
                log.info("║  API Key: {} | API Version: {}", String.format("%-30d", apiKey), String.format("%-17d", apiVersion) + "║");
                
                // Parse additional details based on API key
                if (length > 12) {
                    log.info("╠════════════════════════════════════════════════════════════════╣");
                    parseApiSpecificData(data, length, apiKey, apiVersion);
                }
            }
            
            log.info("╠════════════════════════════════════════════════════════════════╣");
            log.info("║  Raw Data (Hex Format)                                          ║");
            log.info("╠════════════════════════════════════════════════════════════════╣");
            
            // Log hex dump with ASCII representation
            int dumpLength = Math.min(256, length);
            for (int i = 0; i < dumpLength; i += 16) {
                StringBuilder hex = new StringBuilder("║  ");
                StringBuilder ascii = new StringBuilder(" | ");
                
                // Hex representation
                for (int j = 0; j < 16 && (i + j) < dumpLength; j++) {
                    hex.append(String.format("%02x ", data[i + j]));
                    char c = (char) data[i + j];
                    ascii.append(c >= 32 && c < 127 ? c : '.');
                }
                
                // Pad if less than 16 bytes
                while (hex.length() < 52) {
                    hex.append("   ");
                }
                
                log.info("{}{}", hex, ascii.toString() + String.format("%" + (16 - (dumpLength - i > 16 ? 16 : dumpLength - i)) + "s", "") + " ║");
            }
            
            if (length > dumpLength) {
                log.info("║  ... ({} more bytes not shown) ...", String.format("%-37d", length - dumpLength) + "║");
            }
            
            log.info("╚════════════════════════════════════════════════════════════════╝");
            log.info("");
            
        } catch (Exception e) {
            log.debug("Error parsing Kafka protocol: {}", e.getMessage());
        }
    }
    
    private void parseResponse(byte[] data, int length) {
        try {
            if (length < 8) return;
            
            ByteBuffer buffer = ByteBuffer.wrap(data);
            buffer.position(4); // Skip message size
            
            int correlationId = buffer.getInt();
            log.info("╠════════════════════════════════════════════════════════════════╣");
            log.info("║  RESPONSE - Correlation ID: {}", String.format("%-36d", correlationId) + "║");
            
            // Check if this is a tracked metadata response
            if (metadataRequestCorrelationIds.contains(correlationId)) {
                log.info("║  Response Type: METADATA RESPONSE (tracked)                     ║");
                
                // Try to parse metadata response details
                if (buffer.remaining() > 20) {
                    int savedPosition = buffer.position();
                    try {
                        parseMetadataResponse(buffer, correlationId);
                    } catch (Exception e) {
                        buffer.position(savedPosition);
                        log.info("║  (Unable to parse metadata details)                             ║");
                    }
                }
            } else {
                log.info("║  Response Type: Other API Response                              ║");
            }
            
        } catch (Exception e) {
            log.debug("Error parsing response: {}", e.getMessage());
        }
    }
    
    private void parseMetadataResponse(ByteBuffer buffer, int correlationId) {
        try {
            log.info("║  Response Type: METADATA RESPONSE                               ║");
            log.info("╠════════════════════════════════════════════════════════════════╣");
            
            // Throttle time (4 bytes)
            if (buffer.remaining() >= 4) {
                int throttleTime = buffer.getInt();
                log.info("║  Throttle Time: {} ms", String.format("%-44d", throttleTime) + "║");
            }
            
            // Brokers array
            if (buffer.remaining() >= 4) {
                int brokerCount = buffer.getInt();
                log.info("║  Broker Count: {}", String.format("%-45d", brokerCount) + "║");
                
                for (int i = 0; i < brokerCount && i < 5 && buffer.remaining() >= 4; i++) {
                    int nodeId = buffer.getInt();
                    
                    // Host string
                    if (buffer.remaining() >= 2) {
                        short hostLength = buffer.getShort();
                        if (hostLength > 0 && hostLength < 256 && buffer.remaining() >= hostLength) {
                            byte[] hostBytes = new byte[hostLength];
                            buffer.get(hostBytes);
                            String host = new String(hostBytes, "UTF-8");
                            
                            // Port
                            if (buffer.remaining() >= 4) {
                                int port = buffer.getInt();
                                log.info("║    Broker #{}: [Node={}] {}:{}", i + 1, nodeId, host, String.format("%-27d", port) + "║");
                            }
                            
                            // Rack (nullable string) - skip for now
                            if (buffer.remaining() >= 2) {
                                short rackLength = buffer.getShort();
                                if (rackLength > 0 && buffer.remaining() >= rackLength) {
                                    buffer.position(buffer.position() + rackLength);
                                }
                            }
                        }
                    }
                }
            }
            
            // Cluster ID
            if (buffer.remaining() >= 2) {
                short clusterIdLength = buffer.getShort();
                if (clusterIdLength > 0 && clusterIdLength < 256 && buffer.remaining() >= clusterIdLength) {
                    byte[] clusterIdBytes = new byte[clusterIdLength];
                    buffer.get(clusterIdBytes);
                    String clusterId = new String(clusterIdBytes, "UTF-8");
                    log.info("╠════════════════════════════════════════════════════════════════╣");
                    log.info("║  Cluster ID: {}", String.format("%-49s", clusterId) + "║");
                }
            }
            
            // Controller ID
            if (buffer.remaining() >= 4) {
                int controllerId = buffer.getInt();
                log.info("║  Controller ID: {}", String.format("%-44d", controllerId) + "║");
            }
            
            // Topics array
            if (buffer.remaining() >= 4) {
                int topicCount = buffer.getInt();
                log.info("╠════════════════════════════════════════════════════════════════╣");
                log.info("║  Topic Metadata Count: {}", String.format("%-39d", topicCount) + "║");
                
                for (int i = 0; i < topicCount && i < 10 && buffer.remaining() >= 2; i++) {
                    // Error code
                    short errorCode = buffer.getShort();
                    
                    // Topic name
                    if (buffer.remaining() >= 2) {
                        short topicNameLength = buffer.getShort();
                        if (topicNameLength > 0 && topicNameLength < 256 && buffer.remaining() >= topicNameLength) {
                            byte[] topicNameBytes = new byte[topicNameLength];
                            buffer.get(topicNameBytes);
                            String topicName = new String(topicNameBytes, "UTF-8");
                            
                            log.info("║  ─────────────────────────────────────────────────────────────  ║");
                            log.info("║  Topic #{}: {}", i + 1, String.format("%-50s", topicName) + "║");
                            log.info("║    Error Code: {}", String.format("%-47d", errorCode) + "║");
                            
                            // Is internal (1 byte boolean)
                            if (buffer.remaining() >= 1) {
                                byte isInternal = buffer.get();
                                log.info("║    Is Internal: {}", String.format("%-46s", isInternal == 1 ? "true" : "false") + "║");
                            }
                            
                            // Partitions array
                            if (buffer.remaining() >= 4) {
                                int partitionCount = buffer.getInt();
                                log.info("║    Partition Count: {}", String.format("%-40d", partitionCount) + "║");
                                
                                for (int p = 0; p < partitionCount && p < 5 && buffer.remaining() >= 10; p++) {
                                    short partitionErrorCode = buffer.getShort();
                                    int partitionId = buffer.getInt();
                                    int leader = buffer.getInt();
                                    
                                    log.info("║      Partition #{}: ID={}, Leader={}, Error={}", p + 1, partitionId, leader, String.format("%-13d", partitionErrorCode) + "║");
                                    
                                    // Replicas array
                                    if (buffer.remaining() >= 4) {
                                        int replicaCount = buffer.getInt();
                                        if (buffer.remaining() >= replicaCount * 4) {
                                            StringBuilder replicas = new StringBuilder();
                                            for (int r = 0; r < replicaCount && r < 10; r++) {
                                                replicas.append(buffer.getInt());
                                                if (r < replicaCount - 1) replicas.append(",");
                                            }
                                            log.info("║        Replicas: [{}]", String.format("%-39s", replicas.toString()) + "║");
                                        }
                                    }
                                    
                                    // ISR array
                                    if (buffer.remaining() >= 4) {
                                        int isrCount = buffer.getInt();
                                        if (buffer.remaining() >= isrCount * 4) {
                                            StringBuilder isr = new StringBuilder();
                                            for (int r = 0; r < isrCount && r < 10; r++) {
                                                isr.append(buffer.getInt());
                                                if (r < isrCount - 1) isr.append(",");
                                            }
                                            log.info("║        ISR: [{}]", String.format("%-44s", isr.toString()) + "║");
                                        }
                                    }
                                    
                                    // Offline replicas array (skip)
                                    if (buffer.remaining() >= 4) {
                                        int offlineCount = buffer.getInt();
                                        if (buffer.remaining() >= offlineCount * 4) {
                                            buffer.position(buffer.position() + offlineCount * 4);
                                        }
                                    }
                                }
                                
                                if (partitionCount > 5) {
                                    log.info("║      ... ({} more partitions) ...", String.format("%-32d", partitionCount - 5) + "║");
                                }
                            }
                        }
                    }
                }
                
                if (topicCount > 10) {
                    log.info("║  ... ({} more topics) ...", String.format("%-38d", topicCount - 10) + "║");
                }
            }
            
        } catch (Exception e) {
            log.debug("Error parsing metadata response: {}", e.getMessage());
        }
    }
    
    private void parseApiSpecificData(byte[] data, int length, short apiKey, short apiVersion) {
        try {
            ByteBuffer buffer = ByteBuffer.wrap(data);
            buffer.position(8); // Skip message size, api key, and api version
            
            // Correlation ID (4 bytes)
            if (buffer.remaining() >= 4) {
                int correlationId = buffer.getInt();
                log.info("║  Correlation ID: {}", String.format("%-45d", correlationId) + "║");
            }
            
            // Client ID (variable length string)
            if (buffer.remaining() >= 2) {
                short clientIdLength = buffer.getShort();
                if (clientIdLength > 0 && clientIdLength < 256 && buffer.remaining() >= clientIdLength) {
                    byte[] clientIdBytes = new byte[clientIdLength];
                    buffer.get(clientIdBytes);
                    String clientId = new String(clientIdBytes, "UTF-8");
                    log.info("║  Client ID: {}", String.format("%-49s", clientId) + "║");
                }
            }
            
            // API-specific parsing
            switch (apiKey) {
                case 0: // Produce
                    parseProduceRequest(buffer);
                    break;
                case 1: // Fetch
                    parseFetchRequest(buffer);
                    break;
                case 3: // Metadata
                    parseMetadataRequest(buffer);
                    break;
                case 18: // ApiVersions
                    log.info("║  Request Type: API Versions Request                             ║");
                    break;
            }
            
        } catch (Exception e) {
            log.debug("Error parsing API specific data: {}", e.getMessage());
        }
    }
    
    private void parseProduceRequest(ByteBuffer buffer) {
        try {
            if (buffer.remaining() >= 6) {
                short acks = buffer.getShort();
                int timeout = buffer.getInt();
                log.info("║  Produce Request - Acks: {} | Timeout: {} ms", String.format("%d", acks), String.format("%-19d", timeout) + "║");
            }
        } catch (Exception e) {
            log.debug("Error parsing Produce request: {}", e.getMessage());
        }
    }
    
    private void parseFetchRequest(ByteBuffer buffer) {
        try {
            if (buffer.remaining() >= 12) {
                int maxWaitTime = buffer.getInt();
                int minBytes = buffer.getInt();
                log.info("║  Fetch Request - Max Wait: {} ms | Min Bytes: {}", String.format("%d", maxWaitTime), String.format("%-13d", minBytes) + "║");
            }
        } catch (Exception e) {
            log.debug("Error parsing Fetch request: {}", e.getMessage());
        }
    }
    
    private void parseMetadataRequest(ByteBuffer buffer) {
        try {
            log.info("║  REQUEST TYPE: METADATA REQUEST                                 ║");
            log.info("╠════════════════════════════════════════════════════════════════╣");
            
            if (buffer.remaining() >= 4) {
                int topicCount = buffer.getInt();
                log.info("║  Topics Requested: {}", String.format("%-43d", topicCount) + "║");
                
                if (topicCount == -1) {
                    log.info("║  → Requesting metadata for ALL topics                           ║");
                } else {
                    // Try to extract topic names
                    for (int i = 0; i < topicCount && i < 10 && buffer.remaining() >= 2; i++) {
                        short topicNameLength = buffer.getShort();
                        if (topicNameLength > 0 && topicNameLength < 256 && buffer.remaining() >= topicNameLength) {
                            byte[] topicNameBytes = new byte[topicNameLength];
                            buffer.get(topicNameBytes);
                            String topicName = new String(topicNameBytes, "UTF-8");
                            log.info("║ Topic Name   #{}: {}", i + 1, String.format("%-54s", topicName) + "║");
                        }
                    }
                    
                    if (topicCount > 10) {
                        log.info("║    ... ({} more topics) ...", String.format("%-38d", topicCount - 10) + "║");
                    }
                }
            }
            
            // Allow auto topic creation
            if (buffer.remaining() >= 1) {
                byte allowAutoTopicCreation = buffer.get();
                log.info("║  Allow Auto Topic Creation: {}", String.format("%-32s", allowAutoTopicCreation == 1 ? "true" : "false") + "║");
            }
            
        } catch (Exception e) {
            log.debug("Error parsing Metadata request: {}", e.getMessage());
        }
    }
    
    private String getApiKeyName(short apiKey) {
        // Kafka API keys - comprehensive list
        return switch (apiKey) {
            case 0 -> "Produce Request";
            case 1 -> "Fetch Request";
            case 2 -> "ListOffsets Request";
            case 3 -> "Metadata Request";
            case 4 -> "LeaderAndIsr Request";
            case 5 -> "StopReplica Request";
            case 6 -> "UpdateMetadata Request";
            case 7 -> "ControlledShutdown Request";
            case 8 -> "OffsetCommit Request";
            case 9 -> "OffsetFetch Request";
            case 10 -> "FindCoordinator Request";
            case 11 -> "JoinGroup Request";
            case 12 -> "Heartbeat Request";
            case 13 -> "LeaveGroup Request";
            case 14 -> "SyncGroup Request";
            case 15 -> "DescribeGroups Request";
            case 16 -> "ListGroups Request";
            case 17 -> "SaslHandshake Request";
            case 18 -> "ApiVersions Request";
            case 19 -> "CreateTopics Request";
            case 20 -> "DeleteTopics Request";
            case 21 -> "DeleteRecords Request";
            case 22 -> "InitProducerId Request";
            case 23 -> "OffsetForLeaderEpoch Request";
            case 24 -> "AddPartitionsToTxn Request";
            case 25 -> "AddOffsetsToTxn Request";
            case 26 -> "EndTxn Request";
            case 27 -> "WriteTxnMarkers Request";
            case 28 -> "TxnOffsetCommit Request";
            case 29 -> "DescribeAcls Request";
            case 30 -> "CreateAcls Request";
            case 31 -> "DeleteAcls Request";
            case 32 -> "DescribeConfigs Request";
            case 33 -> "AlterConfigs Request";
            case 34 -> "AlterReplicaLogDirs Request";
            case 35 -> "DescribeLogDirs Request";
            case 36 -> "SaslAuthenticate Request";
            case 37 -> "CreatePartitions Request";
            case 38 -> "CreateDelegationToken Request";
            case 39 -> "RenewDelegationToken Request";
            case 40 -> "ExpireDelegationToken Request";
            case 41 -> "DescribeDelegationToken Request";
            case 42 -> "DeleteGroups Request";
            default -> "Unknown API Key (" + apiKey + ")";
        };
    }
    
    private void closeQuietly(Socket socket) {
        if (socket != null && !socket.isClosed()) {
            try {
                socket.close();
            } catch (IOException e) {
                log.debug("Error closing socket: {}", e.getMessage());
            }
        }
    }
}
