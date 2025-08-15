package com.gradlemedium204.awsintegration.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkBytes;
import com.gradlemedium204.awsintegration.config.AwsProperties;
import com.gradlemedium204.awsintegration.model.DynamoDbItem;
import com.gradlemedium204.awsintegration.exception.DynamoDbException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Service class for DynamoDB operations including CRUD operations and table management.
 * Implements the NoSqlDatabase interface to provide standardized operations for DynamoDB.
 * 
 * This service handles interactions with AWS DynamoDB and provides error handling and
 * conversion between DynamoDB items and application model objects.
 */
@Service
public class DynamoDbService implements NoSqlDatabase {
    
    private static final Logger logger = LoggerFactory.getLogger(DynamoDbService.class);
    
    private final DynamoDbClient dynamoDbClient;
    private final AwsProperties awsProperties;
    
    /**
     * Constructs a DynamoDbService with required AWS client and properties.
     * 
     * @param dynamoDbClient DynamoDB client for AWS operations
     * @param awsProperties AWS configuration properties
     */
    @Autowired
    public DynamoDbService(DynamoDbClient dynamoDbClient, AwsProperties awsProperties) {
        this.dynamoDbClient = dynamoDbClient;
        this.awsProperties = awsProperties;
        logger.info("DynamoDbService initialized with endpoint: {}", 
                awsProperties.getDynamoDbEndpoint() != null ? 
                awsProperties.getDynamoDbEndpoint() : "default AWS endpoint");
    }
    
    /**
     * {@inheritDoc}
     * 
     * This implementation converts the DynamoDbItem to AWS SDK's attribute value map
     * and uses PutItemRequest to store the item in DynamoDB.
     */
    @Override
    public void putItem(DynamoDbItem item) {
        if (item == null) {
            throw new IllegalArgumentException("Item cannot be null");
        }
        
        String tableName = item.getTableName();
        if (tableName == null || tableName.isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        
        try {
            Map<String, AttributeValue> attributeMap = convertToAttributeValueMap(item);
            
            // Apply versioning if enabled
            if (item.getVersion() != null) {
                item.incrementVersion();
                attributeMap.put("version", AttributeValue.builder().n(item.getVersion().toString()).build());
            }
            
            PutItemRequest putItemRequest = PutItemRequest.builder()
                    .tableName(tableName)
                    .item(attributeMap)
                    .build();
            
            dynamoDbClient.putItem(putItemRequest);
            logger.debug("Successfully put item in table: {}, partition key: {}", 
                    tableName, item.getPartitionKey());
            
        } catch (AwsServiceException e) {
            logger.error("Failed to put item in DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Failed to put item in DynamoDB", e, tableName);
        } catch (Exception e) {
            logger.error("Unexpected error putting item in DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Unexpected error putting item in DynamoDB", e, tableName);
        }
    }
    
    /**
     * {@inheritDoc}
     * 
     * This implementation creates a GetItemRequest with the provided keys and
     * retrieves the item from DynamoDB.
     */
    @Override
    public DynamoDbItem getItem(String tableName, String partitionKey, String sortKey) {
        if (tableName == null || tableName.isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        if (partitionKey == null || partitionKey.isEmpty()) {
            throw new IllegalArgumentException("Partition key cannot be null or empty");
        }
        
        try {
            Map<String, AttributeValue> key = new HashMap<>();
            key.put("id", AttributeValue.builder().s(partitionKey).build()); // Assuming primary key attribute name is "id"
            
            if (sortKey != null && !sortKey.isEmpty()) {
                key.put("sortKey", AttributeValue.builder().s(sortKey).build()); // Assuming sort key attribute name is "sortKey"
            }
            
            GetItemRequest getItemRequest = GetItemRequest.builder()
                    .tableName(tableName)
                    .key(key)
                    .build();
            
            GetItemResponse result = dynamoDbClient.getItem(getItemRequest);
            
            if (result.item() == null || result.item().isEmpty()) {
                logger.debug("No item found in table: {} with partition key: {} and sort key: {}", 
                        tableName, partitionKey, sortKey);
                return null;
            }
            
            DynamoDbItem item = convertFromAttributeValueMap(result.item(), tableName);
            item.setPartitionKey(partitionKey);
            item.setSortKey(sortKey);
            
            return item;
            
        } catch (AwsServiceException e) {
            logger.error("Failed to get item from DynamoDB table: {}, partition key: {}, error: {}", 
                    tableName, partitionKey, e.getMessage());
            throw new DynamoDbException("Failed to get item from DynamoDB", e, tableName);
        } catch (Exception e) {
            logger.error("Unexpected error getting item from DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Unexpected error getting item from DynamoDB", e, tableName);
        }
    }
    
    /**
     * {@inheritDoc}
     * 
     * This implementation uses UpdateItemRequest to modify an existing item
     * or create a new one if it doesn't exist.
     */
    @Override
    public void updateItem(DynamoDbItem item) {
        if (item == null) {
            throw new IllegalArgumentException("Item cannot be null");
        }
        
        String tableName = item.getTableName();
        if (tableName == null || tableName.isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        
        if (item.getPartitionKey() == null || item.getPartitionKey().isEmpty()) {
            throw new IllegalArgumentException("Partition key cannot be null or empty");
        }
        
        try {
            // Create key for the item
            Map<String, AttributeValue> key = new HashMap<>();
            key.put("id", AttributeValue.builder().s(item.getPartitionKey()).build());
            
            if (item.hasSortKey()) {
                key.put("sortKey", AttributeValue.builder().s(item.getSortKey()).build());
            }
            
            // Prepare expressions for update
            Map<String, AttributeValue> expressionAttributeValues = new HashMap<>();
            StringBuilder updateExpression = new StringBuilder("SET ");
            
            int attributeCount = 0;
            for (Map.Entry<String, Object> entry : item.getAttributes().entrySet()) {
                String attributeName = entry.getKey();
                Object value = entry.getValue();
                
                // Skip key attributes which are part of the key map
                if (attributeName.equals("id") || attributeName.equals("sortKey")) {
                    continue;
                }
                
                String placeholder = ":val" + attributeCount;
                AttributeValue attrValue = convertToAttributeValue(value);
                
                if (attributeCount > 0) {
                    updateExpression.append(", ");
                }
                
                updateExpression.append(attributeName).append(" = ").append(placeholder);
                expressionAttributeValues.put(placeholder, attrValue);
                attributeCount++;
            }
            
            // Handle versioning if present
            if (item.getVersion() != null) {
                Long newVersion = item.incrementVersion();
                String versionPlaceholder = ":newVersion";
                String oldVersionPlaceholder = ":oldVersion";
                
                expressionAttributeValues.put(versionPlaceholder, AttributeValue.builder().n(newVersion.toString()).build());
                expressionAttributeValues.put(oldVersionPlaceholder, AttributeValue.builder().n(String.valueOf(newVersion - 1)).build());
                
                if (attributeCount > 0) {
                    updateExpression.append(", ");
                }
                
                updateExpression.append("version = ").append(versionPlaceholder);
                
                // Add condition for optimistic locking
                String conditionExpression = "version = :oldVersion";
                
                UpdateItemRequest updateItemRequest = UpdateItemRequest.builder()
                        .tableName(tableName)
                        .key(key)
                        .updateExpression(updateExpression.toString())
                        .expressionAttributeValues(expressionAttributeValues)
                        .conditionExpression(conditionExpression)
                        .build();
                
                dynamoDbClient.updateItem(updateItemRequest);
            } else {
                // Simple update without versioning
                UpdateItemRequest updateItemRequest = UpdateItemRequest.builder()
                        .tableName(tableName)
                        .key(key)
                        .updateExpression(updateExpression.toString())
                        .expressionAttributeValues(expressionAttributeValues)
                        .build();
                
                dynamoDbClient.updateItem(updateItemRequest);
            }
            
            logger.debug("Successfully updated item in table: {}, partition key: {}", 
                    tableName, item.getPartitionKey());
            
        } catch (ConditionalCheckFailedException e) {
            logger.error("Optimistic locking failure while updating item in table: {}, partition key: {}", 
                    tableName, item.getPartitionKey());
            throw new DynamoDbException("Optimistic locking failure: item has been modified", tableName);
        } catch (AwsServiceException e) {
            logger.error("Failed to update item in DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Failed to update item in DynamoDB", e, tableName);
        } catch (Exception e) {
            logger.error("Unexpected error updating item in DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Unexpected error updating item in DynamoDB", e, tableName);
        }
    }
    
    /**
     * {@inheritDoc}
     * 
     * This implementation uses DeleteItemRequest to remove an item from the table.
     */
    @Override
    public void deleteItem(String tableName, String partitionKey, String sortKey) {
        if (tableName == null || tableName.isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        if (partitionKey == null || partitionKey.isEmpty()) {
            throw new IllegalArgumentException("Partition key cannot be null or empty");
        }
        
        try {
            Map<String, AttributeValue> key = new HashMap<>();
            key.put("id", AttributeValue.builder().s(partitionKey).build());
            
            if (sortKey != null && !sortKey.isEmpty()) {
                key.put("sortKey", AttributeValue.builder().s(sortKey).build());
            }
            
            DeleteItemRequest deleteItemRequest = DeleteItemRequest.builder()
                    .tableName(tableName)
                    .key(key)
                    .build();
            
            dynamoDbClient.deleteItem(deleteItemRequest);
            logger.debug("Successfully deleted item from table: {}, partition key: {}", tableName, partitionKey);
            
        } catch (AwsServiceException e) {
            logger.error("Failed to delete item from DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Failed to delete item from DynamoDB", e, tableName);
        } catch (Exception e) {
            logger.error("Unexpected error deleting item from DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Unexpected error deleting item from DynamoDB", e, tableName);
        }
    }
    
    /**
     * {@inheritDoc}
     * 
     * This implementation uses QueryRequest to find items by partition key.
     */
    @Override
    public List<DynamoDbItem> query(String tableName, String partitionKey) {
        if (tableName == null || tableName.isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        if (partitionKey == null || partitionKey.isEmpty()) {
            throw new IllegalArgumentException("Partition key cannot be null or empty");
        }
        
        try {
            Map<String, AttributeValue> expressionAttributeValues = new HashMap<>();
            expressionAttributeValues.put(":partitionKeyValue", AttributeValue.builder().s(partitionKey).build());
            
            QueryRequest queryRequest = QueryRequest.builder()
                    .tableName(tableName)
                    .keyConditionExpression("id = :partitionKeyValue") // Assuming primary key attribute name is "id"
                    .expressionAttributeValues(expressionAttributeValues)
                    .build();
            
            QueryResponse result = dynamoDbClient.query(queryRequest);
            
            List<DynamoDbItem> items = new ArrayList<>();
            for (Map<String, AttributeValue> itemMap : result.items()) {
                DynamoDbItem item = convertFromAttributeValueMap(itemMap, tableName);
                items.add(item);
            }
            
            logger.debug("Query returned {} items from table: {}", items.size(), tableName);
            return items;
            
        } catch (AwsServiceException e) {
            logger.error("Failed to query DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Failed to query DynamoDB table", e, tableName);
        } catch (Exception e) {
            logger.error("Unexpected error querying DynamoDB table: {}, error: {}", tableName, e.getMessage());
            throw new DynamoDbException("Unexpected error querying DynamoDB table", e, tableName);
        }
    }
    
    /**
     * Convert a DynamoDbItem to a map of AttributeValue objects for DynamoDB.
     * 
     * @param item The item to convert
     * @return Map of attribute names to AttributeValue objects
     */
    private Map<String, AttributeValue> convertToAttributeValueMap(DynamoDbItem item) {
        Map<String, AttributeValue> attributeMap = new HashMap<>();
        
        // Add partition key
        attributeMap.put("id", AttributeValue.builder().s(item.getPartitionKey()).build());
        
        // Add sort key if present
        if (item.hasSortKey()) {
            attributeMap.put("sortKey", AttributeValue.builder().s(item.getSortKey()).build());
        }
        
        // Add all other attributes
        for (Map.Entry<String, Object> entry : item.getAttributes().entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            attributeMap.put(key, convertToAttributeValue(value));
        }
        
        return attributeMap;
    }
    
    /**
     * Convert a Java object to an AttributeValue for DynamoDB.
     * 
     * @param value The Java object to convert
     * @return The corresponding AttributeValue
     */
    private AttributeValue convertToAttributeValue(Object value) {
        if (value == null) {
            return AttributeValue.builder().nul(true).build();
        } else if (value instanceof String) {
            return AttributeValue.builder().s((String) value).build();
        } else if (value instanceof Number) {
            return AttributeValue.builder().n(value.toString()).build();
        } else if (value instanceof Boolean) {
            return AttributeValue.builder().bool((Boolean) value).build();
        } else if (value instanceof List) {
            // TODO: Implement list conversion
            throw new UnsupportedOperationException("List conversion not yet implemented");
        } else if (value instanceof Map) {
            // TODO: Implement map conversion
            throw new UnsupportedOperationException("Map conversion not yet implemented");
        } else {
            // Default to string representation
            return AttributeValue.builder().s(value.toString()).build();
        }
    }
    
    /**
     * Convert a map of AttributeValue objects from DynamoDB to a DynamoDbItem.
     * 
     * @param attributeValueMap The map of AttributeValue objects
     * @param tableName The table name to set on the item
     * @return The converted DynamoDbItem
     */
    private DynamoDbItem convertFromAttributeValueMap(Map<String, AttributeValue> attributeValueMap, String tableName) {
        DynamoDbItem item = new DynamoDbItem();
        item.setTableName(tableName);
        
        // Extract partition key (assuming "id" is the partition key name)
        if (attributeValueMap.containsKey("id")) {
            item.setPartitionKey(attributeValueMap.get("id").s());
        }
        
        // Extract sort key (assuming "sortKey" is the sort key name)
        if (attributeValueMap.containsKey("sortKey")) {
            item.setSortKey(attributeValueMap.get("sortKey").s());
        }
        
        // Extract version if present
        if (attributeValueMap.containsKey("version")) {
            AttributeValue versionAttr = attributeValueMap.get("version");
            if (versionAttr.n() != null) {
                item.setVersion(Long.parseLong(versionAttr.n()));
            }
        }
        
        // Convert all other attributes
        Map<String, Object> attributes = new HashMap<>();
        for (Map.Entry<String, AttributeValue> entry : attributeValueMap.entrySet()) {
            String key = entry.getKey();
            AttributeValue attrValue = entry.getValue();
            
            // Skip keys we've already handled
            if (key.equals("id") || key.equals("sortKey") || key.equals("version")) {
                continue;
            }
            
            Object value = extractValueFromAttribute(attrValue);
            attributes.put(key, value);
        }
        
        item.setAttributes(attributes);
        return item;
    }
    
    /**
     * Extract a Java object from an AttributeValue.
     * 
     * @param attributeValue The AttributeValue to convert
     * @return The corresponding Java object
     */
    private Object extractValueFromAttribute(AttributeValue attributeValue) {
        if (attributeValue.nul() != null && attributeValue.nul()) {
            return null;
        } else if (attributeValue.s() != null) {
            return attributeValue.s();
        } else if (attributeValue.n() != null) {
            return Double.parseDouble(attributeValue.n());
        } else if (attributeValue.bool() != null) {
            return attributeValue.bool();
        } else if (attributeValue.l() != null) {
            // FIXME: Implement proper list conversion
            return attributeValue.l().toString();
        } else if (attributeValue.m() != null) {
            // FIXME: Implement proper map conversion
            return attributeValue.m().toString();
        } else {
            // Default to string representation
            return attributeValue.toString();
        }
    }
    
    // TODO: Add batch operations for better performance (batchGetItem, batchWriteItem)
    
    // TODO: Add support for scan operations with filtering
    
    // TODO: Implement pagination for query and scan results
    
    /**
     * Checks if the DynamoDB service is available by making a simple API call.
     * 
     * @return true if the service is available, false otherwise
     */
    public boolean isAvailable() {
        try {
            // Try to list tables as a simple way to check if DynamoDB is available
            dynamoDbClient.listTables(ListTablesRequest.builder().limit(1).build()); // List just one table to minimize the response size
            return true;
        } catch (Exception e) {
            logger.error("DynamoDB service is not available: {}", e.getMessage());
            return false;
        }
    }
    
    /**
     * Checks if a specific table can be accessed by attempting to describe it.
     * 
     * @param tableName the name of the table to check
     * @return true if the table can be accessed, false otherwise
     */
    public boolean canAccessTable(String tableName) {
        try {
            if (tableName == null || tableName.isEmpty()) {
                return false;
            }
            
            // Try to describe the table which will throw an exception if
            // the table doesn't exist or we don't have permission to access it
            dynamoDbClient.describeTable(DescribeTableRequest.builder().tableName(tableName).build());
            return true;
        } catch (Exception e) {
            logger.error("Cannot access DynamoDB table {}: {}", tableName, e.getMessage());
            return false;
        }
    }
    
    /**
     * Checks if the DynamoDB has sufficient capacity for operations.
     * This is a simplified check that could be expanded with actual capacity analysis.
     * 
     * @return true if there is sufficient capacity, false otherwise
     */
    public boolean hasSufficientCapacity() {
        try {
            // This is a simplified implementation that always returns true
            // In a real system, you might check provisioned capacity vs consumed capacity
            // Or check if there have been any throttling events recently
            return true;
        } catch (Exception e) {
            logger.error("Failed to check DynamoDB capacity: {}", e.getMessage());
            return false;
        }
    }
}