package com.gradlemedium204.awsintegration.service;

import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.CreateTopicRequest;
import software.amazon.awssdk.services.sns.model.CreateTopicResponse;
import software.amazon.awssdk.services.sns.model.MessageAttributeValue;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sns.model.PublishResponse;
import software.amazon.awssdk.services.sns.model.SubscribeRequest;
import software.amazon.awssdk.services.sns.model.SubscribeResponse;
import com.gradlemedium204.awsintegration.config.AwsProperties;
import com.gradlemedium204.awsintegration.exception.SnsException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

/**
 * Service class for SNS operations including topic publishing and subscription management.
 * This class provides methods to publish messages to SNS topics, create new topics,
 * and manage subscriptions to SNS topics.
 * 
 * @author gradlemedium204
 * @version 1.0
 */
@Service
public class SnsService implements MessagePublisher {
    
    private static final Logger logger = LoggerFactory.getLogger(SnsService.class);
    
    private final SnsClient snsClient;
    private final AwsProperties awsProperties;
    
    /**
     * Constructor for SnsService.
     * 
     * @param snsClient AWS SNS client
     * @param awsProperties AWS configuration properties
     */
    @Autowired
    public SnsService(SnsClient snsClient, AwsProperties awsProperties) {
        this.snsClient = snsClient;
        this.awsProperties = awsProperties;
        logger.info("SnsService initialized with region: {}", awsProperties.getRegion());
    }
    
    /**
     * {@inheritDoc}
     */
    @Override
    public String publish(String topicArn, String message) {
        try {
            logger.debug("Publishing message to topic {}", topicArn);
            
            PublishRequest publishRequest = PublishRequest.builder()
                    .topicArn(topicArn)
                    .message(message)
                    .build();
            
            PublishResponse result = snsClient.publish(publishRequest);
            String messageId = result.messageId();
            
            logger.debug("Message published successfully with ID: {}", messageId);
            return messageId;
        } catch (Exception e) {
            logger.error("Failed to publish message to topic {}", topicArn, e);
            throw new SnsException("Failed to publish message to SNS topic", e, topicArn);
        }
    }
    
    /**
     * {@inheritDoc}
     */
    @Override
    public String publishWithSubject(String topicArn, String subject, String message) {
        try {
            logger.debug("Publishing message with subject '{}' to topic {}", subject, topicArn);
            
            PublishRequest publishRequest = PublishRequest.builder()
                    .topicArn(topicArn)
                    .message(message)
                    .subject(subject)
                    .build();
            
            PublishResponse result = snsClient.publish(publishRequest);
            String messageId = result.messageId();
            
            logger.debug("Message with subject published successfully with ID: {}", messageId);
            return messageId;
        } catch (Exception e) {
            logger.error("Failed to publish message with subject to topic {}", topicArn, e);
            throw new SnsException("Failed to publish message with subject to SNS topic", e, topicArn);
        }
    }
    
    /**
     * {@inheritDoc}
     */
    @Override
    public String publishWithAttributes(String topicArn, String message, Map<String, Object> attributes) {
        try {
            logger.debug("Publishing message with {} attributes to topic {}", 
                    attributes != null ? attributes.size() : 0, topicArn);
            
            PublishRequest.Builder publishRequestBuilder = PublishRequest.builder()
                    .topicArn(topicArn)
                    .message(message);
            
            // Convert generic attributes map to SNS message attributes
            if (attributes != null && !attributes.isEmpty()) {
                Map<String, MessageAttributeValue> messageAttributes = convertToMessageAttributes(attributes);
                publishRequestBuilder.messageAttributes(messageAttributes);
            }
            
            PublishResponse result = snsClient.publish(publishRequestBuilder.build());
            String messageId = result.messageId();
            
            logger.debug("Message with attributes published successfully with ID: {}", messageId);
            return messageId;
        } catch (Exception e) {
            logger.error("Failed to publish message with attributes to topic {}", topicArn, e);
            throw new SnsException("Failed to publish message with attributes to SNS topic", e, topicArn);
        }
    }
    
    /**
     * Create a new SNS topic.
     * 
     * @param topicName The name of the topic to create
     * @return The ARN of the created topic
     * @throws SnsException if topic creation fails
     */
    public String createTopic(String topicName) {
        try {
            logger.info("Creating SNS topic with name: {}", topicName);
            
            CreateTopicRequest createTopicRequest = CreateTopicRequest.builder()
                    .name(topicName)
                    .build();
            
            CreateTopicResponse result = snsClient.createTopic(createTopicRequest);
            String topicArn = result.topicArn();
            
            logger.info("SNS topic created successfully with ARN: {}", topicArn);
            return topicArn;
        } catch (Exception e) {
            logger.error("Failed to create SNS topic with name {}", topicName, e);
            throw new SnsException("Failed to create SNS topic: " + topicName, e, null);
        }
    }
    
    /**
     * Subscribe to an SNS topic.
     * 
     * @param topicArn The ARN of the topic to subscribe to
     * @param protocol The protocol to use (http, https, email, sms, sqs, lambda, etc.)
     * @param endpoint The endpoint that receives messages from the topic
     * @return The ARN of the subscription
     * @throws SnsException if subscription fails
     */
    public String subscribe(String topicArn, String protocol, String endpoint) {
        try {
            logger.info("Subscribing {} endpoint {} to topic {}", protocol, endpoint, topicArn);
            
            SubscribeRequest subscribeRequest = SubscribeRequest.builder()
                    .topicArn(topicArn)
                    .protocol(protocol)
                    .endpoint(endpoint)
                    .build();
            
            SubscribeResponse result = snsClient.subscribe(subscribeRequest);
            String subscriptionArn = result.subscriptionArn();
            
            logger.info("Subscription created successfully with ARN: {}", subscriptionArn);
            return subscriptionArn;
        } catch (Exception e) {
            logger.error("Failed to subscribe {} endpoint {} to topic {}", protocol, endpoint, topicArn, e);
            throw new SnsException("Failed to subscribe to SNS topic", e, topicArn);
        }
    }
    
    /**
     * Convert generic object attributes to SNS message attributes.
     * 
     * @param attributes Map of attribute name to attribute value
     * @return Map of SNS message attributes
     */
    private Map<String, MessageAttributeValue> convertToMessageAttributes(Map<String, Object> attributes) {
        Map<String, MessageAttributeValue> messageAttributes = new HashMap<>();
        
        for (Map.Entry<String, Object> entry : attributes.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            
            if (value == null) {
                logger.warn("Skipping null attribute value for key: {}", key);
                continue;
            }
            
            MessageAttributeValue.Builder attributeValueBuilder = MessageAttributeValue.builder();
            
            if (value instanceof String) {
                attributeValueBuilder.dataType("String")
                                    .stringValue((String) value);
            } else if (value instanceof Number) {
                attributeValueBuilder.dataType("Number")
                                    .stringValue(value.toString());
            } else if (value instanceof Boolean) {
                // SNS doesn't have native boolean, use String representation
                attributeValueBuilder.dataType("String.boolean")
                                    .stringValue(value.toString());
            } else {
                // For all other types, use string representation
                // TODO: Add support for binary attributes
                attributeValueBuilder.dataType("String")
                                    .stringValue(value.toString());
                logger.warn("Converting unsupported attribute type to string for key: {}", key);
            }
            
            messageAttributes.put(key, attributeValueBuilder.build());
        }
        
        return messageAttributes;
    }
    
    /**
     * Check if SNS client is configured and available.
     * 
     * @return true if SNS client is available and responding, false otherwise
     */
    public boolean isAvailable() {
        try {
            // Perform a simple operation to check if SNS is accessible
            snsClient.listTopics();
            return true;
        } catch (Exception e) {
            logger.warn("SNS service is not available", e);
            return false;
        }
    }
    
    /**
     * Get the AWS region configured for this service.
     * 
     * @return the configured AWS region
     */
    public String getConfiguredRegion() {
        return awsProperties.getRegion();
    }
    
    /**
     * FIXME: Add retry mechanism for transient SNS errors
     * TODO: Implement batch publishing for better performance
     * TODO: Add support for message filtering with attributes
     */
}